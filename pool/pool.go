// Package pool 提供一个面向生产的 Go 协程池（Worker Pool）。
// 目标：控制“同时执行的任务数”（MaxWorkers）与“排队长度”（QueueSize），
// 支持可配置的拒绝策略、panic 自动补位、上下文取消、优雅关闭与基本统计。
// 实现尽量简洁、无第三方依赖。
package pool

import (
	"context"
	"errors"
	"runtime"
	"sync"
	"sync/atomic"
	"time"
)

// Task 表示一个可执行单元；由业务定义 Run 的具体逻辑。
type Task interface {
	Run(ctx context.Context) error
}

// RejectPolicy 队列已满时的处理策略。
type RejectPolicy int

const (
	// Reject：队列满时立即返回错误（不上队列）。
	Reject RejectPolicy = iota
	// CallerRuns：由调用方在当前 goroutine 中直接执行任务（天然限速）。
	CallerRuns
	// WaitWithTimeout：在有限时间内等待队列出现空位，否则超时返回。
	WaitWithTimeout
	// DiscardOldest：丢弃队列中最老的一个任务，把新任务放入队列（适合更重视最新任务的场景）。
	DiscardOldest
)

// Config 用于初始化协程池。
type Config struct {
	MaxWorkers  int           // 并发上界（固定数量的 worker）
	QueueSize   int           // 队列容量（上限，0 表示无队列）
	Policy      RejectPolicy  // 队列满时的策略
	WaitTimeout time.Duration // WaitWithTimeout 的最大等待时间
	AutoRecover bool          // worker 发生 panic 时是否自动补回一个新 worker
}

// Stats 用于对外暴露的运行时统计（可作为对接监控系统的基础）。
type Stats struct {
	RunningWorkers int32  // 当前活跃 worker 数
	QueueLen       int32  // 近似队列长度（采用原子计数维护）
	SubmittedTotal uint64 // 累计提交任务数
	RejectedTotal  uint64 // 累计拒绝任务数
	PanicTotal     uint64 // 累计捕获 panic 次数
}

// 常见错误
var (
	errClosed    = errors.New("pool: closed")        // 池已关闭
	errQueueFull = errors.New("pool: queue full")    // 队列已满
	errTimeout   = errors.New("pool: wait timeout")  // 等待入队超时
)

// Pool 对外暴露的协程池接口。
type Pool interface {
	// Submit：阻塞式提交，遵从 ctx 的取消/超时；根据策略可能返回错误。
	Submit(ctx context.Context, t Task) error
	// TrySubmit：非阻塞提交；成功返回 true，失败（含队满/已关等）返回 false。
	TrySubmit(t Task) bool
	// Stats：返回快照统计。
	Stats() Stats
	// Close：优雅关闭。拒绝新提交、关闭队列、等待在跑任务结束或 ctx 超时。
	Close(ctx context.Context) error
}

// New 创建一个协程池实例。
func New(cfg Config) (Pool, error) {
	if cfg.MaxWorkers <= 0 {
		cfg.MaxWorkers = runtime.GOMAXPROCS(0) // 默认与 CPU 核数一致
	}
	if cfg.QueueSize < 0 {
		cfg.QueueSize = 0
	}
	p := &poolImpl{
		cfg:       cfg,
		queue:     make(chan Task, cfg.QueueSize),
		closedCh:  make(chan struct{}),
		workersWg: &sync.WaitGroup{},
	}
	p.start()
	return p, nil
}

// poolImpl 为内部实现。
type poolImpl struct {
	cfg Config

	// 有界队列：用于在 worker 不足时缓存任务
	queue    chan Task
	closed   atomic.Bool   // 快路径标记：是否已关闭
	closedCh chan struct{} // 广播信号：通知 worker 退出

	workersWg *sync.WaitGroup // 等待所有 worker 退出

	// 统计字段（原子更新）
	runningWorkers int32
	queueLen       int32
	submittedTotal atomic.Uint64
	rejectedTotal  atomic.Uint64
	panicTotal     atomic.Uint64

	// 关闭过程的并发保护：避免向已关闭的 channel 发送
	closeMu sync.RWMutex
}

// 启动固定数量的 worker。
func (p *poolImpl) start() {
	for i := 0; i < p.cfg.MaxWorkers; i++ {
		p.spawnWorker()
	}
}

// 启动一个 worker；包含 panic 捕获与可选自动补位。
func (p *poolImpl) spawnWorker() {
	p.workersWg.Add(1)
	atomic.AddInt32(&p.runningWorkers, 1)
	go func() {
		defer func() {
			// 捕获 panic，打点，并按需补位
			if r := recover(); r != nil {
				atomic.AddUint64(&p.panicTotal, 1)
				if p.cfg.AutoRecover && !p.closed.Load() {
					p.spawnWorker()
				}
			}
			atomic.AddInt32(&p.runningWorkers, -1)
			p.workersWg.Done()
		}()

		for {
			select {
			case <-p.closedCh:
				// 收到关闭信号，退出
				return
			case task, ok := <-p.queue:
				if !ok {
					// 队列关闭且已排空，退出
					return
				}
				if task == nil {
					continue
				}
				// 这里用 Background；业务层可在 Submit 时决定 ctx 的超时/取消策略
				_ = task.Run(context.Background())
				atomic.AddInt32(&p.queueLen, -1)
			}
		}
	}()
}

// Submit：阻塞式提交，依据策略处理队满场景。
func (p *poolImpl) Submit(ctx context.Context, t Task) error {
	if t == nil {
		return errors.New("pool: nil task")
	}
	p.closeMu.RLock()
	if p.closed.Load() {
		p.closeMu.RUnlock()
		return errClosed
	}
	p.submittedTotal.Add(1)

	switch p.cfg.Policy {
	case Reject:
		// 非阻塞入队；失败立即返回
		select {
		case p.queue <- t:
			atomic.AddInt32(&p.queueLen, 1)
			p.closeMu.RUnlock()
			return nil
		default:
			p.rejectedTotal.Add(1)
			p.closeMu.RUnlock()
			return errQueueFull
		}

	case CallerRuns:
		// 若队满，则在调用方 goroutine 内直接执行，形成自然背压
		select {
		case p.queue <- t:
			atomic.AddInt32(&p.queueLen, 1)
			p.closeMu.RUnlock()
			return nil
		default:
			p.closeMu.RUnlock()
			return t.Run(ctx)
		}

	case WaitWithTimeout:
		// 在 WaitTimeout 窗口内循环尝试入队；同时响应 ctx 取消/超时
		deadline := time.Now().Add(p.cfg.WaitTimeout)
		for {
			select {
			case p.queue <- t:
				atomic.AddInt32(&p.queueLen, 1)
				p.closeMu.RUnlock()
				return nil
			default:
			}

			remain := time.Until(deadline)
			if remain <= 0 {
				p.rejectedTotal.Add(1)
				p.closeMu.RUnlock()
				return errTimeout
			}

			// 释放读锁等待片刻后重试（避免长时间持锁）
			p.closeMu.RUnlock()
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(min(remain, 5*time.Millisecond)):
				// 重新检查关闭状态并重试
			}
			p.closeMu.RLock()
			if p.closed.Load() {
				p.closeMu.RUnlock()
				return errClosed
			}
		}

	case DiscardOldest:
		// 优先尝试直接入队；若队满，丢弃一个最老任务后再尝试一次
		select {
		case p.queue <- t:
			atomic.AddInt32(&p.queueLen, 1)
			p.closeMu.RUnlock()
			return nil
		default:
			// 尝试丢弃队头（最老任务）
			select {
			case <-p.queue:
				atomic.AddInt32(&p.queueLen, -1)
				select {
				case p.queue <- t:
					// 净效果：队列长度不变
					p.closeMu.RUnlock()
					return nil
				default:
					// 罕见竞争：刚被 worker 取走导致再次失败
					p.rejectedTotal.Add(1)
					p.closeMu.RUnlock()
					return errQueueFull
				}
			default:
				p.rejectedTotal.Add(1)
				p.closeMu.RUnlock()
				return errQueueFull
			}
		}
	}
	return nil
}

// TrySubmit：非阻塞提交；成功返回 true。
func (p *poolImpl) TrySubmit(t Task) bool {
	if t == nil {
		return false
	}
	p.closeMu.RLock()
	defer p.closeMu.RUnlock()
	if p.closed.Load() {
		return false
	}
	p.submittedTotal.Add(1)
	select {
	case p.queue <- t:
		atomic.AddInt32(&p.queueLen, 1)
		return true
	default:
		p.rejectedTotal.Add(1)
		return false
	}
}

// Stats：返回运行时统计快照。
func (p *poolImpl) Stats() Stats {
	return Stats{
		RunningWorkers: atomic.LoadInt32(&p.runningWorkers),
		QueueLen:       atomic.LoadInt32(&p.queueLen),
		SubmittedTotal: p.submittedTotal.Load(),
		RejectedTotal:  p.rejectedTotal.Load(),
		PanicTotal:     p.panicTotal.Load(),
	}
}

// Close：优雅关闭池。
// 顺序：加写锁 → 标记关闭 → 关闭信道 → 等待 worker 退出 → 返回。
// 若 ctx 超时/取消，则提前返回错误。
func (p *poolImpl) Close(ctx context.Context) error {
	p.closeMu.Lock()
	if p.closed.Swap(true) {
		p.closeMu.Unlock()
		return nil // 重入关闭视为成功
	}
	close(p.closedCh) // 通知 worker 结束
	close(p.queue)    // 禁止后续提交，并开始排空队列
	p.closeMu.Unlock()

	done := make(chan struct{})
	go func() {
		p.workersWg.Wait()
		close(done)
	}()

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-done:
		return nil
	}
}

// min 返回两个 duration 中较小的一个。
func min(a, b time.Duration) time.Duration {
	if a < b {
		return a
	}
	return b
}
