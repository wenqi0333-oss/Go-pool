package pool_test

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	p "pool" // 假设你的模块路径为本地同目录模块；若是 go.mod，请按实际替换为你的模块名
)

// 一个示例任务：睡眠指定时长，模拟 I/O。
type sleepTask struct {
	d  time.Duration
	id int32
}

func (s sleepTask) Run(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(s.d):
		return nil
	}
}

// 基础用例：有界并发 + 有界队列 + 超时等待策略。
func TestPoolBasic(t *testing.T) {
	pool, err := p.New(p.Config{
		MaxWorkers:  4,
		QueueSize:   8,
		Policy:      p.WaitWithTimeout,
		WaitTimeout: 50 * time.Millisecond,
		AutoRecover: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close(context.Background())

	var done atomic.Int32
	for i := 0; i < 100; i++ {
		id := int32(i)
		if err := pool.Submit(context.Background(), sleepTask{d: 5 * time.Millisecond, id: id}); err != nil {
			t.Fatalf("submit failed: %v", err)
		}
		atomic.AddInt32(&done, 1)
	}

	// 等任务跑完
	time.Sleep(200 * time.Millisecond)
	st := pool.Stats()
	fmt.Println("stats:", st)
}

// CallerRuns 策略示例：队满时在调用方执行，形成自然背压。
func TestCallerRuns(t *testing.T) {
	pool, _ := p.New(p.Config{MaxWorkers: 1, QueueSize: 0, Policy: p.CallerRuns})
	defer pool.Close(context.Background())

	start := time.Now()
	// 由于无队列 + CallerRuns，Submit 会在当前 goroutine 内执行约 10ms
	if err := pool.Submit(context.Background(), sleepTask{d: 10 * time.Millisecond}); err != nil {
		t.Fatal(err)
	}
	if time.Since(start) < 9*time.Millisecond {
		t.Fatal("CallerRuns 未在调用方执行（期望阻塞约 10ms）")
	}
}
