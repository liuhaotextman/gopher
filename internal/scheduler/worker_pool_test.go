package scheduler

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

func TestWorkerPool(t *testing.T) {
	workerNum := 3
	workerPool := NewWorkerPool(workerNum)
	workerPool.Start()

	taskNum := 10
	tasks := make([]*Task, taskNum)
	for i := 0; i < taskNum; i++ {
		tasks[i] = NewTask()
		tasks[i].Execute = func(ctx context.Context) error {
			time.Sleep(20 * time.Millisecond)
			return nil
		}
		workerPool.SubmitWithContext(context.Background(), tasks[i])
	}
	workerPool.Stop()
	err := workerPool.SubmitWithContext(context.Background(), NewTask())
	if err == nil {
		t.Fatal("expected error")
	}
	for i := 0; i < taskNum; i++ {
		if tasks[i].State() != TaskStateSuccess && tasks[i].State() != TaskStateFailed {
			t.Errorf("tasks[%d] never run...", i)
		}
	}
}

func TestWorkerPoolPanic(t *testing.T) {
	workerNum := 1
	workerPool := NewWorkerPool(workerNum)
	workerPool.Start()

	task1 := NewTask()
	task1.Execute = func(ctx context.Context) error {
		panic("this is error")
	}
	workerPool.SubmitWithContext(context.Background(), task1)

	task2 := NewTask()
	task2.Execute = func(ctx context.Context) error {
		fmt.Println("this is success task")
		return nil
	}
	workerPool.SubmitWithContext(context.Background(), task2)
	workerPool.Stop()

	if task1.State() == TaskStateFailed && task1.Error != nil {

	} else {
		t.Errorf("task1 state error")
	}

	if task2.State() != TaskStateSuccess {
		fmt.Println("task2 state:", task2.State())
		t.Errorf("task2 run failed...")
	}
}

func TestWorkerPoolCancel(t *testing.T) {
	workerNum := 1
	workerPool := NewWorkerPool(workerNum)
	workerPool.Start()

	task1 := NewTask()
	task1.Execute = func(ctx context.Context) error {
		time.Sleep(2 * time.Second)
		return nil
	}
	task2 := NewTask()
	task2.Execute = func(ctx context.Context) error {
		time.Sleep(2 * time.Second)
		return nil
	}
	workerPool.SubmitWithContext(context.Background(), task1)
	workerPool.SubmitWithContext(context.Background(), task2)

	task3 := NewTask()
	task3.Execute = func(ctx context.Context) error {
		fmt.Println("this task should not be execute")
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer cancel()
	workerPool.SubmitWithContext(ctx, task3)
	workerPool.Stop()
	if task3.State() != TaskStateCancelled {
		fmt.Println("task3 state:", task3.State())
		t.Errorf("task3 should be cancelled.")
	}
}

func TestWorkerPoolExecutionTimeout(t *testing.T) {
	pool := NewWorkerPool(1)
	pool.Start()

	task := NewTask()
	task.Timeout = 20 * time.Millisecond
	task.Execute = func(ctx context.Context) error {
		<-ctx.Done()
		return ctx.Err()
	}
	if err := pool.SubmitWithContext(context.Background(), task); err != nil {
		t.Fatal(err)
	}
	pool.Stop()

	if task.State() != TaskStateFailed {
		t.Fatalf("task state = %s, want %s", task.State(), TaskStateFailed)
	}
	if !errors.Is(task.Error, context.DeadlineExceeded) {
		t.Fatalf("task error = %v, want %v", task.Error, context.DeadlineExceeded)
	}
}

func TestWorkerPoolRetrySuccess(t *testing.T) {
	pool := NewWorkerPool(1)
	pool.Start()

	task := NewTask()
	task.MaxRetries = 1
	task.BaseDelay = 0
	attempts := 0
	retryErr := errors.New("temporary failure")
	task.Execute = func(context.Context) error {
		attempts++
		if attempts == 1 {
			return retryErr
		}
		return nil
	}
	if err := pool.SubmitWithContext(context.Background(), task); err != nil {
		t.Fatal(err)
	}
	waitForTaskState(t, task, TaskStateSuccess)
	pool.Stop()

	if task.State() != TaskStateSuccess {
		t.Fatalf("task state = %s, want %s", task.State(), TaskStateSuccess)
	}
	if attempts != 2 {
		t.Fatalf("task executed %d times, want 2", attempts)
	}
	if task.RetryCount != 1 {
		t.Fatalf("retry count = %d, want 1", task.RetryCount)
	}
}

func TestWorkerPoolRetryExhausted(t *testing.T) {
	pool := NewWorkerPool(1)
	pool.Start()

	task := NewTask()
	task.MaxRetries = 2
	task.BaseDelay = 0
	attempts := 0
	retryErr := errors.New("persistent failure")
	task.Execute = func(context.Context) error {
		attempts++
		return retryErr
	}
	if err := pool.SubmitWithContext(context.Background(), task); err != nil {
		t.Fatal(err)
	}
	waitForTaskState(t, task, TaskStateFailed)
	pool.Stop()

	if task.State() != TaskStateFailed {
		t.Fatalf("task state = %s, want %s", task.State(), TaskStateFailed)
	}
	if attempts != 3 {
		t.Fatalf("task executed %d times, want 3", attempts)
	}
	if task.RetryCount != 2 {
		t.Fatalf("retry count = %d, want 2", task.RetryCount)
	}
	if !errors.Is(task.Error, retryErr) {
		t.Fatalf("task error = %v, want %v", task.Error, retryErr)
	}
}

func TestWorkerPoolStopInterruptsRetry(t *testing.T) {
	pool := NewWorkerPool(1)
	pool.Start()

	task := NewTask()
	task.MaxRetries = 1
	task.BaseDelay = time.Hour
	attempts := 0
	task.Execute = func(context.Context) error {
		attempts++
		return errors.New("retry me")
	}
	if err := pool.SubmitWithContext(context.Background(), task); err != nil {
		t.Fatal(err)
	}

	waitForTaskState(t, task, TaskStateRetrying)

	stopped := make(chan struct{})
	go func() {
		pool.Stop()
		close(stopped)
	}()
	select {
	case <-stopped:
	case <-time.After(time.Second):
		t.Fatal("Stop did not interrupt the retry backoff")
	}

	if task.State() != TaskStateCancelled {
		t.Fatalf("task state = %s, want %s", task.State(), TaskStateCancelled)
	}
	if attempts != 1 {
		t.Fatalf("task executed %d times, want 1", attempts)
	}
}

func TestScheduleAfterRunsOnceOnExpiry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const delay = 10 * time.Second

		pool := NewWorkerPool(1)
		pool.Start()
		defer pool.Stop()

		var runs atomic.Int32
		task := NewTask()
		task.Execute = func(context.Context) error {
			runs.Add(1)
			return nil
		}
		pool.ScheduleAfter(delay, task)

		// 虚拟时间推进到定时器到期前 1ns，任务不应执行。
		time.Sleep(delay - time.Nanosecond)
		synctest.Wait()
		if got := runs.Load(); got != 0 {
			t.Fatalf("runs before expiry = %d, want 0", got)
		}
		if state := task.State(); state != TaskStatePending {
			t.Fatalf("task state before expiry = %s, want %s", state, TaskStatePending)
		}

		// 最后 1ns 到期，定时 goroutine 提交任务，Worker 应执行且仅执行一次。
		time.Sleep(time.Nanosecond)
		synctest.Wait()
		if got := runs.Load(); got != 1 {
			t.Fatalf("runs after expiry = %d, want 1", got)
		}
		if state := task.State(); state != TaskStateSuccess {
			t.Fatalf("task state = %s, want %s", state, TaskStateSuccess)
		}

		// 再推进一个延迟周期，确认一次性调度不会重复触发。
		time.Sleep(delay)
		synctest.Wait()
		if got := runs.Load(); got != 1 {
			t.Fatalf("runs after another delay = %d, want 1", got)
		}
	})
}

func TestScheduleAfterConcurrentStop(t *testing.T) {
	pool := NewWorkerPool(1)
	pool.Start()

	var runs atomic.Int32
	task := NewTask()
	task.Execute = func(context.Context) error {
		runs.Add(1)
		return nil
	}

	gate := make(chan struct{})
	var calls sync.WaitGroup
	calls.Add(2)
	go func() {
		defer calls.Done()
		<-gate
		pool.ScheduleAfter(time.Hour, task)
	}()
	go func() {
		defer calls.Done()
		<-gate
		pool.Stop()
	}()

	close(gate)
	calls.Wait()

	if state := task.State(); state != TaskStateCancelled {
		t.Fatalf("task state = %s, want %s", state, TaskStateCancelled)
	}
	if got := runs.Load(); got != 0 {
		t.Fatalf("task executed %d times, want 0", got)
	}
}

func waitForTaskState(t *testing.T, task *Task, want TaskState) {
	t.Helper()
	deadline := time.NewTimer(time.Second)
	defer deadline.Stop()
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()

	for task.State() != want {
		select {
		case <-deadline.C:
			t.Fatalf("task state = %s, want %s", task.State(), want)
		case <-ticker.C:
		}
	}
}

func BenchmarkWorkerPool(b *testing.B) {
	for _, workerNum := range []int{1, 4, runtime.GOMAXPROCS(0)} {
		b.Run(fmt.Sprintf("workers=%d", workerNum), func(b *testing.B) {
			pool := NewWorkerPool(workerNum)
			pool.Start()

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				task := NewTask()
				task.Execute = func(context.Context) error {
					return nil
				}
				if err := pool.SubmitWithContext(context.Background(), task); err != nil {
					b.Fatal(err)
				}
			}
			b.StopTimer()

			pool.Stop()
		})
	}
}
