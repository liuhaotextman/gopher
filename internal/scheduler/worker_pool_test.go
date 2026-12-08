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

func TestWorkerPoolCannotRestartAfterStop(t *testing.T) {
	pool := NewWorkerPool(1)
	pool.Start()
	pool.Stop()
	pool.Start()
	defer pool.Stop()

	task := NewTask()
	task.Execute = func(context.Context) error { return nil }
	if err := pool.SubmitWithContext(context.Background(), task); !errors.Is(err, errPoolNotRunning) {
		t.Fatalf("submit after Stop and Start = %v, want %v", err, errPoolNotRunning)
	}
}

func TestWorkerPoolStopUnblocksSubmitAndDrainsQueue(t *testing.T) {
	pool := NewWorkerPool(1)
	pool.Start()
	defer pool.Stop()

	started := make(chan struct{})
	release := make(chan struct{})
	releaseWorker := sync.OnceFunc(func() { close(release) })
	defer releaseWorker()

	running := NewTask()
	running.Execute = func(context.Context) error {
		close(started)
		<-release
		return nil
	}
	if err := pool.SubmitWithContext(context.Background(), running); err != nil {
		t.Fatal(err)
	}
	<-started

	queued := NewTask()
	queued.Execute = func(context.Context) error { return nil }
	if err := pool.SubmitWithContext(context.Background(), queued); err != nil {
		t.Fatal(err)
	}

	rejected := NewTask()
	rejected.Execute = func(context.Context) error { return nil }
	submitted := make(chan error, 1)
	go func() { submitted <- pool.SubmitWithContext(context.Background(), rejected) }()
	waitForCondition(t, func() bool {
		// With the queue full, a held read lock means Submit is waiting for a slot.
		if pool.workLock.TryLock() {
			pool.workLock.Unlock()
			return false
		}
		return true
	})

	stopped := make(chan struct{})
	go func() {
		pool.Stop()
		close(stopped)
	}()
	select {
	case err := <-submitted:
		if !errors.Is(err, errPoolNotRunning) {
			t.Fatalf("blocked submit = %v, want %v", err, errPoolNotRunning)
		}
	case <-time.After(time.Second):
		t.Fatal("Stop did not unblock Submit while the queue was full")
	}

	releaseWorker()
	select {
	case <-stopped:
	case <-time.After(time.Second):
		t.Fatal("Stop did not finish after the worker was released")
	}
	if state := queued.State(); state != TaskStateSuccess {
		t.Fatalf("queued task state = %s, want Success", state)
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
	if _, retries := task.Status(); retries != 1 {
		t.Fatalf("retry count = %d, want 1", retries)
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
	if _, retries := task.Status(); retries != 2 {
		t.Fatalf("retry count = %d, want 2", retries)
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

	waitForCondition(t, func() bool {
		state, retries := task.Status()
		if state != TaskStateRetrying {
			return false
		}
		if retries != 1 {
			t.Fatalf("retry count in Retrying = %d, want 1", retries)
		}
		return true
	})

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

func TestScheduleEveryFixedRate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const interval = 10 * time.Second

		pool := NewWorkerPool(1)
		pool.Start()
		defer pool.Stop()

		var (
			runs    atomic.Int32
			created atomic.Int32
		)
		cancel := pool.ScheduleEvery(interval, func() *Task {
			created.Add(1)
			task := NewTask()
			task.Execute = func(context.Context) error {
				runs.Add(1)
				return nil
			}
			return task
		})
		defer cancel()

		time.Sleep(interval - time.Nanosecond)
		synctest.Wait()
		if got := runs.Load(); got != 0 {
			t.Fatalf("runs before first tick = %d, want 0", got)
		}
		if got := created.Load(); got != 0 {
			t.Fatalf("tasks created before first tick = %d, want 0", got)
		}

		time.Sleep(time.Nanosecond)
		synctest.Wait()
		if got := runs.Load(); got != 1 {
			t.Fatalf("runs after first tick = %d, want 1", got)
		}

		time.Sleep(3 * interval)
		synctest.Wait()
		if got := runs.Load(); got != 4 {
			t.Fatalf("runs after four ticks = %d, want 4", got)
		}
		if got := created.Load(); got != 4 {
			t.Fatalf("tasks created after four ticks = %d, want 4", got)
		}
	})
}

func TestScheduleEverySkipsBusyRound(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const interval = 10 * time.Second

		pool := NewWorkerPool(1)
		pool.Start()
		defer pool.Stop()

		var (
			runs    atomic.Int32
			created atomic.Int32
		)
		release := make(chan struct{})
		cancel := pool.ScheduleEvery(interval, func() *Task {
			created.Add(1)
			task := NewTask()
			task.Execute = func(context.Context) error {
				runs.Add(1)
				<-release
				return nil
			}
			return task
		})
		defer cancel()

		time.Sleep(interval)
		synctest.Wait()
		if got := runs.Load(); got != 1 {
			t.Fatalf("runs after first tick = %d, want 1", got)
		}

		time.Sleep(2 * interval)
		synctest.Wait()
		if got := runs.Load(); got != 1 {
			t.Fatalf("runs while first round busy = %d, want 1", got)
		}
		if got := created.Load(); got != 1 {
			t.Fatalf("tasks created while busy = %d, want 1", got)
		}

		close(release)
		synctest.Wait()
		if got := runs.Load(); got != 1 {
			t.Fatalf("runs after release = %d, want 1", got)
		}
	})
}

func TestScheduleEveryCancelHandle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const interval = 10 * time.Second

		pool := NewWorkerPool(1)
		pool.Start()
		defer pool.Stop()

		var runs atomic.Int32
		cancel := pool.ScheduleEvery(interval, func() *Task {
			task := NewTask()
			task.Execute = func(context.Context) error {
				runs.Add(1)
				return nil
			}
			return task
		})
		cancel()

		time.Sleep(3 * interval)
		synctest.Wait()
		if got := runs.Load(); got != 0 {
			t.Fatalf("runs after cancel = %d, want 0", got)
		}

		cancel() // 重复调用必须安全。
	})
}

func TestScheduleEveryStopsWithPool(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const interval = 10 * time.Second

		pool := NewWorkerPool(1)
		pool.Start()

		var runs atomic.Int32
		pool.ScheduleEvery(interval, func() *Task {
			task := NewTask()
			task.Execute = func(context.Context) error {
				runs.Add(1)
				return nil
			}
			return task
		})

		time.Sleep(interval)
		synctest.Wait()
		if got := runs.Load(); got != 1 {
			t.Fatalf("runs after first tick = %d, want 1", got)
		}

		pool.Stop()
		time.Sleep(2 * interval)
		synctest.Wait()
		if got := runs.Load(); got != 1 {
			t.Fatalf("runs after Stop = %d, want 1", got)
		}
	})
}

func TestScheduleEveryCancelsTaskRejectedDuringStop(t *testing.T) {
	pool := NewWorkerPool(1)
	pool.Start()
	defer pool.Stop()

	entered := make(chan struct{})
	release := make(chan struct{})
	signalEntered := sync.OnceFunc(func() { close(entered) })
	releaseFactory := sync.OnceFunc(func() { close(release) })
	defer releaseFactory()

	task := NewTask()
	task.Execute = func(context.Context) error { return nil }
	pool.ScheduleEvery(time.Millisecond, func() *Task {
		signalEntered()
		<-release
		return task
	})
	<-entered

	stopped := make(chan struct{})
	go func() {
		pool.Stop()
		close(stopped)
	}()
	waitForCondition(t, func() bool {
		pool.workLock.RLock()
		defer pool.workLock.RUnlock()
		return !pool.isWorking
	})
	releaseFactory()
	select {
	case <-stopped:
	case <-time.After(time.Second):
		t.Fatal("Stop did not finish after the factory was released")
	}
	if state := task.State(); state != TaskStateCancelled {
		t.Fatalf("task state after Stop = %s, want Cancelled", state)
	}
}

func TestScheduleEveryReplacesRetryingRound(t *testing.T) {
	const interval = 100 * time.Millisecond

	pool := NewWorkerPool(1)
	pool.Start()
	defer pool.Stop()

	var (
		mu       sync.Mutex
		tasks    []*Task
		attempts atomic.Int32
	)
	cancel := pool.ScheduleEvery(interval, func() *Task {
		task := NewTask()
		task.MaxRetries = 3
		task.BaseDelay = time.Hour
		task.Execute = func(context.Context) error {
			if attempts.Add(1) == 1 {
				return errors.New("first attempt fails")
			}
			return nil
		}
		mu.Lock()
		tasks = append(tasks, task)
		mu.Unlock()
		return task
	})
	defer cancel()

	waitForCondition(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(tasks) == 1 && tasks[0].State() == TaskStateRetrying
	})
	waitForCondition(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(tasks) >= 2 && tasks[1].State() == TaskStateSuccess
	})
	cancel()

	mu.Lock()
	first, second := tasks[0], tasks[1]
	mu.Unlock()

	if got := first.State(); got != TaskStateCancelled {
		t.Fatalf("first round state = %s, want %s", got, TaskStateCancelled)
	}
	if got := second.State(); got != TaskStateSuccess {
		t.Fatalf("second round state = %s, want %s", got, TaskStateSuccess)
	}
	if got := attempts.Load(); got != 2 {
		t.Fatalf("attempts = %d, want 2", got)
	}
}

func TestWorkerPoolSkipsCancelledQueuedTask(t *testing.T) {
	pool := NewWorkerPool(1)
	pool.Start()
	defer pool.Stop()

	release := make(chan struct{})
	started := make(chan struct{})
	blocker := NewTask()
	blocker.Execute = func(context.Context) error {
		close(started)
		<-release
		return nil
	}
	if err := pool.SubmitWithContext(context.Background(), blocker); err != nil {
		t.Fatal(err)
	}
	<-started

	var runs atomic.Int32
	task := NewTask()
	task.Execute = func(context.Context) error {
		runs.Add(1)
		return nil
	}
	if err := pool.SubmitWithContext(context.Background(), task); err != nil {
		t.Fatal(err)
	}
	if err := task.TransitionTo(TaskStateCancelled); err != nil {
		t.Fatalf("cancel queued task: %v", err)
	}

	close(release)
	pool.Stop()

	if got := runs.Load(); got != 0 {
		t.Fatalf("cancelled queued task ran %d times, want 0", got)
	}
	if got := task.State(); got != TaskStateCancelled {
		t.Fatalf("task state = %s, want %s", got, TaskStateCancelled)
	}
}

func waitForCondition(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("condition not met within 2s")
		}
		time.Sleep(time.Millisecond)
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
