package scheduler

import (
	"context"
	"fmt"
	"runtime"
	"testing"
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
