package scheduler

import (
	"context"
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
		workerPool.Submit(tasks[i])
	}
	workerPool.Stop()
	workerPool.Submit(NewTask())
	for i := 0; i < taskNum; i++ {
		if tasks[i].State() != TaskStateSuccess && tasks[i].State() != TaskStateFailed {
			t.Errorf("tasks[%d] never run...", i)
		}
	}
}
