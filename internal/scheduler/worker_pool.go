package scheduler

import (
	"context"
	"errors"
	"fmt"
	"sync"
)

type WorkerPool struct {
	workerNum int
	taskChan  chan *Task
	wg        sync.WaitGroup
	closeOnce sync.Once
	isWorking bool
	workLock  sync.RWMutex
}

func NewWorkerPool(workerNum int) *WorkerPool {
	return &WorkerPool{
		workerNum: workerNum,
		taskChan:  make(chan *Task, workerNum),
	}
}

func (p *WorkerPool) Start() {
	p.workLock.Lock()
	defer p.workLock.Unlock()

	p.isWorking = true
	for i := 0; i < p.workerNum; i++ {
		p.wg.Add(1)

		go func() {
			defer p.wg.Done()
			for task := range p.taskChan {
				p.runTask(task)
			}
		}()
	}
}

func (p *WorkerPool) runTask(task *Task) {
	defer func() {
		if err := recover(); err != nil {
			err, ok := err.(error)
			if !ok {
				err = errors.New(fmt.Sprint(err))
			}
			task.Error = err
			_ = task.TransitionTo(TaskStateFailed)
		}
	}()
	if task.Execute == nil {
		return
	}
	_ = task.TransitionTo(TaskStateRunning)
	if err := task.Execute(context.Background()); err != nil {
		task.Error = err
		_ = task.TransitionTo(TaskStateFailed)
		return
	}
	_ = task.TransitionTo(TaskStateSuccess)
}

func (p *WorkerPool) SubmitWithContext(ctx context.Context, task *Task) error {
	p.workLock.RLock()
	defer p.workLock.RUnlock()
	if !p.isWorking {
		return errors.New("worker pool is not running")
	}

	select {
	case p.taskChan <- task:
		return nil
	case <-ctx.Done():
		task.Error = ctx.Err()
		_ = task.TransitionTo(TaskStateCancelled)
		return ctx.Err()
	}
}

func (p *WorkerPool) Stop() {
	p.workLock.Lock()
	p.isWorking = false
	p.closeOnce.Do(func() {
		close(p.taskChan)
	})
	p.workLock.Unlock()

	p.wg.Wait()
}
