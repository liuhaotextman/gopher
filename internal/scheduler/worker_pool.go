package scheduler

import (
	"context"
	"errors"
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
				if task.Execute == nil {
					continue
				}
				_ = task.TransitionTo(TaskStateRunning)
				err := task.Execute(context.Background())
				if err != nil {
					task.Error = err
					_ = task.TransitionTo(TaskStateFailed)
					continue
				}
				_ = task.TransitionTo(TaskStateSuccess)
			}
		}()
	}
}

func (p *WorkerPool) Submit(task *Task) error {
	p.workLock.RLock()
	defer p.workLock.RUnlock()
	if !p.isWorking {
		return errors.New("worker pool is not running")
	}
	p.taskChan <- task
	return nil
}

func (p *WorkerPool) Stop() {
	p.workLock.Lock()
	p.isWorking = false
	p.workLock.Unlock()

	p.closeOnce.Do(func() {
		close(p.taskChan)
	})

	p.wg.Wait()
}
