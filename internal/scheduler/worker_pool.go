package scheduler

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"sync"
	"time"
)

type WorkerPool struct {
	workerNum  int
	taskChan   chan *Task
	wg         sync.WaitGroup
	closeOnce  sync.Once
	isWorking  bool
	workLock   sync.RWMutex
	maxDelay   time.Duration
	stopCtx    context.Context
	stopCancel context.CancelFunc
	retryWg    sync.WaitGroup
	scheduleWg sync.WaitGroup
}

func NewWorkerPool(workerNum int) *WorkerPool {
	stopCtx, stopCancel := context.WithCancel(context.Background())
	return &WorkerPool{
		workerNum:  workerNum,
		taskChan:   make(chan *Task, workerNum),
		maxDelay:   3600 * time.Second,
		stopCtx:    stopCtx,
		stopCancel: stopCancel,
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
	ctx := context.Background()
	if task.Timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(context.Background(), task.Timeout)
		defer cancel()
	}
	if err := task.Execute(ctx); err != nil {
		task.Error = err
		if task.RetryCount >= task.MaxRetries {
			_ = task.TransitionTo(TaskStateFailed)
			return
		}
		p.retrySubmit(ctx, task)
		return
	}
	_ = task.TransitionTo(TaskStateSuccess)
}

func (p *WorkerPool) retrySubmit(ctx context.Context, task *Task) {
	p.retryWg.Add(1)
	task.RetryCount++
	_ = task.TransitionTo(TaskStateRetrying)
	delay := p.delay(task)
	timer := time.NewTimer(delay)
	go func() {
		defer p.retryWg.Done()
		defer timer.Stop()
		select {
		case <-timer.C:
			if err := p.SubmitWithContext(p.stopCtx, task); err != nil {
				_ = task.TransitionTo(TaskStateCancelled)
			}
		case <-p.stopCtx.Done():
			_ = task.TransitionTo(TaskStateCancelled)
		}
	}()
}

func (p *WorkerPool) delay(task *Task) time.Duration {
	delay := task.BaseDelay * (1 << uint(task.RetryCount-1))
	if delay <= 0 {
		return 0
	}
	if p.maxDelay > 0 && delay > p.maxDelay {
		delay = p.maxDelay
	}

	return delay - time.Duration(rand.Intn(int(delay)))
}

func (p *WorkerPool) ScheduleAfter(delay time.Duration, task *Task) {
	p.workLock.Lock()
	if p.isWorking == false {
		_ = task.TransitionTo(TaskStateCancelled)
		p.workLock.Unlock()
		return
	}

	p.scheduleWg.Add(1)
	p.workLock.Unlock()

	timer := time.NewTimer(delay)
	go func() {
		defer p.scheduleWg.Done()
		defer timer.Stop()

		select {
		case <-timer.C:
			if err := p.SubmitWithContext(p.stopCtx, task); err != nil {
				_ = task.TransitionTo(TaskStateCancelled)
			}
		case <-p.stopCtx.Done():
			_ = task.TransitionTo(TaskStateCancelled)
		}
	}()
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
	p.stopCancel()

	p.workLock.Lock()
	p.isWorking = false
	p.closeOnce.Do(func() {
		close(p.taskChan)
	})
	p.workLock.Unlock()

	p.wg.Wait()
	p.retryWg.Wait()
	p.scheduleWg.Wait()
}
