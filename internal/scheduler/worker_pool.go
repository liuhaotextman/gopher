package scheduler

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"sync"
	"time"
)

var errPoolNotRunning = errors.New("worker pool is not running")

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

// Start launches the workers once. Calls after Stop have no effect.
func (p *WorkerPool) Start() {
	p.workLock.Lock()
	defer p.workLock.Unlock()

	if p.isWorking || p.stopCtx.Err() != nil {
		return
	}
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
	// 状态机是唯一的执行许可：取消方与 Worker 竞争同一轮时，
	// 只有成功转到 Running 的一方可以执行；失败说明任务已被取消，
	// 或同一实例被重复提交。
	err := task.TransitionTo(TaskStateRunning)
	if err != nil {
		return
	}
	ctx := context.Background()
	if task.Timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(context.Background(), task.Timeout)
		defer cancel()
	}
	if err := task.Execute(ctx); err != nil {
		task.Error = err
		_, retryCount := task.Status()
		if retryCount >= task.MaxRetries {
			_ = task.TransitionTo(TaskStateFailed)
			return
		}
		p.retrySubmit(task)
		return
	}
	_ = task.TransitionTo(TaskStateSuccess)
}

func (p *WorkerPool) retrySubmit(task *Task) {
	// 先取得 Retrying 状态再安排退避：若新 tick 或 Stop 已经取消该轮，
	// 这里必须放弃，不能启动一个无人取消的定时器。
	if err := task.TransitionTo(TaskStateRetrying); err != nil {
		return
	}
	waitCtx := p.stopCtx
	if task.roundCtx != nil {
		waitCtx = task.roundCtx
	}
	delay := p.delay(task)
	p.retryWg.Add(1)
	timer := time.NewTimer(delay)
	go func() {
		defer p.retryWg.Done()
		defer timer.Stop()
		select {
		case <-timer.C:
			if err := p.SubmitWithContext(waitCtx, task); err != nil {
				task.cancelUnstarted(nil)
			}
		case <-waitCtx.Done():
			task.cancelUnstarted(nil)
		}
	}()
}

func (p *WorkerPool) delay(task *Task) time.Duration {
	_, retryCount := task.Status()
	delay := task.BaseDelay * (1 << uint(retryCount-1))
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
	if !p.isWorking || p.stopCtx.Err() != nil {
		p.workLock.Unlock()
		task.cancelUnstarted(nil)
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
				task.cancelUnstarted(nil)
			}
		case <-p.stopCtx.Done():
			task.cancelUnstarted(nil)
		}
	}()
}

// ScheduleEvery 以固定节拍（Fixed Rate）重复执行任务，直到 cancel 或 pool.Stop。
//
// 每个 tick 调用 newTask 生成一个全新的 *Task，调用方不得跨轮次复用实例：
// 上一轮结束时已进入终态，旧指针无法再转回 Running。
// 上一轮仍在执行时跳过该 tick；上一轮尚未开始（Pending/Retrying）时，
// 取消旧轮并由新轮替换。第一次触发发生在 interval 之后。
// cancel 只取消调度上下文，当前轮的清理由调度 goroutine 完成，
// 因此不是“调用返回即已取消”的同步语义；池未运行时返回空 cancel。
// interval 必须为正，newTask 不能为 nil。
func (p *WorkerPool) ScheduleEvery(interval time.Duration, newTask func() *Task) (cancel func()) {
	if interval <= 0 {
		panic("scheduler: non-positive interval for ScheduleEvery")
	}
	if newTask == nil {
		panic("scheduler: nil task factory for ScheduleEvery")
	}

	p.workLock.Lock()
	if !p.isWorking || p.stopCtx.Err() != nil {
		p.workLock.Unlock()
		return func() {}
	}
	p.scheduleWg.Add(1)
	p.workLock.Unlock()

	ctx, cancelCtx := context.WithCancel(p.stopCtx)
	var once sync.Once
	cancel = func() {
		once.Do(cancelCtx)
	}

	go func() {
		defer p.scheduleWg.Done()
		defer cancelCtx()
		p.runSchedule(ctx, interval, newTask)
	}()

	return cancel
}

func (p *WorkerPool) runSchedule(ctx context.Context, interval time.Duration, newTask func() *Task) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	var (
		prev       *Task
		prevCancel context.CancelFunc
	)
	defer func() {
		if prev != nil {
			prev.cancelUnstarted(nil)
			prevCancel()
		}
	}()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}

		if prev != nil {
			if prev.cancelUnstarted(nil) == TaskStateRunning {
				// Fixed Rate：上一轮还在执行，跳过本 tick，不重叠执行。
				continue
			}
			prevCancel()
			prev, prevCancel = nil, nil
		}

		task := newTask()
		if task == nil {
			continue
		}
		roundCtx, roundCancel := context.WithCancel(ctx)
		task.roundCtx = roundCtx
		prev, prevCancel = task, roundCancel

		if err := p.SubmitWithContext(roundCtx, task); err != nil {
			return
		}
	}
}

func (p *WorkerPool) SubmitWithContext(ctx context.Context, task *Task) error {
	p.workLock.RLock()
	defer p.workLock.RUnlock()
	if !p.isWorking || p.stopCtx.Err() != nil {
		return errPoolNotRunning
	}

	select {
	case p.taskChan <- task:
		return nil
	case <-p.stopCtx.Done():
		return errPoolNotRunning
	case <-ctx.Done():
		err := ctx.Err()
		task.cancelUnstarted(err)
		return err
	}
}

// Stop wakes blocked submitter and waits for accepted work and scheduling to finish.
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
