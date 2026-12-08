package scheduler

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/google/uuid"
)

type TaskState int

const (
	TaskStatePending   TaskState = iota // 待处理
	TaskStateRunning                    // 运行中
	TaskStateSuccess                    // 成功
	TaskStateFailed                     // 失败
	TaskStateCancelled                  // 取消
	TaskStateRetrying                   // 重试
)

func (s TaskState) String() string {
	switch s {
	case TaskStatePending:
		return "Pending"
	case TaskStateRunning:
		return "Running"
	case TaskStateSuccess:
		return "Success"
	case TaskStateFailed:
		return "Failed"
	case TaskStateCancelled:
		return "Cancelled"
	case TaskStateRetrying:
		return "Retrying"
	default:
		return "Unknown"
	}
}

var TaskTransitionMap = map[TaskState][]TaskState{
	TaskStatePending:   {TaskStateRunning, TaskStateCancelled},
	TaskStateRunning:   {TaskStateSuccess, TaskStateFailed, TaskStateCancelled, TaskStateRetrying},
	TaskStateSuccess:   {},
	TaskStateFailed:    {},
	TaskStateCancelled: {},
	TaskStateRetrying:  {TaskStateRunning, TaskStateCancelled},
}

type Task struct {
	ID         string
	state      TaskState
	CreatedAt  time.Time
	UpdatedAt  time.Time
	FinishedAt time.Time
	Execute    func(ctx context.Context) error
	Error      error
	mu         sync.RWMutex
	Timeout    time.Duration
	MaxRetries int
	BaseDelay  time.Duration
	retryCount int
	// roundCtx 仅由周期调度设置，用于取消该轮的重试退避；
	// 普通提交的任务为 nil，退避只受 pool.Stop 影响。
	roundCtx context.Context
}

func NewTask() *Task {
	return &Task{
		ID:        uuid.NewString(),
		state:     TaskStatePending,
		CreatedAt: time.Now(),
		UpdatedAt: time.Now(),
		BaseDelay: time.Second,
	}
}

func (t *Task) State() TaskState {
	state, _ := t.Status()
	return state
}

// Status returns the task state and retry count from the same point in time.
func (t *Task) Status() (state TaskState, retryCount int) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.state, t.retryCount
}

func (t *Task) TransitionTo(target TaskState) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	targetTransitions, ok := TaskTransitionMap[t.state]
	if !ok || targetTransitions == nil || len(targetTransitions) == 0 {
		return fmt.Errorf("task transition target %s not found", target)
	}
	if !slices.Contains(targetTransitions, target) {
		return fmt.Errorf("task transition target %s is not valid", target)
	}
	if target == TaskStateRetrying {
		t.retryCount++
	}
	t.setStateLocked(target)
	return nil
}

// cancelUnstarted cancels a pending task or retry and returns the resulting state.
func (t *Task) cancelUnstarted(err error) TaskState {
	t.mu.Lock()
	defer t.mu.Unlock()
	switch t.state {
	case TaskStatePending, TaskStateRetrying:
		if err != nil {
			t.Error = err
		}
		t.setStateLocked(TaskStateCancelled)
	}
	return t.state
}

func (t *Task) setStateLocked(target TaskState) {
	t.state = target
	t.UpdatedAt = time.Now()
	switch target {
	case TaskStateSuccess, TaskStateFailed, TaskStateCancelled:
		t.FinishedAt = t.UpdatedAt
	}
}
