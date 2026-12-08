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
	RetryCount int
	BaseDelay  time.Duration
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
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.state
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
	t.state = target
	t.UpdatedAt = time.Now()
	if slices.Contains([]TaskState{TaskStateSuccess, TaskStateFailed, TaskStateCancelled}, target) {
		t.FinishedAt = time.Now()
	}
	return nil
}
