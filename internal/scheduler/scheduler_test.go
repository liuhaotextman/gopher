package scheduler

import "testing"

func TestTransitionTo(t *testing.T) {
	taskP := NewTask()
	err := taskP.TransitionTo(TaskStateRunning)
	if err != nil {
		t.Fatal(err)
	}
	if taskP.State() != TaskStateRunning {
		t.Fatal("transition to task state is not running")
	}
	err = taskP.TransitionTo(TaskStateSuccess)
	if taskP.State() != TaskStateSuccess {
		t.Fatal("transition to task state is not success")
	}

	task2 := NewTask()
	err = task2.TransitionTo(TaskStateSuccess)
	if err == nil {
		t.Fatal("transition to task state is not valid")
	}

	task3 := NewTask()
	_ = task3.TransitionTo(TaskStateRunning)
	_ = task3.TransitionTo(TaskStateSuccess)
	if task3.State() != TaskStateSuccess {
		t.Fatal("transition to task state is not success")
	}
	err = task3.TransitionTo(TaskStateRunning)
	if err == nil {
		t.Fatal("transition to task state is not valid")
	}

	task4 := NewTask()
	err = task4.TransitionTo(TaskStateCancelled)
	if err != nil {
		t.Fatal("pending should have been cancelled")
	}

	task5 := NewTask()
	_ = task5.TransitionTo(TaskStateRunning)
	if task5.State() != TaskStateRunning {
		t.Fatal("transition to task state is not running")
	}
	err = task5.TransitionTo(TaskStateCancelled)
	if err != nil {
		t.Fatal("running should have been cancelled")
	}
	t.Log("is pass")
}
