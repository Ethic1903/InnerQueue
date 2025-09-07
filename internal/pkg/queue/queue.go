package queue

import (
	"sync"
)

type TaskState string

const (
	StateQueued  TaskState = "queued"
	StateRunning TaskState = "running"
	StateDone    TaskState = "done"
	StateFailed  TaskState = "failed"
)

type Task struct {
	ID         string    `json:"id"`
	Payload    string    `json:"payload"`
	MaxRetries int       `json:"max_retries"`
	State      TaskState `json:"-"`
	Retries    int       `json:"-"`
}

type TaskQueue struct {
	queue  chan *Task
	states sync.Map // id -> *Task
}

func NewTaskQueue(size int) *TaskQueue {
	return &TaskQueue{
		queue: make(chan *Task, size),
	}
}

func (q *TaskQueue) Enqueue(task *Task) bool {
	select {
	case q.queue <- task:
		q.states.Store(task.ID, task)
		return true
	default:
		return false
	}
}

func (q *TaskQueue) Dequeue() *Task {
	task, ok := <-q.queue
	if !ok {
		return nil
	}
	return task
}

func (q *TaskQueue) UpdateState(id string, state TaskState) {
	if t, ok := q.states.Load(id); ok {
		t.(*Task).State = state
	}
}

func (q *TaskQueue) GetState(id string) TaskState {
	if t, ok := q.states.Load(id); ok {
		return t.(*Task).State
	}
	return ""
}

func (q *TaskQueue) CloseQueue() {
	close(q.queue)
}
