package queue

import "testing"

func TestTaskQueue_Basic(t *testing.T) {
       q := NewTaskQueue(2)
       task := &Task{ID: "1", Payload: "p", MaxRetries: 1, State: StateQueued}
       if !q.Enqueue(task) {
	       t.Fatal("enqueue failed")
       }
       if q.GetState("1") != StateQueued {
	       t.Fatalf("state not queued: got %v", q.GetState("1"))
       }
       q.UpdateState("1", StateRunning)
       if q.GetState("1") != StateRunning {
	       t.Fatalf("state not running: got %v", q.GetState("1"))
       }
}
