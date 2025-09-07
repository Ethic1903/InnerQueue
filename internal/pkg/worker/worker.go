package worker

import (
	"InnerQueue/internal/pkg/queue"
	"fmt"
	"log"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"
)

func Worker(id int, q *queue.TaskQueue, wg *sync.WaitGroup, running *int32, shutdown <-chan struct{}) {
	defer wg.Done()
	for {
		select {
		case <-shutdown:
			return
		default:
		}
		task := q.Dequeue()
		if task == nil {
			return
		}
		atomic.AddInt32(running, 1)
		log.Printf("[Worker %d] Start task %s (active: %d)", id, task.ID, atomic.LoadInt32(running))
		q.UpdateState(task.ID, queue.StateRunning)
		processWithRetry(task, q, id)
		atomic.AddInt32(running, -1)
		log.Printf("[Worker %d] Finish task %s (active: %d)", id, task.ID, atomic.LoadInt32(running))
	}
}

func processWithRetry(task *queue.Task, q *queue.TaskQueue, wid int) {
	for {
		err := processTask(task)
		if err == nil {
			log.Printf("[Worker %d] Task %s done", wid, task.ID)
			q.UpdateState(task.ID, queue.StateDone)
			return
		}
		log.Printf("[Worker %d] Task %s failed (attempt %d/%d): %v", wid, task.ID, task.Retries+1, task.MaxRetries, err)
		task.Retries++
		if task.Retries > task.MaxRetries {
			q.UpdateState(task.ID, queue.StateFailed)
			log.Printf("[Worker %d] Task %s marked as failed", wid, task.ID)
			return
		}
		backoff := time.Duration(100<<task.Retries) * time.Millisecond
		jitter := time.Duration(rand.Intn(100)) * time.Millisecond
		time.Sleep(backoff + jitter)
	}
}

func processTask(task *queue.Task) error {
	d := 100 + rand.Intn(400)
	time.Sleep(time.Duration(d) * time.Millisecond)
	if rand.Float32() < 0.2 {
		return fmt.Errorf("simulated error")
	}
	return nil
}
