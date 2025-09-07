package handlers

import (
	"InnerQueue/internal/pkg/queue"
	"encoding/json"
	"net/http"
	"sync/atomic"
)

type API struct {
	Queue     *queue.TaskQueue
	Accepting *int32
}

func NewAPI(q *queue.TaskQueue, accepting *int32) *API {
	return &API{Queue: q, Accepting: accepting}
}

func (api *API) EnqueueHandler(w http.ResponseWriter, r *http.Request) {
	if atomic.LoadInt32(api.Accepting) == 0 {
		http.Error(w, "shutting down", http.StatusServiceUnavailable)
		return
	}
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	var t queue.Task
	if err := json.NewDecoder(r.Body).Decode(&t); err != nil {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	t.State = queue.StateQueued
	t.Retries = 0
	if t.MaxRetries < 0 {
		t.MaxRetries = 0
	}
	ok := api.Queue.Enqueue(&t)
	if !ok {
		http.Error(w, "queue full", http.StatusTooManyRequests)
		return
	}
	w.WriteHeader(http.StatusAccepted)
}

func (api *API) HealthzHandler(w http.ResponseWriter, r *http.Request) {
	w.WriteHeader(http.StatusOK)
	_, err := w.Write([]byte("ok"))
	if err != nil {
		return
	}
}
