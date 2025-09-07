package main

import (
	"InnerQueue/internal/app/handlers"
	"InnerQueue/internal/pkg/queue"
	gracefulshutdown "InnerQueue/internal/pkg/shutdown"
	"InnerQueue/internal/pkg/worker"
	"errors"
	"log"
	"math/rand"
	"net/http"
	"os"
	"strconv"
	"sync"
	"time"
)

func main() {
	rand.Seed(time.Now().UnixNano())
	workers := 4
	queueSize := 64
	if v := os.Getenv("WORKERS"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			workers = n
		}
	}
	if v := os.Getenv("QUEUE_SIZE"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			queueSize = n
		}
	}
	q := queue.NewTaskQueue(queueSize)
	var wg sync.WaitGroup
	var running int32
	shutdown := make(chan struct{})

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go worker.Worker(i, q, &wg, &running, shutdown)
	}

	accepting := int32(1)
	api := handlers.NewAPI(q, &accepting)
	mux := http.NewServeMux()
	mux.HandleFunc("/enqueue", api.EnqueueHandler)
	mux.HandleFunc("/healthz", api.HealthzHandler)

	server := &http.Server{Addr: ":8080", Handler: mux}

	go func() {
		log.Println("Server started on :8080")
		if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("ListenAndServe: %v", err)
		}
	}()

	gracefulshutdown.GracefulShutdown(server, &accepting, shutdown, &wg, q)
}
