package shutdown

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
	"syscall"

	"InnerQueue/internal/pkg/queue"
)

func GracefulShutdown(server *http.Server, accepting *int32, shutdown chan struct{}, wg *sync.WaitGroup, q *queue.TaskQueue) {
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh
	log.Println("Shutting down...")
	atomic.StoreInt32(accepting, 0)
	close(shutdown)
	q.CloseQueue()
	if err := server.Shutdown(context.Background()); err != nil {
		log.Printf("HTTP server Shutdown: %v", err)
	}
	wg.Wait()
	log.Println("Shutdown complete")
}
