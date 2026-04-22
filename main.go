package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"
)

func main() {
	logger := log.New(os.Stdout, "", log.LstdFlags)
	JobService := NewJobService(4, logger)
	server := NewServer(JobService, logger)

	httpServer := &http.Server{
		Addr:    ":8000",
		Handler: server.mux,
	}

	go func() {
		logger.Println("HTTP server starting on port 8000")
		if err := httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Fatalf("server error : %v", err)
		}
	}()

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)

	<-stop
	logger.Println("Shutdown signal received")

	JobService.Shutdown()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := httpServer.Shutdown(ctx); err != nil {
		logger.Fatalf("HTTP shutdown error : %v", err)
	}

	JobService.Wait()
	logger.Println("Shutdown complete")
}
