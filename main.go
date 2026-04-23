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
	jobService := NewJobService(4, logger)
	server := NewServer(jobService, logger)

	httpServer := &http.Server{
		Addr:         ":8000",
		Handler:      server.mux,
		ReadTimeout:  10 * time.Second,
		WriteTimeout: 10 * time.Second,
		IdleTimeout:  60 * time.Second,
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

	// FIX #3: Independent contexts for job service and HTTP server
	// Job service gets 3 seconds to finish in-flight jobs
	jobCtx, jobCancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer jobCancel()

	logger.Println("Stopping job service...")
	jobService.Shutdown(jobCtx)

	// HTTP server gets 2 seconds to gracefully close connections
	httpCtx, httpCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer httpCancel()

	logger.Println("Stopping HTTP server...")
	if err := httpServer.Shutdown(httpCtx); err != nil {
		logger.Printf("HTTP shutdown error: %v", err)
	}

	logger.Println("Shutdown complete")
}
