package main

import (
	"context"
	"log"
	"os"
	"testing"
	"time"
)

func newTestService() *JobService {
	logger := log.New(os.Stdout, "", log.LstdFlags)
	return NewJobService(2, logger)
}

func newTestServiceNoWorkers() *JobService {
	logger := log.New(os.Stdout, "", log.LstdFlags)
	return &JobService{
		jobs:          make(map[string]*Job),
		queue:         make(chan *Job, 128),
		accepting:     true,
		logger:        logger,
		maxQueueDepth: 128,
		jobTimeout:    30 * time.Second,
	}
}

func TestJobCreation(t *testing.T) {
	svc := newTestService()

	job, err := svc.SubmitJob("email")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// job may already be running by the time we inspect it
	if job.Status != StatusPending && job.Status != StatusRunning {
		t.Fatalf("expected pending or running, got %s", job.Status)
	}

	got, err := svc.GetJob(job.ID)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got.ID != job.ID {
		t.Fatalf("expected job ID %s, got %s", job.ID, got.ID)
	}
}

func TestJobLifecycle(t *testing.T) {
	svc := newTestService()

	job, err := svc.SubmitJob("email")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	time.Sleep(800 * time.Millisecond) // allow job to finish

	got, err := svc.GetJob(job.ID)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if got.Status != StatusCompleted {
		t.Fatalf("expected completed, got %s", got.Status)
	}
}

func TestConcurrentJobs(t *testing.T) {
	svc := newTestService()

	n := 20
	for i := 0; i < n; i++ {
		_, err := svc.SubmitJob("email")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	}

	deadline := time.Now().Add(7 * time.Second)

	for {
		jobs := svc.ListJobs()
		if len(jobs) == n {
			allDone := true
			for _, j := range jobs {
				if j.Status != StatusCompleted {
					allDone = false
					break
				}
			}
			if allDone {
				break
			}
		}

		if time.Now().After(deadline) {
			t.Fatalf("jobs did not complete in time")
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func TestCancelJob(t *testing.T) {
	svc := newTestService()

	job, err := svc.SubmitJob("email")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	time.Sleep(100 * time.Millisecond) // let it start

	err = svc.CancelJob(job.ID)
	if err != nil {
		t.Fatalf("unexpected cancel error: %v", err)
	}

	time.Sleep(300 * time.Millisecond)

	got, err := svc.GetJob(job.ID)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if got.Status != StatusCancelled {
		t.Fatalf("expected cancelled, got %s", got.Status)
	}
}

func TestQueueFull(t *testing.T) {
	svc := newTestServiceNoWorkers()

	// queue depth = 128
	for i := 0; i < 128; i++ {
		_, err := svc.SubmitJob("email")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	}

	_, err := svc.SubmitJob("email")
	if err != ErrQueueFull {
		t.Fatalf("expected ErrQueueFull, got %v", err)
	}
}

func TestJobTimeout(t *testing.T) {
	svc := newTestService()
	svc.jobTimeout = 300 * time.Millisecond // force timeout

	job, err := svc.SubmitJob("email")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	time.Sleep(600 * time.Millisecond)

	got, err := svc.GetJob(job.ID)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if got.Status != StatusFailed {
		t.Fatalf("expected failed (timeout), got %s", got.Status)
	}
}

func TestShutdownStopsAccepting(t *testing.T) {
	svc := newTestService()

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	svc.Shutdown(ctx)

	_, err := svc.SubmitJob("email")
	if err != ErrNotAccepting {
		t.Fatalf("expected ErrNotAccepting, got %v", err)
	}
}

func TestShutdownWaitsForInflightJobs(t *testing.T) {
	svc := newTestService()

	_, err := svc.SubmitJob("email")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	start := time.Now()
	svc.Shutdown(ctx)
	elapsed := time.Since(start)

	if elapsed < 300*time.Millisecond {
		t.Fatalf("shutdown returned too early, inflight job not completed")
	}
}
