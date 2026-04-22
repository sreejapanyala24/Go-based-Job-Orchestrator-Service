package main

import (
	"log"
	"os"
	"sync"
	"testing"
	"time"
)

// helper to create a JobService for tests
func newTestJobService(t *testing.T) *JobService {
	t.Helper()
	logger := log.New(os.Stdout, "[test] ", log.LstdFlags)
	return NewJobService(2, logger)
}

func waitForStatus(t *testing.T, svc *JobService, id string, target string, timeout time.Duration) *Job {
	t.Helper()
	deadline := time.Now().Add(timeout)

	for time.Now().Before(deadline) {
		job, err := svc.GetJob(id)
		if err != nil {
			t.Fatalf("GetJob returned error while waiting: %v", err)
		}
		if job.Status == target {
			return job
		}
		time.Sleep(10 * time.Millisecond)
	}

	t.Fatalf("timeout waiting for job %s to reach status %q", id, target)
	return nil
}

func TestJobCreation(t *testing.T) {
	svc := newTestJobService(t)

	job, err := svc.SubmitJob("email")
	if err != nil {
		t.Fatalf("SubmitJob returned error: %v", err)
	}

	if job.ID == "" {
		t.Fatalf("expected job ID to be set")
	}

	if job.Type != "email" {
		t.Fatalf("expected job type 'email', got %q", job.Type)
	}

	if job.Status != StatusPending {
		t.Fatalf("expected status %q, got %q", StatusPending, job.Status)
	}

	if job.CreatedAt.IsZero() {
		t.Fatalf("expected CreatedAt to be set")
	}

	if job.UpdatedAt.IsZero() {
		t.Fatalf("expected UpdatedAt to be set")
	}

	stored, err := svc.GetJob(job.ID)
	if err != nil {
		t.Fatalf("GetJob returned error: %v", err)
	}

	if stored.ID != job.ID {
		t.Fatalf("expected stored job ID %q, got %q", job.ID, stored.ID)
	}
}

func TestJobLifecycle(t *testing.T) {
	svc := newTestJobService(t)

	job, err := svc.SubmitJob("email")
	if err != nil {
		t.Fatalf("SubmitJob returned error: %v", err)
	}

	final := waitForStatus(t, svc, job.ID, StatusCompleted, 2*time.Second)

	if final.Status != StatusCompleted {
		t.Fatalf("expected status %q, got %q", StatusCompleted, final.Status)
	}

	if !final.UpdatedAt.After(final.CreatedAt) {
		t.Fatalf("expected UpdatedAt to be after CreatedAt")
	}
}

func TestConcurrencyMultipleJobs(t *testing.T) {
	svc := newTestJobService(t)

	const n = 20
	var wg sync.WaitGroup
	wg.Add(n)

	ids := make([]string, n)

	for i := 0; i < n; i++ {
		go func(idx int) {
			defer wg.Done()
			job, err := svc.SubmitJob("batch")
			if err != nil {
				t.Errorf("SubmitJob error: %v", err)
				return
			}
			ids[idx] = job.ID
		}(i)
	}

	wg.Wait()

	// wait for all jobs to complete
	for _, id := range ids {
		if id == "" {
			t.Fatalf("expected job ID to be set for all jobs")
		}
		final := waitForStatus(t, svc, id, StatusCompleted, 3*time.Second)
		if final.Status != StatusCompleted {
			t.Fatalf("job %s did not complete, status=%q", id, final.Status)
		}
	}
}

func TestCancelJob(t *testing.T) {
	svc := newTestJobService(t)

	job, err := svc.SubmitJob("long")
	if err != nil {
		t.Fatalf("SubmitJob returned error: %v", err)
	}

	// give it a moment to start running
	time.Sleep(100 * time.Millisecond)

	if err := svc.CancelJob(job.ID); err != nil {
		t.Fatalf("CancelJob returned error: %v", err)
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		j, err := svc.GetJob(job.ID)
		if err != nil {
			t.Fatalf("GetJob returned error: %v", err)
		}
		if j.Status == StatusCancelled {
			return
		}
		if j.Status == StatusCompleted {
			t.Fatalf("job %s completed after cancellation", job.ID)
		}
		time.Sleep(20 * time.Millisecond)
	}

	t.Fatalf("job %s did not reach cancelled state in time", job.ID)
}

func TestEdgeCases(t *testing.T) {
	svc := newTestJobService(t)

	_, err := svc.GetJob("does-not-exist")
	if err == nil {
		t.Fatalf("expected error for non-existent job")
	}
	if err != ErrJobNotFound {
		t.Fatalf("expected ErrJobNotFound, got %v", err)
	}

	job, err := svc.SubmitJob("short")
	if err != nil {
		t.Fatalf("SubmitJob returned error: %v", err)
	}

	waitForStatus(t, svc, job.ID, StatusCompleted, 2*time.Second)

	err = svc.CancelJob(job.ID)
	if err == nil {
		t.Fatalf("expected error when cancelling completed job")
	}
	if err != ErrJobNotCancelable {
		t.Fatalf("expected ErrJobNotCancelable, got %v", err)
	}
}
