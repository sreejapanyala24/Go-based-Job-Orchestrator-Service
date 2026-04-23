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
		jobs:          make(map[string]*internalJob),
		queue:         make(chan *internalJob, 128),
		accepting:     true,
		logger:        logger,
		maxQueueDepth: 128,
		jobTimeout:    30 * time.Second,
		shutdownChan:  make(chan struct{}),
	}
}

// Helper: Wait for job to reach target status with timeout
func waitForJobStatus(t *testing.T, svc *JobService, id string, targetStatus string, timeout time.Duration) *Job {
	t.Helper()
	deadline := time.Now().Add(timeout)

	for time.Now().Before(deadline) {
		job, err := svc.GetJob(id)
		if err != nil {
			t.Fatalf("GetJob failed: %v", err)
		}
		if job.Status == targetStatus {
			return job
		}
		time.Sleep(10 * time.Millisecond)
	}

	t.Fatalf("timeout waiting for job %s to reach status %q", id, targetStatus)
	return nil
}

// Test: Basic job creation and metadata
func TestJobCreation(t *testing.T) {
	svc := newTestService()

	job, err := svc.SubmitJob("email")
	if err != nil {
		t.Fatalf("SubmitJob failed: %v", err)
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

	// Verify it's stored
	stored, err := svc.GetJob(job.ID)
	if err != nil {
		t.Fatalf("GetJob failed: %v", err)
	}

	if stored.ID != job.ID {
		t.Fatalf("expected stored job ID %q, got %q", job.ID, stored.ID)
	}
}

// Test: Job lifecycle (pending → running → completed)
func TestJobLifecycle(t *testing.T) {
	svc := newTestService()

	job, err := svc.SubmitJob("email")
	if err != nil {
		t.Fatalf("SubmitJob failed: %v", err)
	}

	// Job should complete in ~300ms (3 stages * 100ms each)
	final := waitForJobStatus(t, svc, job.ID, StatusCompleted, 2*time.Second)

	if final.Status != StatusCompleted {
		t.Fatalf("expected status %q, got %q", StatusCompleted, final.Status)
	}

	if !final.UpdatedAt.After(final.CreatedAt) {
		t.Fatalf("expected UpdatedAt to be after CreatedAt")
	}
}

// Test: Concurrent job submissions
func TestConcurrentJobs(t *testing.T) {
	svc := newTestService()

	const numJobs = 20
	jobIDs := make([]string, numJobs)

	// Submit all jobs concurrently
	for i := 0; i < numJobs; i++ {
		go func(idx int) {
			job, err := svc.SubmitJob("batch")
			if err != nil {
				t.Errorf("SubmitJob failed: %v", err)
				return
			}
			jobIDs[idx] = job.ID
		}(i)
	}

	// Wait for all jobs to complete
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		jobs := svc.ListJobs()
		if len(jobs) != numJobs {
			time.Sleep(10 * time.Millisecond)
			continue
		}

		allComplete := true
		for _, j := range jobs {
			if j.Status != StatusCompleted {
				allComplete = false
				break
			}
		}

		if allComplete {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}

	t.Fatalf("not all %d jobs completed within timeout", numJobs)
}

// Test: Job cancellation
func TestCancelJob(t *testing.T) {
	svc := newTestService()

	job, err := svc.SubmitJob("email")
	if err != nil {
		t.Fatalf("SubmitJob failed: %v", err)
	}

	// Give job time to start running
	time.Sleep(100 * time.Millisecond)

	// Cancel the job
	err = svc.CancelJob(job.ID)
	if err != nil {
		t.Fatalf("CancelJob failed: %v", err)
	}

	// Wait for status to be cancelled
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		j, err := svc.GetJob(job.ID)
		if err != nil {
			t.Fatalf("GetJob failed: %v", err)
		}

		if j.Status == StatusCancelled {
			return
		}

		if j.Status == StatusCompleted {
			t.Fatalf("job completed instead of being cancelled")
		}

		time.Sleep(10 * time.Millisecond)
	}

	t.Fatalf("job %s did not reach cancelled state", job.ID)
}

// Test: Cannot cancel already completed job
func TestCancelCompletedJob(t *testing.T) {
	svc := newTestService()

	job, err := svc.SubmitJob("email")
	if err != nil {
		t.Fatalf("SubmitJob failed: %v", err)
	}

	// Wait for job to complete
	waitForJobStatus(t, svc, job.ID, StatusCompleted, 2*time.Second)

	// Try to cancel completed job
	err = svc.CancelJob(job.ID)
	if err == nil {
		t.Fatalf("expected error when cancelling completed job")
	}

	if err != ErrJobNotCancelable {
		t.Fatalf("expected ErrJobNotCancelable, got %v", err)
	}
}

// Test: Queue full behavior
func TestQueueFull(t *testing.T) {
	svc := newTestServiceNoWorkers()

	// Fill queue (capacity = 128)
	for i := 0; i < 128; i++ {
		_, err := svc.SubmitJob("email")
		if err != nil {
			t.Fatalf("unexpected error at iteration %d: %v", i, err)
		}
	}

	// Next job should fail
	_, err := svc.SubmitJob("email")
	if err == nil {
		t.Fatalf("expected ErrQueueFull, got nil")
	}

	if err != ErrQueueFull {
		t.Fatalf("expected ErrQueueFull, got %v", err)
	}
}

// Test: Job timeout (timeout starts when job runs, not when created)
func TestJobTimeout(t *testing.T) {
	svc := newTestService()
	svc.jobTimeout = 200 * time.Millisecond // Short timeout to force timeout

	job, err := svc.SubmitJob("email")
	if err != nil {
		t.Fatalf("SubmitJob failed: %v", err)
	}

	// Wait longer than timeout to ensure it fails
	final := waitForJobStatus(t, svc, job.ID, StatusFailed, 2*time.Second)

	if final.Status != StatusFailed {
		t.Fatalf("expected status %q, got %q", StatusFailed, final.Status)
	}
}

// Test: GetJob returns error for non-existent job
func TestGetNonExistentJob(t *testing.T) {
	svc := newTestService()

	_, err := svc.GetJob("does-not-exist")
	if err == nil {
		t.Fatalf("expected error for non-existent job")
	}

	if err != ErrJobNotFound {
		t.Fatalf("expected ErrJobNotFound, got %v", err)
	}
}

// Test: List jobs returns all submitted jobs
func TestListJobs(t *testing.T) {
	svc := newTestService()

	const numJobs = 5
	for i := 0; i < numJobs; i++ {
		_, err := svc.SubmitJob("email")
		if err != nil {
			t.Fatalf("SubmitJob failed: %v", err)
		}
	}

	// Wait for all to be in system
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		jobs := svc.ListJobs()
		if len(jobs) == numJobs {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}

	t.Fatalf("expected %d jobs, got fewer", numJobs)
}

// Test: IsReady returns true when accepting, false after shutdown
func TestIsReady(t *testing.T) {
	svc := newTestService()

	if !svc.IsReady() {
		t.Fatalf("expected IsReady to return true initially")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer cancel()

	svc.Shutdown(ctx)

	if svc.IsReady() {
		t.Fatalf("expected IsReady to return false after shutdown")
	}
}

// Test: Shutdown stops accepting new jobs
func TestShutdownStopsAccepting(t *testing.T) {
	svc := newTestService()

	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer cancel()

	svc.Shutdown(ctx)

	_, err := svc.SubmitJob("email")
	if err == nil {
		t.Fatalf("expected error when submitting after shutdown")
	}

	if err != ErrNotAccepting {
		t.Fatalf("expected ErrNotAccepting, got %v", err)
	}
}

// Test: Shutdown waits for in-flight jobs to complete
func TestShutdownWaitsForInflightJobs(t *testing.T) {
	svc := newTestService()

	job, err := svc.SubmitJob("email")
	if err != nil {
		t.Fatalf("SubmitJob failed: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	start := time.Now()
	svc.Shutdown(ctx)
	elapsed := time.Since(start)

	// Job should take ~300ms (3 stages * 100ms). Shutdown should wait for it.
	if elapsed < 200*time.Millisecond {
		t.Fatalf("shutdown returned too early (%dms), inflight job not given time to complete", elapsed.Milliseconds())
	}

	// Verify job completed
	finalJob, err := svc.GetJob(job.ID)
	if err != nil {
		t.Fatalf("GetJob failed: %v", err)
	}

	if finalJob.Status != StatusCompleted && finalJob.Status != StatusCancelled {
		t.Fatalf("expected job to complete or be cancelled, got %q", finalJob.Status)
	}
}

// Test: Shutdown timeout doesn't block forever
func TestShutdownTimeout(t *testing.T) {
	svc := newTestService()

	// Submit a job but give shutdown very little time
	_, err := svc.SubmitJob("email")
	if err != nil {
		t.Fatalf("SubmitJob failed: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	start := time.Now()
	svc.Shutdown(ctx)
	elapsed := time.Since(start)

	// Should timeout around 50ms, not wait longer
	if elapsed > 200*time.Millisecond {
		t.Fatalf("shutdown took too long (%dms), should have timed out", elapsed.Milliseconds())
	}
}

// Test: Invalid job type format is rejected
func TestInvalidJobType(t *testing.T) {
	svc := newTestService()

	testCases := []struct {
		name    string
		jobType string
	}{
		{"empty", ""},
		{"too long", "a" + string(make([]byte, 300))}, // > 256 chars
		{"special chars", "job@#$%"},
		{"spaces", "job type"},
		{"newline", "job\ntype"},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := svc.SubmitJob(tc.jobType)
			if err == nil {
				t.Fatalf("expected error for invalid job type: %q", tc.jobType)
			}
		})
	}
}

// Test: Valid job type formats are accepted
func TestValidJobTypes(t *testing.T) {
	svc := newTestService()

	testCases := []string{
		"email",
		"batch_job",
		"job-123",
		"JOB",
		"a",
		"test-job_1",
	}

	for _, jobType := range testCases {
		t.Run(jobType, func(t *testing.T) {
			job, err := svc.SubmitJob(jobType)
			if err != nil {
				t.Fatalf("unexpected error for valid job type %q: %v", jobType, err)
			}
			if job.Type != jobType {
				t.Fatalf("expected job type %q, got %q", jobType, job.Type)
			}
		})
	}
}

// Test: Multiple service instances have independent ID sequences
func TestMultipleServiceInstances(t *testing.T) {
	svc1 := newTestService()
	svc2 := newTestService()

	job1, err := svc1.SubmitJob("type1")
	if err != nil {
		t.Fatalf("SubmitJob on svc1 failed: %v", err)
	}

	job2, err := svc2.SubmitJob("type2")
	if err != nil {
		t.Fatalf("SubmitJob on svc2 failed: %v", err)
	}

	// IDs should be different (from different counter sequences)
	if job1.ID == job2.ID {
		t.Fatalf("expected different IDs from different services, got %q for both", job1.ID)
	}

	// Both should have format job-N, but different N
	if job1.ID == "job-1" || job2.ID == "job-1" {
		// At least one should NOT be job-1
		if job1.ID == job2.ID {
			t.Fatalf("both services generated same ID: %s", job1.ID)
		}
	}
}

// Test: Job data is copied (not shared reference) on return
func TestJobDataCopy(t *testing.T) {
	svc := newTestService()

	job1, err := svc.SubmitJob("email")
	if err != nil {
		t.Fatalf("SubmitJob failed: %v", err)
	}

	job2, err := svc.GetJob(job1.ID)
	if err != nil {
		t.Fatalf("GetJob failed: %v", err)
	}

	// Both should have same data initially
	if job1.ID != job2.ID || job1.Type != job2.Type {
		t.Fatalf("job data mismatch")
	}

	// Wait for job2 to change status in service
	waitForJobStatus(t, svc, job1.ID, StatusCompleted, 2*time.Second)

	// Get updated version
	job3, _ := svc.GetJob(job1.ID)

	// job1 should still be pending/old status, job3 should be completed
	// This verifies we're getting copies, not references
	if job1.Status == job3.Status && job3.Status == StatusCompleted {
		t.Fatalf("job1 should not have been modified (should be different reference)")
	}
}

// Test: Race condition check - concurrent reads/writes
func TestConcurrentAccess(t *testing.T) {
	svc := newTestService()

	// Submit some jobs
	var jobID string
	job, _ := svc.SubmitJob("email")
	jobID = job.ID

	done := make(chan error, 10)

	// Concurrent GetJob calls
	for i := 0; i < 5; i++ {
		go func() {
			_, err := svc.GetJob(jobID)
			done <- err
		}()
	}

	// Concurrent ListJobs calls
	for i := 0; i < 5; i++ {
		go func() {
			_ = svc.ListJobs()
			done <- nil
		}()
	}

	// Collect results
	for i := 0; i < 10; i++ {
		err := <-done
		if err != nil && err != ErrJobNotFound {
			t.Fatalf("concurrent access failed: %v", err)
		}
	}
}

// Benchmark: Job submission throughput
func BenchmarkSubmitJob(b *testing.B) {
	svc := newTestService()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		svc.SubmitJob("email")
	}
	b.StopTimer()

	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer cancel()
	svc.Shutdown(ctx)
}

// Benchmark: Job retrieval
func BenchmarkGetJob(b *testing.B) {
	svc := newTestService()
	job, _ := svc.SubmitJob("email")

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		svc.GetJob(job.ID)
	}
	b.StopTimer()

	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer cancel()
	svc.Shutdown(ctx)
}
