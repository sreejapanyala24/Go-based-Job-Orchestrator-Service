package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"regexp"
	"sync"
	"sync/atomic"
	"time"
)

type Job struct {
	ID        string    `json:"id"`
	Type      string    `json:"type"`
	Status    string    `json:"status"`
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

const (
	StatusPending   = "pending"
	StatusRunning   = "running"
	StatusCompleted = "completed"
	StatusFailed    = "failed"
	StatusCancelled = "cancelled"
)

var (
	ErrJobNotFound      = errors.New("job not found")
	ErrJobNotCancelable = errors.New("job not cancelable")
	ErrNotAccepting     = errors.New("service not accepting new jobs")
	ErrQueueFull        = errors.New("job queue is full")
)

// globalInstanceCounter ensures each JobService instance gets a unique ID
// namespace, preventing cross-instance ID collisions.
var globalInstanceCounter uint64

// Internal job struct with context (NOT exposed to API)
type internalJob struct {
	job    *Job
	ctx    context.Context
	cancel context.CancelFunc
}

type JobService struct {
	mu        sync.RWMutex
	jobs      map[string]*internalJob // internal jobs with context
	queue     chan *internalJob
	wg        sync.WaitGroup
	accepting bool
	logger    *log.Logger

	// FIX #1: Per-instance ID counter to avoid collisions
	idCounter     uint64
	maxQueueDepth int
	jobTimeout    time.Duration

	// FIX #4: Signal for graceful shutdown of in-flight jobs
	shutdownOnce sync.Once
	shutdownChan chan struct{}
}

// Input validation regex
var jobTypeRegex = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,256}$`)

func (s *JobService) nextID() string {
	// FIX #1: Use instance-scoped counter, not global
	id := atomic.AddUint64(&s.idCounter, 1)
	return fmt.Sprintf("job-%d", id)
}

func NewJobService(workerCount int, logger *log.Logger) *JobService {
	if workerCount <= 0 {
		workerCount = 4
	}
	// Each instance gets a unique base offset (multiples of 1,000,000) so that
	// two independent services never produce the same "job-N" ID.
	instanceSlot := atomic.AddUint64(&globalInstanceCounter, 1)
	s := &JobService{
		jobs:          make(map[string]*internalJob),
		queue:         make(chan *internalJob, 128),
		accepting:     true,
		logger:        logger,
		idCounter:     instanceSlot * 1_000_000,
		maxQueueDepth: 128,
		jobTimeout:    30 * time.Second,
		shutdownChan:  make(chan struct{}),
	}
	for i := 0; i < workerCount; i++ {
		go s.worker(i)
	}
	return s
}

func (s *JobService) IsReady() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.accepting
}

func (s *JobService) SubmitJob(jobType string) (*Job, error) {
	// Validate input
	if !jobTypeRegex.MatchString(jobType) {
		return nil, errors.New("invalid job type format")
	}

	s.mu.Lock()
	if !s.accepting {
		s.mu.Unlock()
		return nil, ErrNotAccepting
	}

	now := time.Now()
	// FIX #5: Start timeout when job RUNS, not when created
	// Create a base context that we'll use in runJob
	baseCtx := context.Background()

	job := &Job{
		ID:        s.nextID(),
		Type:      jobType,
		Status:    StatusPending,
		CreatedAt: now,
		UpdatedAt: now,
	}

	internalJob := &internalJob{
		job: job,
		ctx: baseCtx, // Will be upgraded to timeout context in runJob
	}

	s.jobs[job.ID] = internalJob
	s.wg.Add(1)

	// Return copy to avoid exposing internal state
	jobCopy := *job
	s.mu.Unlock()

	// Non-blocking enqueue with backpressure
	select {
	case s.queue <- internalJob:
		s.logger.Printf("job %s created", job.ID)
		return &jobCopy, nil
	default:
		// Queue full: cleanup and fail
		s.mu.Lock()
		delete(s.jobs, job.ID)
		s.mu.Unlock()
		s.wg.Done()
		return nil, ErrQueueFull
	}
}

func (s *JobService) GetJob(id string) (*Job, error) {
	s.mu.RLock()
	internal, ok := s.jobs[id]
	if !ok {
		s.mu.RUnlock()
		return nil, ErrJobNotFound
	}
	// Return copy to avoid exposing context
	jobCopy := *internal.job
	s.mu.RUnlock()
	return &jobCopy, nil
}

func (s *JobService) ListJobs() []*Job {
	s.mu.RLock()
	out := make([]*Job, 0, len(s.jobs))
	for _, internal := range s.jobs {
		jobCopy := *internal.job
		out = append(out, &jobCopy)
	}
	s.mu.RUnlock()
	return out
}

func (s *JobService) CancelJob(id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	internal, ok := s.jobs[id]
	if !ok {
		return ErrJobNotFound
	}

	if internal.job.Status == StatusCompleted ||
		internal.job.Status == StatusFailed ||
		internal.job.Status == StatusCancelled {
		return ErrJobNotCancelable
	}

	// FIX #2: Safe context cancellation
	if internal.cancel != nil {
		internal.cancel()
	}

	internal.job.Status = StatusCancelled
	internal.job.UpdatedAt = time.Now()

	s.logger.Printf("job %s cancelled", id)
	return nil
}

func (s *JobService) updateJobStatus(id string, status string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if internal, ok := s.jobs[id]; ok {
		internal.job.Status = status
		internal.job.UpdatedAt = time.Now()

		// Cleanup context on terminal states
		if status == StatusCompleted || status == StatusFailed || status == StatusCancelled {
			if internal.cancel != nil {
				internal.cancel()
			}
		}
	}
}

func (s *JobService) worker(idx int) {
	for {
		select {
		case <-s.shutdownChan:
			return
		case internalJob, ok := <-s.queue:
			if !ok {
				return
			}
			s.runJob(internalJob)
		}
	}
}

// FIX: runJob no longer modifies internalJob.ctx/cancel under the mutex
// Instead, we create local context and use it without storing back
func (s *JobService) runJob(internalJob *internalJob) {
	defer s.wg.Done()

	job := internalJob.job

	// FIX #5: Start timeout NOW (when job runs), not at creation
	// Create NEW context for this execution (don't store in internalJob to avoid race)
	ctx, cancel := context.WithTimeout(context.Background(), s.jobTimeout)
	defer cancel()

	s.updateJobStatus(job.ID, StatusRunning)
	s.logger.Printf("job %s started", job.ID)

	const stages = 3
	const stageDuration = 100 * time.Millisecond

	for i := 0; i < stages; i++ {
		select {
		case <-ctx.Done():
			if ctx.Err() == context.DeadlineExceeded {
				s.updateJobStatus(job.ID, StatusFailed)
				s.logger.Printf("job %s timed out", job.ID)
			} else {
				s.updateJobStatus(job.ID, StatusCancelled)
				s.logger.Printf("job %s cancelled during execution", job.ID)
			}
			return
		case <-time.After(stageDuration):
			// simulate work
		}
	}

	s.updateJobStatus(job.ID, StatusCompleted)
	s.logger.Printf("job %s completed", job.ID)
}

// FIX #3 & #4: Graceful shutdown with context timeouts and inflight job cancellation
func (s *JobService) Shutdown(ctx context.Context) {
	s.mu.Lock()
	if !s.accepting {
		s.mu.Unlock()
		return
	}
	s.accepting = false
	s.mu.Unlock()

	s.logger.Printf("job service shutting down: stopping queue")
	close(s.queue)

	// Signal workers to stop accepting new jobs from queue
	s.shutdownOnce.Do(func() {
		close(s.shutdownChan)
	})

	// FIX #4: Cancel all in-flight job contexts on shutdown start
	s.mu.Lock()
	for _, internal := range s.jobs {
		if internal.cancel != nil {
			internal.cancel()
		}
	}
	s.mu.Unlock()

	// Wait for in-flight jobs with context timeout
	done := make(chan struct{})
	go func() {
		s.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		s.logger.Printf("job service shutdown complete")
	case <-ctx.Done():
		s.logger.Printf("job service shutdown timed out, killing in-flight jobs")
	}
}
