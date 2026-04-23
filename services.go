package main

import (
	"context"
	"errors"
	"fmt"
	"log"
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

	// internal fields, not serialized
	ctx    context.Context    `json:"-"`
	cancel context.CancelFunc `json:"-"`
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

type JobService struct {
	mu        sync.RWMutex
	jobs      map[string]*Job
	queue     chan *Job
	wg        sync.WaitGroup
	accepting bool
	logger    *log.Logger

	maxQueueDepth int
	jobTimeout    time.Duration
}

var idCounter uint64

func (s *JobService) nextID() string {
	id := atomic.AddUint64(&idCounter, 1)
	return fmt.Sprintf("job-%d", id)
}

func NewJobService(workerCount int, logger *log.Logger) *JobService {
	if workerCount <= 0 {
		workerCount = 4
	}
	s := &JobService{
		jobs:          make(map[string]*Job),
		queue:         make(chan *Job, 128),
		accepting:     true,
		logger:        logger,
		maxQueueDepth: 128,
		jobTimeout:    30 * time.Second,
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
	s.mu.Lock()
	if !s.accepting {
		s.mu.Unlock()
		return nil, ErrNotAccepting
	}

	now := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), s.jobTimeout)

	job := &Job{
		ID:        s.nextID(),
		Type:      jobType,
		Status:    StatusPending,
		CreatedAt: now,
		UpdatedAt: now,
		ctx:       ctx,
		cancel:    cancel,
	}
	s.jobs[job.ID] = job
	s.wg.Add(1)

	// copy to return to caller (avoid sharing internal pointer)
	cp := *job
	s.mu.Unlock()

	// backpressure: non-blocking enqueue
	select {
	case s.queue <- job:
		s.logger.Printf("job %s created", job.ID)
		return &cp, nil
	default:
		// queue full → cleanup and fail
		s.mu.Lock()
		delete(s.jobs, job.ID)
		s.mu.Unlock()
		cancel()
		s.wg.Done()
		return nil, ErrQueueFull
	}
}

func (s *JobService) GetJob(id string) (*Job, error) {
	s.mu.RLock()
	job, ok := s.jobs[id]
	if !ok {
		s.mu.RUnlock()
		return nil, ErrJobNotFound
	}
	cp := *job
	s.mu.RUnlock()
	return &cp, nil
}

func (s *JobService) ListJobs() []*Job {
	s.mu.RLock()
	out := make([]*Job, 0, len(s.jobs))
	for _, job := range s.jobs {
		cp := *job
		out = append(out, &cp)
	}
	s.mu.RUnlock()
	return out
}

func (s *JobService) CancelJob(id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	job, ok := s.jobs[id]
	if !ok {
		return ErrJobNotFound
	}
	if job.Status == StatusCompleted || job.Status == StatusFailed || job.Status == StatusCancelled {
		return ErrJobNotCancelable
	}

	job.Status = StatusCancelled
	job.UpdatedAt = time.Now()
	if job.cancel != nil {
		job.cancel()
	}
	job.cancel = nil
	job.ctx = nil

	s.logger.Printf("job %s cancelled", id)
	return nil
}

func (s *JobService) updateJobStatus(id string, status string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if job, ok := s.jobs[id]; ok {
		job.Status = status
		job.UpdatedAt = time.Now()
		if status == StatusCompleted || status == StatusFailed || status == StatusCancelled {
			if job.cancel != nil {
				job.cancel()
			}
			job.cancel = nil
			job.ctx = nil
		}
	}
}

func (s *JobService) worker(idx int) {
	for job := range s.queue {
		s.runJob(job)
	}
}

func (s *JobService) runJob(job *Job) {
	defer s.wg.Done()

	s.mu.RLock()
	ctx := job.ctx
	s.mu.RUnlock()

	if ctx == nil {
		s.updateJobStatus(job.ID, StatusFailed)
		return
	}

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

	done := make(chan struct{})
	go func() {
		s.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		s.logger.Printf("job service shutdown complete")
	case <-ctx.Done():
		s.logger.Printf("job service shutdown timed out")
	}
}
