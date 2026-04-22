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
	ErrNotAccepting     = errors.New("Service not accepting new jobs")
)

type JobService struct {
	mu           sync.RWMutex
	jobs         map[string]*Job
	queue        chan *Job
	wg           sync.WaitGroup
	accepting    bool
	logger       *log.Logger
	jobCtx       map[string]context.Context
	jobCancelCtx map[string]context.CancelFunc
}

func NewJobService(workerCount int, logger *log.Logger) *JobService {
	if workerCount <= 0 {
		workerCount = 4
	}
	s := &JobService{
		jobs:         make(map[string]*Job),
		queue:        make(chan *Job, 128),
		accepting:    true,
		logger:       logger,
		jobCtx:       make(map[string]context.Context),
		jobCancelCtx: make(map[string]context.CancelFunc),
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
func (s *JobService) Wait() {
	s.wg.Wait()
}

var idCounter uint64

func (s *JobService) nextID() string {
	id := atomic.AddUint64(&idCounter, 1)
	return fmt.Sprintf("job-%d", id)
}

func (s *JobService) SubmitJob(jobType string) (*Job, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if !s.accepting {
		return nil, ErrNotAccepting
	}
	ctx, cancel := context.WithCancel(context.Background())

	now := time.Now()
	job := &Job{
		ID:        s.nextID(),
		Type:      jobType,
		Status:    StatusPending,
		CreatedAt: now,
		UpdatedAt: now,
	}
	s.jobs[job.ID] = job
	s.jobCtx[job.ID] = ctx
	s.jobCancelCtx[job.ID] = cancel
	s.wg.Add(1)
	s.queue <- job
	s.logger.Printf("job %s created", job.ID)
	return job, nil
}

func (s *JobService) GetJob(id string) (*Job, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	job, ok := s.jobs[id]
	if !ok {
		return nil, ErrJobNotFound
	}
	cp := *job
	return &cp, nil
}

func (s *JobService) ListJobs() []*Job {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]*Job, 0, len(s.jobs))
	for _, job := range s.jobs {
		cp := *job
		out = append(out, &cp)
	}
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
	if cancel, ok := s.jobCancelCtx[id]; ok {
		cancel()
		delete(s.jobCancelCtx, id)
		delete(s.jobCtx, id)
	}
	s.logger.Printf("job %s cancelled", id)
	return nil
}

func (s *JobService) getJobContext(id string) context.Context {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.jobCtx[id]
}

func (s *JobService) updateJobStatus(id string, status string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if job, ok := s.jobs[id]; ok {
		job.Status = status
		job.UpdatedAt = time.Now()
	}
}

func (s *JobService) worker(idx int) {
	for job := range s.queue {
		s.runJob(job)
	}
}

func (s *JobService) runJob(job *Job) {
	defer s.wg.Done()
	ctx := s.getJobContext(job.ID)
	if ctx == nil {
		s.updateJobStatus(job.ID, StatusFailed)
		return
	}
	s.updateJobStatus(job.ID, StatusRunning)
	s.logger.Printf("job %s started", job.ID)

	stages := 3
	stageDuration := 200 * time.Millisecond
	for i := 0; i < stages; i++ {
		select {
		case <-ctx.Done():
			s.updateJobStatus(job.ID, StatusCancelled)
			s.logger.Printf("job %s cancelled during execution", job.ID)
			return
		case <-time.After(stageDuration):
			// simulate work
		}
	}
	s.mu.Lock()
	delete(s.jobCtx, job.ID)
	delete(s.jobCancelCtx, job.ID)
	s.mu.Unlock()

	s.updateJobStatus(job.ID, StatusCompleted)
	s.logger.Printf("job %s completed ", job.ID)
}

func (s *JobService) Shutdown() {
	s.mu.Lock()
	if !s.accepting {
		s.mu.Unlock()
		return
	}
	s.accepting = false
	s.mu.Unlock()
	s.logger.Printf("job Service shutting down : stopping queue")
	close(s.queue)

	s.wg.Wait()
	s.logger.Printf("job Service shutdown complete")
}
