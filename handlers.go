package main

import (
	"encoding/json"
	"log"
	"net/http"
	"strings"
)

type SubmitJobRequest struct {
	Type string `json:"type"`
}

type Server struct {
	svc    *JobService
	logger *log.Logger
	mux    *http.ServeMux
}

func NewServer(svc *JobService, logger *log.Logger) *Server {
	s := &Server{
		svc:    svc,
		logger: logger,
		mux:    http.NewServeMux(),
	}
	s.routes()
	return s
}

func (s *Server) routes() {
	s.mux.Handle("/health", s.logMiddleware(http.HandlerFunc(s.handleHealth)))
	s.mux.Handle("/ready", s.logMiddleware(http.HandlerFunc(s.handleReady)))
	s.mux.Handle("/jobs", s.logMiddleware(http.HandlerFunc(s.handleJobs)))
	s.mux.Handle("/jobs/", s.logMiddleware(http.HandlerFunc(s.handleJobsByID)))
}

func (s *Server) logMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.logger.Printf("request %s %s", r.Method, r.URL.Path)
		next.ServeHTTP(w, r)
	})
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	w.WriteHeader(http.StatusOK)
	if _, err := w.Write([]byte("ok")); err != nil {
		s.logger.Printf("error writing health response: %v", err)
	}
}

func (s *Server) handleReady(w http.ResponseWriter, r *http.Request) {
	if s.svc.IsReady() {
		w.WriteHeader(http.StatusOK)
		if _, err := w.Write([]byte("ready")); err != nil {
			s.logger.Printf("error writing ready response: %v", err)
		}
		return
	}
	http.Error(w, "not ready", http.StatusServiceUnavailable)
}

func (s *Server) handleSubmitJob(w http.ResponseWriter, r *http.Request) {
	defer r.Body.Close()

	var req SubmitJobRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid JSON", http.StatusBadRequest)
		return
	}
	t := strings.TrimSpace(req.Type)
	if t == "" {
		http.Error(w, "type is required", http.StatusBadRequest)
		return
	}
	if len(t) > 256 {
		http.Error(w, "type too long", http.StatusBadRequest)
		return
	}

	job, err := s.svc.SubmitJob(t)
	if err != nil {
		if err == ErrNotAccepting {
			http.Error(w, "server shutting down", http.StatusServiceUnavailable)
			return
		}
		if err == ErrQueueFull {
			http.Error(w, "queue full", http.StatusServiceUnavailable)
			return
		}
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusAccepted)
	if err := json.NewEncoder(w).Encode(job); err != nil {
		s.logger.Printf("error encoding submit job response: %v", err)
	}
}

func (s *Server) handleJobs(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodPost:
		s.handleSubmitJob(w, r)
	case http.MethodGet:
		s.handleListJobs(w, r)
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

func (s *Server) handleListJobs(w http.ResponseWriter, r *http.Request) {
	jobs := s.svc.ListJobs()
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(jobs); err != nil {
		s.logger.Printf("error encoding list jobs response: %v", err)
	}
}

func (s *Server) handleJobsByID(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimPrefix(r.URL.Path, "/jobs/")
	if id == "" || strings.Contains(id, "/") {
		http.NotFound(w, r)
		return
	}

	switch r.Method {
	case http.MethodGet:
		s.handleGetJob(w, r, id)
	case http.MethodDelete: // DELETE /jobs/{id}
		s.handleCancelJob(w, r, id)
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

func (s *Server) handleGetJob(w http.ResponseWriter, r *http.Request, id string) {
	job, err := s.svc.GetJob(id)
	if err != nil {
		if err == ErrJobNotFound {
			http.Error(w, "job not found", http.StatusNotFound)
			return
		}
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(job); err != nil {
		s.logger.Printf("error encoding get job response: %v", err)
	}
}

func (s *Server) handleCancelJob(w http.ResponseWriter, r *http.Request, id string) {
	err := s.svc.CancelJob(id)
	if err != nil {
		if err == ErrJobNotFound {
			http.Error(w, "job not found", http.StatusNotFound)
			return
		}
		if err == ErrJobNotCancelable {
			http.Error(w, "job not cancelable", http.StatusConflict)
			return
		}
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}
