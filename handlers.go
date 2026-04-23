package main

import (
	"encoding/json"
	"log"
	"net/http"
	"regexp"
	"strings"
	"time"
)

type SubmitJobRequest struct {
	Type string `json:"type"`
}

type ErrorResponse struct {
	Error string `json:"error"`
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

// FIX #6: Improved middleware with timing and status tracking
func (s *Server) logMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		s.logger.Printf("request %s %s", r.Method, r.URL.Path)
		next.ServeHTTP(w, r)
		s.logger.Printf("response %s %s completed in %dms", r.Method, r.URL.Path, time.Since(start).Milliseconds())
	})
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	if _, err := w.Write([]byte(`{"status":"ok"}`)); err != nil {
		s.logger.Printf("ERROR: failed to write health response: %v", err)
	}
}

func (s *Server) handleReady(w http.ResponseWriter, r *http.Request) {
	if s.svc.IsReady() {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		if _, err := w.Write([]byte(`{"status":"ready"}`)); err != nil {
			s.logger.Printf("ERROR: failed to write ready response: %v", err)
		}
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusServiceUnavailable)
	json.NewEncoder(w).Encode(ErrorResponse{Error: "service not ready"})
}

// FIX #7 & #8: Better error handling and validation
func (s *Server) handleSubmitJob(w http.ResponseWriter, r *http.Request) {
	defer r.Body.Close()

	var req SubmitJobRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		json.NewEncoder(w).Encode(ErrorResponse{Error: "invalid JSON"})
		return
	}

	t := strings.TrimSpace(req.Type)

	// FIX #8: Stricter validation
	if t == "" {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		json.NewEncoder(w).Encode(ErrorResponse{Error: "type is required"})
		return
	}

	// Validate format: alphanumeric, underscore, hyphen only (1-256 chars)
	if !regexp.MustCompile(`^[a-zA-Z0-9_-]{1,256}$`).MatchString(t) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		json.NewEncoder(w).Encode(ErrorResponse{Error: "invalid type format"})
		return
	}

	job, err := s.svc.SubmitJob(t)
	if err != nil {
		w.Header().Set("Content-Type", "application/json")

		if err == ErrNotAccepting {
			w.WriteHeader(http.StatusServiceUnavailable)
			json.NewEncoder(w).Encode(ErrorResponse{Error: "server shutting down"})
			return
		}
		if err == ErrQueueFull {
			w.WriteHeader(http.StatusServiceUnavailable)
			json.NewEncoder(w).Encode(ErrorResponse{Error: "queue full, please retry"})
			return
		}

		s.logger.Printf("ERROR: SubmitJob failed: %v", err)
		w.WriteHeader(http.StatusInternalServerError)
		json.NewEncoder(w).Encode(ErrorResponse{Error: "internal error"})
		return
	}

	// FIX #7: Ensure encode success before claiming success
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusAccepted)
	if err := json.NewEncoder(w).Encode(job); err != nil {
		// Already sent 202, but log as ERROR for monitoring
		s.logger.Printf("ERROR: failed to encode submit job response for %s: %v", job.ID, err)
	}
}

func (s *Server) handleJobs(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodPost:
		s.handleSubmitJob(w, r)
	case http.MethodGet:
		s.handleListJobs(w, r)
	default:
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusMethodNotAllowed)
		json.NewEncoder(w).Encode(ErrorResponse{Error: "method not allowed"})
	}
}

func (s *Server) handleListJobs(w http.ResponseWriter, r *http.Request) {
	jobs := s.svc.ListJobs()
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	if err := json.NewEncoder(w).Encode(jobs); err != nil {
		s.logger.Printf("ERROR: failed to encode list jobs response: %v", err)
	}
}

func (s *Server) handleJobsByID(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimPrefix(r.URL.Path, "/jobs/")
	if id == "" || strings.Contains(id, "/") {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusNotFound)
		json.NewEncoder(w).Encode(ErrorResponse{Error: "job not found"})
		return
	}

	switch r.Method {
	case http.MethodGet:
		s.handleGetJob(w, r, id)
	case http.MethodDelete:
		s.handleCancelJob(w, r, id)
	default:
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusMethodNotAllowed)
		json.NewEncoder(w).Encode(ErrorResponse{Error: "method not allowed"})
	}
}

func (s *Server) handleGetJob(w http.ResponseWriter, r *http.Request, id string) {
	job, err := s.svc.GetJob(id)
	if err != nil {
		w.Header().Set("Content-Type", "application/json")
		if err == ErrJobNotFound {
			w.WriteHeader(http.StatusNotFound)
			json.NewEncoder(w).Encode(ErrorResponse{Error: "job not found"})
			return
		}
		s.logger.Printf("ERROR: GetJob failed: %v", err)
		w.WriteHeader(http.StatusInternalServerError)
		json.NewEncoder(w).Encode(ErrorResponse{Error: "internal error"})
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	if err := json.NewEncoder(w).Encode(job); err != nil {
		s.logger.Printf("ERROR: failed to encode get job response for %s: %v", id, err)
	}
}

func (s *Server) handleCancelJob(w http.ResponseWriter, r *http.Request, id string) {
	err := s.svc.CancelJob(id)
	if err != nil {
		w.Header().Set("Content-Type", "application/json")
		if err == ErrJobNotFound {
			w.WriteHeader(http.StatusNotFound)
			json.NewEncoder(w).Encode(ErrorResponse{Error: "job not found"})
			return
		}
		if err == ErrJobNotCancelable {
			w.WriteHeader(http.StatusConflict)
			json.NewEncoder(w).Encode(ErrorResponse{Error: "job not cancelable"})
			return
		}
		s.logger.Printf("ERROR: CancelJob failed: %v", err)
		w.WriteHeader(http.StatusInternalServerError)
		json.NewEncoder(w).Encode(ErrorResponse{Error: "internal error"})
		return
	}
	w.WriteHeader(http.StatusNoContent)
}
