# Taskflow Job Orchestrator (Go)

A minimal, production-ready job orchestration service written in Go.

The system accepts jobs over HTTP, processes them asynchronously using goroutines and channels, and exposes operational endpoints for health, readiness, and lifecycle management.

The focus of this project is concurrency correctness, infrastructure readiness, and clean maintainable design.

---

## Features

- Asynchronous job execution using goroutines and channels
- Thread-safe job store (mutex-protected)
- Job lifecycle management (created → started → completed/failed)
- Job cancellation support
- Health and readiness endpoints
- Graceful shutdown (SIGINT/SIGTERM)
- Race-condition safe (validated with `go test -race`)

---

## Project Structure

main.go          server setup, routing, graceful shutdown
handlers.go      HTTP handlers, validation, JSON responses
service.go       job queue, worker logic, concurrency, state management
service_test.go  lifecycle, concurrency, cancellation tests
handlers_test.go optional HTTP tests

---

### Prerequisites

- Go 1.20 or newer

### Build

go build -o taskflow-infra

### Run

./taskflow-infra

The service runs on:
http://localhost:8000

### Run Tests

go test -race ./...

---

## API Reference

### Create Job

POST /jobs

Request:
{ "type": "email" }

Response:
{
"id": "123",
"status": "pending"
}

---

### List Jobs

GET /jobs

---

### Get Job

GET /jobs/{id}

---

### Cancel Job


DELETE /jobs/{id}

- Cancels a pending or running job
- Completed jobs cannot be canceled

---

### Health Check

GET /health

Returns 200 OK if the service is alive.

---

### Readiness Check

GET /ready

- 200 OK if the service can accept new work
- 503 Service Unavailable if not ready (e.g., queue is full or shutting down)

---

## Deployment

### Build Linux Binary

GOOS=linux GOARCH=amd64 go build -o taskflow-infra

### Copy to EC2

scp -i key.pem taskflow-infra ec2-user@<EC2_IP>:/home/   ec2-user/

### Run Service

Manual:
./taskflow-infra


### Verify

curl http://<EC2_IP>:8000/health

---

## Design Notes

### Concurrency

- Jobs are pushed into a buffered channel
- Worker goroutines process jobs asynchronously
- A mutex protects access to the shared job map
- Race conditions are validated using the Go race detector

### Job Lifecycle

- created: job accepted but not yet processed
- started: worker is executing job
- completed: job finished successfully
- failed: job encountered an error

### Cancellation

- Implemented using context.Context
- Workers listen for cancellation signals during execution

### Storage

- In-memory map protected by mutex
- No persistence across restarts

### Graceful Shutdown

- SIGINT and SIGTERM signals are handled
- Server stops accepting new requests
- In-queue jobs are allowed to complete

### Readiness and Liveness

- /health indicates the service is running
- /ready indicates the service can accept new work

### Backpressure

- Job queue is bounded
- Requests are rejected when the queue is full
---

## Testing

The test suite covers:

- Job creation
- Lifecycle transitions
- Concurrent job submissions
- Cancellation behavior
- Edge cases

Run all tests with:

go test -race ./...

---
