package api

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"strconv"

	"github.com/ojaswit10/dos/internal/job"
	"github.com/ojaswit10/dos/internal/store"
)

// JobStore is what the API needs from storage — not how it's done.
// *store.Store (Postgres) satisfies it automatically: Go checks the methods match.
type JobStore interface {
	CreateJob(ctx context.Context, p store.CreateJobParams) (job.Job, error)
	GetJob(ctx context.Context, id int64) (job.Job, error)
}

// Handler holds what the HTTP functions need (the "waiter").
type Handler struct {
	store JobStore
}

func NewHandler(s JobStore) *Handler {
	return &Handler{store: s}
}

// Routes maps "METHOD /path" to handler functions (Go 1.22+ router).
func (h *Handler) Routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", h.health)
	mux.HandleFunc("POST /jobs", h.createJob)
	mux.HandleFunc("GET /jobs/{id}", h.getJob)
	return mux
}

func (h *Handler) health(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

// createJobRequest is the only shape a client may send.
type createJobRequest struct {
	Type        string          `json:"type"`
	Payload     json.RawMessage `json:"payload"`
	MaxAttempts int             `json:"max_attempts"`
	// M6: optional per-job time limit
	TimeoutSeconds int `json:"timeout_seconds"`
}

func (h *Handler) createJob(w http.ResponseWriter, r *http.Request) {
	// cap body at 1 MB
	r.Body = http.MaxBytesReader(w, r.Body, 1<<20)

	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields() // reject {"status":"done"} and typos

	var req createJobRequest
	if err := dec.Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON body")
		return
	}

	// validate + defaults
	if req.Type == "" {
		writeError(w, http.StatusBadRequest, "type is required")
		return
	}
	if len(req.Payload) == 0 {
		req.Payload = json.RawMessage(`{}`)
	}
	if req.MaxAttempts == 0 {
		req.MaxAttempts = 3
	}
	if req.MaxAttempts < 1 || req.MaxAttempts > 10 {
		writeError(w, http.StatusBadRequest, "max_attempts must be between 1 and 10")
		return
	}
	// M6: default 30s, max 1 hour
	if req.TimeoutSeconds == 0 {
		req.TimeoutSeconds = 30
	}
	if req.TimeoutSeconds < 1 || req.TimeoutSeconds > 3600 {
		writeError(w, http.StatusBadRequest, "timeout_seconds must be between 1 and 3600")
		return
	}

	//createjob takes ctx and createjobparams type
	//createjob returns j and err
	// r.Context() is cancelled if the client disconnects
	j, err := h.store.CreateJob(r.Context(), store.CreateJobParams{
		Type:           req.Type,
		Payload:        req.Payload,
		MaxAttempts:    req.MaxAttempts,
		TimeoutSeconds: req.TimeoutSeconds,
	})
	if err != nil {
		log.Printf("create job: %v", err)                                     // real error for us
		writeError(w, http.StatusInternalServerError, "could not create job") // generic for client
		return
	}

	//here we know if the job was created
	writeJSON(w, http.StatusCreated, j)
}

func (h *Handler) getJob(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil || id < 1 {
		writeError(w, http.StatusBadRequest, "invalid job id")
		return
	}

	j, err := h.store.GetJob(r.Context(), id)
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "job not found")
		return
	}
	if err != nil {
		log.Printf("get job %d: %v", id, err)
		writeError(w, http.StatusInternalServerError, "could not fetch job")
		return
	}

	writeJSON(w, http.StatusOK, j)
}

// writeJSON: headers first, then status, then body (order matters).
func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(v); err != nil {
		log.Printf("write response: %v", err)
	}
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}
