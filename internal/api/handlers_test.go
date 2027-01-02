package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/ojaswit10/dos/internal/job"
	"github.com/ojaswit10/dos/internal/store"
)

// fakeStore stands in for Postgres: it remembers the params and returns err if set.
type fakeStore struct {
	created *store.CreateJobParams // nil = CreateJob was never called
	err     error
}

func (f *fakeStore) CreateJob(ctx context.Context, p store.CreateJobParams) (job.Job, error) {
	f.created = &p
	return job.Job{ID: 7, Type: p.Type, Payload: p.Payload, Status: job.StatusQueued}, f.err
}

func (f *fakeStore) GetJob(ctx context.Context, id int64) (job.Job, error) {
	return job.Job{ID: id, Type: "email", Payload: json.RawMessage(`{}`), Status: job.StatusDone}, f.err
}

// do sends one request through the real router and returns the recorded response.
func do(f *fakeStore, method, path, body string) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	NewHandler(f).Routes().ServeHTTP(rec, httptest.NewRequest(method, path, strings.NewReader(body)))
	return rec
}

func TestHealth(t *testing.T) {
	if rec := do(&fakeStore{}, "GET", "/health", ""); rec.Code != http.StatusOK {
		t.Errorf("status = %d, want 200", rec.Code)
	}
}

func TestCreateJob(t *testing.T) {
	tests := []struct {
		name, body        string
		payload           string
		attempts, timeout int
	}{
		{"defaults", `{"type":"email"}`, `{}`, 3, 30},
		{"all fields", `{"type":"email","payload":{"to":"a@b.com"},"max_attempts":10,"timeout_seconds":3600}`, `{"to":"a@b.com"}`, 10, 3600},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := &fakeStore{}
			rec := do(f, "POST", "/jobs", tt.body)
			if rec.Code != http.StatusCreated {
				t.Fatalf("status = %d, want 201, body %s", rec.Code, rec.Body)
			}
			p := f.created
			if p.Type != "email" || string(p.Payload) != tt.payload || p.MaxAttempts != tt.attempts || p.TimeoutSeconds != tt.timeout {
				t.Errorf("store got %+v (payload %s)", *p, p.Payload)
			}
			var got job.Job
			if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil || got.ID != 7 || got.Status != job.StatusQueued {
				t.Errorf("response = %+v, err %v", got, err)
			}
		})
	}
}

func TestCreateJobRejectsBadInput(t *testing.T) {
	tests := []struct{ name, body string }{
		{"empty body", ``},
		{"broken JSON", `{"type":`},
		{"missing type", `{"payload":{}}`},
		{"client sets status", `{"type":"email","status":"done"}`},
		{"wrong field type", `{"type":5}`},
		{"max_attempts negative", `{"type":"email","max_attempts":-1}`},
		{"max_attempts too big", `{"type":"email","max_attempts":11}`},
		{"timeout negative", `{"type":"email","timeout_seconds":-1}`},
		{"timeout too big", `{"type":"email","timeout_seconds":3601}`},
		{"body over 1 MB", `{"type":"` + strings.Repeat("a", 1<<20) + `"}`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := &fakeStore{}
			if rec := do(f, "POST", "/jobs", tt.body); rec.Code != http.StatusBadRequest {
				t.Errorf("status = %d, want 400, body %s", rec.Code, rec.Body)
			}
			if f.created != nil {
				t.Error("invalid job reached the store")
			}
		})
	}
}

func TestGetJob(t *testing.T) {
	tests := []struct {
		name, path string
		storeErr   error
		want       int
	}{
		{"found", "/jobs/7", nil, http.StatusOK},
		{"not found", "/jobs/7", store.ErrNotFound, http.StatusNotFound},
		{"not a number", "/jobs/abc", nil, http.StatusBadRequest},
		{"zero", "/jobs/0", nil, http.StatusBadRequest},
		{"db error", "/jobs/7", errors.New("db down"), http.StatusInternalServerError},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if rec := do(&fakeStore{err: tt.storeErr}, "GET", tt.path, ""); rec.Code != tt.want {
				t.Errorf("status = %d, want %d, body %s", rec.Code, tt.want, rec.Body)
			}
		})
	}
}

// Database details belong in our log, never in the client's response.
func TestStoreErrorIsNotLeaked(t *testing.T) {
	f := &fakeStore{err: errors.New("password=secret")}
	rec := do(f, "POST", "/jobs", `{"type":"email"}`)
	if rec.Code != http.StatusInternalServerError || strings.Contains(rec.Body.String(), "secret") {
		t.Errorf("status = %d, body %s", rec.Code, rec.Body)
	}
}
