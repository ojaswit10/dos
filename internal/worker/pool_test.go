package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ojaswit10/dos/internal/job"
	"github.com/ojaswit10/dos/internal/store"
)

// fakeStore records what the pool asked for, so no Postgres is needed.
type fakeStore struct {
	mu           sync.Mutex // the heartbeat goroutine and the test both use it
	calls        []string   // e.g. "complete 1 w1"
	lastMsg      string
	lastDelay    time.Duration
	heartbeats   int
	heartbeatErr error
}

func (f *fakeStore) record(action string, id int64, workerID string) {
	f.calls = append(f.calls, fmt.Sprintf("%s %d %s", action, id, workerID))
}

func (f *fakeStore) ClaimJob(ctx context.Context, workerID string) (job.Job, error) {
	return job.Job{}, store.ErrNoJobs
}

func (f *fakeStore) CompleteJob(ctx context.Context, id int64, workerID string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.record("complete", id, workerID)
	return ctx.Err()
}

func (f *fakeStore) RetryJob(ctx context.Context, id int64, workerID string, errMsg string, delay time.Duration) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.record("retry", id, workerID)
	f.lastMsg, f.lastDelay = errMsg, delay
	return nil
}

func (f *fakeStore) FailJob(ctx context.Context, id int64, workerID string, errMsg string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.record("fail", id, workerID)
	f.lastMsg = errMsg
	return nil
}

func (f *fakeStore) Heartbeat(ctx context.Context, id int64, workerID string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.heartbeats++
	return f.heartbeatErr
}

func (f *fakeStore) ReapStaleJobs(ctx context.Context, staleAfter time.Duration) ([]job.Job, error) {
	return nil, nil
}

// wantCalls checks the exact list of results written to the store.
func (f *fakeStore) wantCalls(t *testing.T, want ...string) {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	if strings.Join(f.calls, ", ") != strings.Join(want, ", ") {
		t.Errorf("store calls = %q, want %q", f.calls, want)
	}
}

func testJob(attempts, maxAttempts int) job.Job {
	return job.Job{ID: 1, Type: "test", Attempts: attempts, MaxAttempts: maxAttempts, TimeoutSeconds: 30}
}

func TestBackoff(t *testing.T) {
	tests := []struct {
		attempt int
		max     time.Duration // the jittered delay must be between max/2 and max
	}{
		{-1, time.Second}, // nonsense input is treated as attempt 1
		{0, time.Second},
		{1, time.Second},
		{2, 2 * time.Second},
		{3, 4 * time.Second},
		{9, 256 * time.Second},
		{10, 5 * time.Minute}, // 512s -> capped
		{20, 5 * time.Minute},
		{1000, 5 * time.Minute}, // would overflow the shift without the guard
	}
	for _, tt := range tests {
		for range 1000 { // random, so try many times
			if d := backoff(tt.attempt); d < tt.max/2 || d > tt.max {
				t.Fatalf("backoff(%d) = %v, want between %v and %v", tt.attempt, d, tt.max/2, tt.max)
			}
		}
	}
}

func TestHandleFailure(t *testing.T) {
	temp := errors.New("temporary")

	tests := []struct {
		name string
		job  job.Job
		err  error
		want string
	}{
		{"temporary error, attempts left", testJob(1, 3), temp, "retry 1 w1"},
		{"temporary error, last attempt", testJob(3, 3), temp, "fail 1 w1"},
		{"permanent error on first attempt", testJob(1, 3), Permanent(temp), "fail 1 w1"},
		{"only one attempt allowed", testJob(1, 1), temp, "fail 1 w1"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := &fakeStore{}
			NewPool(f, 1, "test").handleFailure("w1", tt.job, tt.err)

			f.wantCalls(t, tt.want)
			if f.lastMsg != "temporary" {
				t.Errorf("saved error = %q, want %q", f.lastMsg, "temporary")
			}
			if strings.HasPrefix(tt.want, "retry") && f.lastDelay < 500*time.Millisecond {
				t.Errorf("retry delay = %v, want at least 500ms", f.lastDelay)
			}
		})
	}
}

func TestProcess(t *testing.T) {
	t.Run("success completes the job", func(t *testing.T) {
		f := &fakeStore{}
		p := NewPool(f, 1, "test")
		p.Register("test", func(context.Context, json.RawMessage) error { return nil })
		p.process(context.Background(), "w1", testJob(1, 3))
		f.wantCalls(t, "complete 1 w1")
	})

	t.Run("unknown type is dead at once", func(t *testing.T) {
		f := &fakeStore{}
		NewPool(f, 1, "test").process(context.Background(), "w1", testJob(1, 3))
		f.wantCalls(t, "fail 1 w1")
	})

	t.Run("timeout is retried", func(t *testing.T) {
		f := &fakeStore{}
		p := NewPool(f, 1, "test")
		p.Register("test", func(ctx context.Context, _ json.RawMessage) error {
			<-ctx.Done()
			return ctx.Err()
		})
		j := testJob(1, 3)
		j.TimeoutSeconds = 1
		p.process(context.Background(), "w1", j)
		f.wantCalls(t, "retry 1 w1")
		if f.lastMsg != "timed out after 1s" {
			t.Errorf("saved error = %q", f.lastMsg)
		}
	})

	t.Run("interrupted by shutdown writes nothing (the reaper requeues it)", func(t *testing.T) {
		f := &fakeStore{}
		p := NewPool(f, 1, "test")
		ctx, shutdown := context.WithCancel(context.Background())
		p.Register("test", func(ctx context.Context, _ json.RawMessage) error {
			shutdown()
			<-ctx.Done()
			return ctx.Err()
		})
		p.process(ctx, "w1", testJob(1, 3))
		f.wantCalls(t)
	})

	t.Run("job that finishes during shutdown is still saved", func(t *testing.T) {
		f := &fakeStore{}
		p := NewPool(f, 1, "test")
		ctx, shutdown := context.WithCancel(context.Background())
		p.Register("test", func(context.Context, json.RawMessage) error {
			shutdown()
			return nil
		})
		p.process(ctx, "w1", testJob(1, 3))
		f.wantCalls(t, "complete 1 w1")
	})
}

func TestHeartbeat(t *testing.T) {
	t.Run("beats while the handler runs, stops after", func(t *testing.T) {
		f := &fakeStore{}
		p := NewPool(f, 1, "test")
		p.HeartbeatInterval = 5 * time.Millisecond

		_, cancel := context.WithCancel(context.Background())
		defer cancel()
		stop := p.startHeartbeat("w1", 1, cancel)
		deadline := time.Now().Add(5 * time.Second)
		for {
			f.mu.Lock()
			n := f.heartbeats
			f.mu.Unlock()
			if n >= 3 {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("only %d heartbeats", n)
			}
			time.Sleep(time.Millisecond)
		}
		stop() // waits for the goroutine, so reading without the lock is safe now

		before := f.heartbeats
		time.Sleep(30 * time.Millisecond)
		if f.heartbeats != before {
			t.Error("heartbeat still running after stop")
		}
	})

	t.Run("losing the job cancels the handler", func(t *testing.T) {
		f := &fakeStore{heartbeatErr: fmt.Errorf("heartbeat: %w", store.ErrLockLost)}
		p := NewPool(f, 1, "test")
		p.HeartbeatInterval = 5 * time.Millisecond

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		stop := p.startHeartbeat("w1", 1, cancel)
		defer stop()
		select {
		case <-ctx.Done():
		case <-time.After(5 * time.Second):
			t.Fatal("handler context was not cancelled")
		}
	})
}

// Two processes started with the same WORKER_NAME must not share worker IDs.
func TestPoolNamesAreUnique(t *testing.T) {
	a, b := NewPool(&fakeStore{}, 1, "worker"), NewPool(&fakeStore{}, 1, "worker")
	if a.name == b.name {
		t.Errorf("both pools are named %q", a.name)
	}
}
