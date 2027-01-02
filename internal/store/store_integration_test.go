//go:build integration

// These tests need a real Postgres, so they only run when asked for:
//
//	docker compose up -d db
//	go test -tags integration ./internal/store
//
// Every test gets its own temporary schema (a private namespace with its own jobs
// table) that is dropped afterwards, so your real jobs are never touched.
package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/url"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/ojaswit10/dos/internal/job"
)

func newTestStore(t *testing.T) *Store {
	t.Helper()
	ctx := context.Background()

	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		dsn = "postgres://dos:dos@localhost:5433/dos?sslmode=disable"
	}

	admin, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("connect (is Postgres running?): %v", err)
	}
	schema := fmt.Sprintf("test_%016x", rand.Uint64())
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatalf("create schema: %v", err)
	}
	t.Cleanup(func() {
		if _, err := admin.Exec(ctx, "DROP SCHEMA "+schema+" CASCADE"); err != nil {
			t.Errorf("drop schema: %v", err)
		}
		admin.Close(ctx)
	})

	// search_path makes "jobs" mean "<schema>.jobs" on every connection of this pool
	u, err := url.Parse(dsn)
	if err != nil {
		t.Fatalf("parse DATABASE_URL: %v", err)
	}
	q := u.Query()
	q.Set("search_path", schema)
	u.RawQuery = q.Encode()

	s, err := New(ctx, u.String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close) // cleanups run last-in first-out: pool closes, then the schema is dropped

	files, err := filepath.Glob("../../migrations/*.sql") // sorted by name
	if err != nil || len(files) == 0 {
		t.Fatalf("no migrations found: %v", err)
	}
	for _, f := range files {
		sql, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		// simple protocol: allows several statements in one Exec
		if _, err := s.pool.Exec(ctx, string(sql), pgx.QueryExecModeSimpleProtocol); err != nil {
			t.Fatalf("migration %s: %v", f, err)
		}
	}
	return s
}

func mustCreate(t *testing.T, s *Store, maxAttempts int) job.Job {
	t.Helper()
	j, err := s.CreateJob(context.Background(), CreateJobParams{
		Type: "test", Payload: json.RawMessage(`{"n": 1}`), MaxAttempts: maxAttempts, TimeoutSeconds: 30,
	})
	if err != nil {
		t.Fatal(err)
	}
	return j
}

func mustClaim(t *testing.T, s *Store, workerID string) job.Job {
	t.Helper()
	j, err := s.ClaimJob(context.Background(), workerID)
	if err != nil {
		t.Fatal(err)
	}
	return j
}

func mustGet(t *testing.T, s *Store, id int64) job.Job {
	t.Helper()
	j, err := s.GetJob(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	return j
}

// loseWorker makes a running job look like its worker crashed a minute ago.
func loseWorker(t *testing.T, s *Store, id int64) {
	t.Helper()
	_, err := s.pool.Exec(context.Background(),
		`UPDATE jobs SET heartbeat_at = now() - interval '1 minute' WHERE id = $1`, id)
	if err != nil {
		t.Fatal(err)
	}
}

func TestCreateClaimComplete(t *testing.T) {
	t.Parallel()
	s, ctx := newTestStore(t), context.Background()

	if _, err := s.ClaimJob(ctx, "A"); !errors.Is(err, ErrNoJobs) {
		t.Errorf("claim on empty queue: err = %v, want ErrNoJobs", err)
	}
	if _, err := s.GetJob(ctx, 1); !errors.Is(err, ErrNotFound) {
		t.Errorf("get missing job: err = %v, want ErrNotFound", err)
	}

	created := mustCreate(t, s, 3)
	if created.Status != job.StatusQueued || created.Attempts != 0 {
		t.Errorf("new job = %+v", created)
	}

	j := mustClaim(t, s, "A")
	if j.ID != created.ID || j.Status != job.StatusRunning || j.Attempts != 1 ||
		j.LockedBy == nil || *j.LockedBy != "A" || j.HeartbeatAt == nil {
		t.Errorf("claimed job = %+v", j)
	}

	if err := s.CompleteJob(ctx, j.ID, "A"); err != nil {
		t.Fatal(err)
	}
	if j = mustGet(t, s, j.ID); j.Status != job.StatusDone || j.LockedBy != nil || j.HeartbeatAt != nil {
		t.Errorf("completed job = %+v", j)
	}
}

func TestConcurrentClaimersNeverShareAJob(t *testing.T) {
	t.Parallel()
	s := newTestStore(t)

	const jobs, claimers = 200, 10
	for range jobs {
		mustCreate(t, s, 3)
	}

	var (
		mu      sync.Mutex
		claimed = map[int64]int{} // job id -> how many times it was claimed
		wg      sync.WaitGroup
	)
	for i := range claimers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				j, err := s.ClaimJob(context.Background(), fmt.Sprintf("w%d", i))
				if errors.Is(err, ErrNoJobs) {
					return
				}
				if err != nil {
					t.Error(err)
					return
				}
				mu.Lock()
				claimed[j.ID]++
				mu.Unlock()
			}
		}()
	}
	wg.Wait()

	if len(claimed) != jobs {
		t.Errorf("%d different jobs claimed, want %d", len(claimed), jobs)
	}
	for id, n := range claimed {
		if n != 1 {
			t.Errorf("job %d was claimed %d times", id, n)
		}
	}
}

func TestRetrySchedulesInTheFuture(t *testing.T) {
	t.Parallel()
	s, ctx := newTestStore(t), context.Background()

	mustCreate(t, s, 3)
	j := mustClaim(t, s, "A")
	if err := s.RetryJob(ctx, j.ID, "A", "try again", time.Hour); err != nil {
		t.Fatal(err)
	}

	j = mustGet(t, s, j.ID)
	// compare two database timestamps, so a clock difference with this machine doesn't matter
	if delay := j.RunAt.Sub(j.UpdatedAt); delay != time.Hour {
		t.Errorf("run_at is %v after the retry, want 1h", delay)
	}
	if j.Status != job.StatusQueued || j.LockedBy != nil || j.LastError == nil || *j.LastError != "try again" {
		t.Errorf("retried job = %+v", j)
	}
	if _, err := s.ClaimJob(ctx, "A"); !errors.Is(err, ErrNoJobs) {
		t.Errorf("job is claimable before run_at: err = %v", err)
	}
}

func TestReapStaleJobs(t *testing.T) {
	t.Parallel()
	s, ctx := newTestStore(t), context.Background()

	for _, maxAttempts := range []int{3, 1, 3} {
		mustCreate(t, s, maxAttempts)
	}
	retryable, lastChance, healthy := mustClaim(t, s, "A"), mustClaim(t, s, "A"), mustClaim(t, s, "B")
	for _, j := range []job.Job{retryable, lastChance, healthy} {
		loseWorker(t, s, j.ID)
	}
	if err := s.Heartbeat(ctx, healthy.ID, "B"); err != nil { // B was only slow: a heartbeat saves its job
		t.Fatal(err)
	}

	reaped, err := s.ReapStaleJobs(ctx, 30*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if len(reaped) != 2 {
		t.Errorf("reaped %d jobs, want 2", len(reaped))
	}
	want := map[int64]job.Status{
		retryable.ID:  job.StatusQueued,
		lastChance.ID: job.StatusDead,
		healthy.ID:    job.StatusRunning,
	}
	for id, status := range want {
		if got := mustGet(t, s, id).Status; got != status {
			t.Errorf("job %d is %s, want %s", id, got, status)
		}
	}
}

// After the reaper gave a job to worker B, the old worker A must not change it.
func TestOldWorkerCannotOverwrite(t *testing.T) {
	t.Parallel()
	s, ctx := newTestStore(t), context.Background()

	mustCreate(t, s, 3)
	id := mustClaim(t, s, "A").ID
	loseWorker(t, s, id)
	if _, err := s.ReapStaleJobs(ctx, 30*time.Second); err != nil {
		t.Fatal(err)
	}
	mustClaim(t, s, "B")

	for name, err := range map[string]error{
		"complete":  s.CompleteJob(ctx, id, "A"),
		"retry":     s.RetryJob(ctx, id, "A", "x", 0),
		"fail":      s.FailJob(ctx, id, "A", "x"),
		"heartbeat": s.Heartbeat(ctx, id, "A"),
	} {
		if !errors.Is(err, ErrLockLost) {
			t.Errorf("%s by old worker: err = %v, want ErrLockLost", name, err)
		}
	}
	if err := s.FailJob(ctx, id, "B", "boom"); err != nil {
		t.Errorf("current owner could not write: %v", err)
	}
	if j := mustGet(t, s, id); j.Status != job.StatusDead || *j.LastError != "boom" {
		t.Errorf("job = %+v", j)
	}
}
