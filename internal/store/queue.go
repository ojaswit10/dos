package store

// queue.go holds the queries the WORKER uses.
// Same package as store.go, so it can use s.pool, jobColumns and scanJob directly.

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/ojaswit10/dos/internal/job"
)

// ErrNoJobs means the queue has nothing ready to run right now (not a real failure).
var ErrNoJobs = errors.New("no jobs available")

// ErrLockLost (M8) means this worker no longer owns the job: the reaper took it
// away (heartbeat too old), so this worker must not write a result for it.
var ErrLockLost = errors.New("job is not running or is locked by another worker")

// ClaimJob atomically picks ONE queued job that is due, marks it running,
// and returns it. FOR UPDATE SKIP LOCKED means two workers never get the same job.
func (s *Store) ClaimJob(ctx context.Context, workerID string) (job.Job, error) {
	q := `UPDATE jobs
	      SET status = 'running',
	          attempts = attempts + 1,
	          locked_by = $1,
	          heartbeat_at = now(),
	          updated_at = now()
	      WHERE id = (
	          SELECT id FROM jobs
	          WHERE status = 'queued' AND run_at <= now()
	          ORDER BY run_at, id
	          LIMIT 1
	          FOR UPDATE SKIP LOCKED
	      )
	      RETURNING ` + jobColumns

	j, err := scanJob(s.pool.QueryRow(ctx, q, workerID))
	if errors.Is(err, pgx.ErrNoRows) {
		return job.Job{}, ErrNoJobs
	}
	if err != nil {
		return job.Job{}, fmt.Errorf("claim job: %w", err)
	}
	return j, nil
}

// CompleteJob marks a running job as done and clears its lock.
func (s *Store) CompleteJob(ctx context.Context, id int64, workerID string) error { // M8: workerID
	q := `UPDATE jobs
	      SET status = 'done',
	          locked_by = NULL,
	          heartbeat_at = NULL,
	          last_error = NULL,
	          updated_at = now()
	      WHERE id = $1 AND status = 'running' AND locked_by = $2`

	tag, err := s.pool.Exec(ctx, q, id, workerID) // M8
	if err != nil {
		return fmt.Errorf("complete job %d: %w", id, err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("complete job %d: %w", id, ErrLockLost) // M8
	}
	return nil
}

// RetryJob (M7) puts a failed job back in the queue, to run again after `delay`.
// run_at uses the DATABASE clock (now()), so workers on machines with slightly
// different clocks can't schedule retries in the past or far future.
func (s *Store) RetryJob(ctx context.Context, id int64, workerID string, errMsg string, delay time.Duration) error { // M8: workerID
	q := `UPDATE jobs
	      SET status = 'queued',
	          run_at = now() + ($3 * interval '1 millisecond'),
	          locked_by = NULL,
	          heartbeat_at = NULL,
	          last_error = $2,
	          updated_at = now()
	      WHERE id = $1 AND status = 'running' AND locked_by = $4`

	tag, err := s.pool.Exec(ctx, q, id, errMsg, delay.Milliseconds(), workerID) // M8
	if err != nil {
		return fmt.Errorf("retry job %d: %w", id, err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("retry job %d: %w", id, ErrLockLost) // M8
	}
	return nil
}

// FailJob marks a running job as dead (no more retries) and saves why it failed.
// M7: the worker only calls this for permanent errors or when attempts run out.
func (s *Store) FailJob(ctx context.Context, id int64, workerID string, errMsg string) error { // M8: workerID
	q := `UPDATE jobs
	      SET status = 'dead',
	          locked_by = NULL,
	          heartbeat_at = NULL,
	          last_error = $2,
	          updated_at = now()
	      WHERE id = $1 AND status = 'running' AND locked_by = $3`

	tag, err := s.pool.Exec(ctx, q, id, errMsg, workerID) // M8
	if err != nil {
		return fmt.Errorf("fail job %d: %w", id, err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("fail job %d: %w", id, ErrLockLost) // M8
	}
	return nil
}

// Heartbeat (M8) says "I'm still alive and working on this job".
// Returns ErrLockLost if the job no longer belongs to this worker.
func (s *Store) Heartbeat(ctx context.Context, id int64, workerID string) error {
	q := `UPDATE jobs
	      SET heartbeat_at = now()
	      WHERE id = $1 AND status = 'running' AND locked_by = $2`

	tag, err := s.pool.Exec(ctx, q, id, workerID)
	if err != nil {
		return fmt.Errorf("heartbeat job %d: %w", id, err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("heartbeat job %d: %w", id, ErrLockLost)
	}
	return nil
}

// ReapStaleJobs (M8) finds running jobs whose last heartbeat is older than
// staleAfter (their worker is gone) and returns the jobs it changed:
//   - attempts left    -> queued again, due immediately
//   - no attempts left -> dead (the lost attempt counts, so a job that crashes
//     its worker every time can't loop forever)
//
// Safe to run from many processes at once: SKIP LOCKED means a row another
// reaper is already handling is skipped. Like RetryJob, it uses the database clock.
func (s *Store) ReapStaleJobs(ctx context.Context, staleAfter time.Duration) ([]job.Job, error) {
	q := `UPDATE jobs
	      SET status = CASE WHEN attempts < max_attempts THEN 'queued' ELSE 'dead' END,
	          run_at = CASE WHEN attempts < max_attempts THEN now() ELSE run_at END,
	          locked_by = NULL,
	          heartbeat_at = NULL,
	          last_error = 'worker lost (heartbeat timeout)',
	          updated_at = now()
	      WHERE id IN (
	          SELECT id FROM jobs
	          WHERE status = 'running'
	            AND heartbeat_at < now() - ($1 * interval '1 millisecond')
	          FOR UPDATE SKIP LOCKED
	      )
	      RETURNING ` + jobColumns

	rows, err := s.pool.Query(ctx, q, staleAfter.Milliseconds())
	if err != nil {
		return nil, fmt.Errorf("reap stale jobs: %w", err)
	}
	// CollectRows runs scanJob on every row and closes rows for us
	jobs, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (job.Job, error) {
		return scanJob(row)
	})
	if err != nil {
		return nil, fmt.Errorf("reap stale jobs: %w", err)
	}
	return jobs, nil
}
