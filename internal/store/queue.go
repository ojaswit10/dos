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
func (s *Store) CompleteJob(ctx context.Context, id int64) error {
	q := `UPDATE jobs
	      SET status = 'done',
	          locked_by = NULL,
	          heartbeat_at = NULL,
	          last_error = NULL,
	          updated_at = now()
	      WHERE id = $1 AND status = 'running'`

	tag, err := s.pool.Exec(ctx, q, id)
	if err != nil {
		return fmt.Errorf("complete job %d: %w", id, err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("complete job %d: job is not running", id)
	}
	return nil
}

// RetryJob (M7) puts a failed job back in the queue, to run again after `delay`.
// run_at uses the DATABASE clock (now()), so workers on machines with slightly
// different clocks can't schedule retries in the past or far future.
func (s *Store) RetryJob(ctx context.Context, id int64, errMsg string, delay time.Duration) error {
	q := `UPDATE jobs
	      SET status = 'queued',
	          run_at = now() + ($3 * interval '1 millisecond'),
	          locked_by = NULL,
	          heartbeat_at = NULL,
	          last_error = $2,
	          updated_at = now()
	      WHERE id = $1 AND status = 'running'`

	tag, err := s.pool.Exec(ctx, q, id, errMsg, delay.Milliseconds())
	if err != nil {
		return fmt.Errorf("retry job %d: %w", id, err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("retry job %d: job is not running", id)
	}
	return nil
}

// FailJob marks a running job as dead (no more retries) and saves why it failed.
// M7: the worker only calls this for permanent errors or when attempts run out.
func (s *Store) FailJob(ctx context.Context, id int64, errMsg string) error {
	q := `UPDATE jobs
	      SET status = 'dead',
	          locked_by = NULL,
	          heartbeat_at = NULL,
	          last_error = $2,
	          updated_at = now()
	      WHERE id = $1 AND status = 'running'`

	tag, err := s.pool.Exec(ctx, q, id, errMsg)
	if err != nil {
		return fmt.Errorf("fail job %d: %w", id, err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("fail job %d: job is not running", id)
	}
	return nil
}
