package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ojaswit10/dos/internal/job"
)

var ErrNotFound = errors.New("job not found")

// pointer to a shared pool , pool is pvt
type Store struct {
	pool *pgxpool.Pool
}

// ctx is the first param here , if req is cancelled
// pgx stops the query and db doesnt do any pointless work

// we dont have constructors in go
// NEW returns an object

// dsn = postgres://user:pass@host:port/db.

func New(ctx context.Context, dsn string) (*Store, error) {
	pool, err := pgxpool.New(ctx, dsn)

	//create pool error
	if err != nil {
		return nil, fmt.Errorf("create pool: %w", err)
	}
	//ping postgres error
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		//closing pool before prevents leaks
		return nil, fmt.Errorf("ping db: %w", err)
	}
	return &Store{pool: pool}, nil
}

// closes every pooled connection , when defer st.close()
// again its a pointer to the original reference
func (s *Store) Close() {
	s.pool.Close()
}

// M6: timeout_seconds added (order must match scanJob below)
const jobColumns = `id, type, payload, status, attempts, max_attempts, timeout_seconds,
	run_at, locked_by, heartbeat_at, last_error, created_at, updated_at`

// pvt func here
func scanJob(row pgx.Row) (job.Job, error) {
	var j job.Job
	err := row.Scan(
		&j.ID, &j.Type, &j.Payload, &j.Status, &j.Attempts, &j.MaxAttempts, &j.TimeoutSeconds,
		&j.RunAt, &j.LockedBy, &j.HeartbeatAt, &j.LastError, &j.CreatedAt, &j.UpdatedAt,
	)
	return j, err
}

type CreateJobParams struct {
	Type           string
	Payload        json.RawMessage
	MaxAttempts    int
	TimeoutSeconds int // M6
}

//$1 2 and 3 are sent seperately to prevent sql injection

func (s *Store) CreateJob(ctx context.Context, p CreateJobParams) (job.Job, error) {
	q := `INSERT INTO jobs (type, payload, max_attempts, timeout_seconds)
	      VALUES ($1, $2::jsonb, $3, $4)
	      RETURNING ` + jobColumns

	j, err := scanJob(s.pool.QueryRow(ctx, q, p.Type, string(p.Payload), p.MaxAttempts, p.TimeoutSeconds))
	if err != nil {
		return job.Job{}, fmt.Errorf("insert job: %w", err)
	}
	return j, nil
}

func (s *Store) GetJob(ctx context.Context, id int64) (job.Job, error) {
	q := `SELECT ` + jobColumns + ` FROM jobs WHERE id = $1`

	j, err := scanJob(s.pool.QueryRow(ctx, q, id))
	if errors.Is(err, pgx.ErrNoRows) {
		return job.Job{}, ErrNotFound
	}
	if err != nil {
		return job.Job{}, fmt.Errorf("get job %d: %w", id, err)
	}
	return j, nil
}
