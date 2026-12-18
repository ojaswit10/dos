//only 1 person can access at a time
//all sql queries live here
//insert , fetch and claim/finish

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
	//      ↑     ↑
	//  field name  local variable (the pool we just created)
}

// closes every pooled connection , when defer st.close()
// again its a pointer to the original reference
func (s *Store) Close() {
	s.pool.Close()
}

const jobColumns = `id, type, payload, status, attempts, max_attempts,
	run_at, locked_by, heartbeat_at, last_error, created_at, updated_at`

// pvt func here
func scanJob(row pgx.Row) (job.Job, error) {
	var j job.Job

	//actually why we dont use j here
	//since the references are passed here , scan goes to that address
	//and puts the value here , by the time its done
	//j is already filled with job.Job type
	err := row.Scan(
		&j.ID, &j.Type, &j.Payload, &j.Status, &j.Attempts, &j.MaxAttempts,
		&j.RunAt, &j.LockedBy, &j.HeartbeatAt, &j.LastError, &j.CreatedAt, &j.UpdatedAt,
	)
	return j, err
}

type CreateJobParams struct {
	Type        string
	Payload     json.RawMessage
	MaxAttempts int
}

//$1 2 and 3 are sent seperately to prevent sql injection

func (s *Store) CreateJob(ctx context.Context, p CreateJobParams) (job.Job, error) {
	q := `INSERT INTO jobs (type, payload, max_attempts)
	      VALUES ($1, $2::jsonb, $3)
	      RETURNING ` + jobColumns

	//used to return the job just created

	//queryrow takes a ctx , query and job (p)
	j, err := scanJob(s.pool.QueryRow(ctx, q, p.Type, string(p.Payload), p.MaxAttempts))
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

//everytime (s *store) this is a method reciever , every func
//attaches to the actual store not copies
