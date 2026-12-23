package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/ojaswit10/dos/internal/job"
	"github.com/ojaswit10/dos/internal/store"
)

// JobStore is what the WORKER needs from storage (the API has its own, smaller one).
type JobStore interface {
	ClaimJob(ctx context.Context, workerID string) (job.Job, error)
	CompleteJob(ctx context.Context, id int64) error
	RetryJob(ctx context.Context, id int64, errMsg string, delay time.Duration) error // M7
	FailJob(ctx context.Context, id int64, errMsg string) error
}

// HandlerFunc is the code that actually does a job of one type.
type HandlerFunc func(ctx context.Context, payload json.RawMessage) error

// Pool runs N worker goroutines that keep claiming and running jobs.
type Pool struct {
	store        JobStore
	handlers     map[string]HandlerFunc
	workers      int
	pollInterval time.Duration
	name         string
}

func NewPool(s JobStore, workers int, name string) *Pool {
	return &Pool{
		store:        s,
		handlers:     make(map[string]HandlerFunc),
		workers:      workers,
		pollInterval: time.Second,
		name:         name,
	}
}

// Register connects a job type (e.g. "email") to the function that runs it.
func (p *Pool) Register(jobType string, h HandlerFunc) {
	p.handlers[jobType] = h
}

// Run starts all workers and BLOCKS until ctx is cancelled and every worker has stopped.
func (p *Pool) Run(ctx context.Context) {
	var wg sync.WaitGroup

	for i := 1; i <= p.workers; i++ {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			p.loop(ctx, fmt.Sprintf("%s-%d", p.name, n))
		}(i)
	}

	wg.Wait()
}

// loop is ONE worker: claim -> run -> record result, forever, until ctx is cancelled.
func (p *Pool) loop(ctx context.Context, workerID string) {
	log.Printf("[%s] started", workerID)

	for {
		if ctx.Err() != nil {
			log.Printf("[%s] stopping", workerID)
			return
		}

		j, err := p.store.ClaimJob(ctx, workerID)
		if errors.Is(err, store.ErrNoJobs) {
			sleep(ctx, p.pollInterval) // queue empty: wait, then ask again
			continue
		}
		if err != nil {
			if ctx.Err() != nil {
				continue // shutting down; top of loop will exit
			}
			log.Printf("[%s] claim error: %v", workerID, err)
			sleep(ctx, p.pollInterval)
			continue
		}

		p.process(ctx, workerID, j)
	}
}

// process runs one claimed job and records done / retry / dead in Postgres.
func (p *Pool) process(ctx context.Context, workerID string, j job.Job) {
	h, ok := p.handlers[j.Type]
	if !ok {
		// retrying won't make an unknown type appear -> permanent
		p.handleFailure(workerID, j, Permanent(fmt.Errorf("unknown job type %q", j.Type)))
		return
	}

	log.Printf("[%s] running job %d (%s), attempt %d/%d", workerID, j.ID, j.Type, j.Attempts, j.MaxAttempts)
	start := time.Now()

	// M6: this attempt gets its own deadline, on top of the shutdown signal
	timeout := time.Duration(j.TimeoutSeconds) * time.Second
	jobCtx, cancel := context.WithTimeout(ctx, timeout)
	err := h(jobCtx, j.Payload)
	timedOut := errors.Is(jobCtx.Err(), context.DeadlineExceeded)
	cancel()

	if err != nil && ctx.Err() != nil {
		// we were told to stop mid-job; leave it "running" — the reaper (M8) will requeue it
		log.Printf("[%s] job %d interrupted by shutdown", workerID, j.ID)
		return
	}
	if err != nil && timedOut {
		err = fmt.Errorf("timed out after %s", timeout) // temporary -> will be retried
	}
	if err != nil {
		p.handleFailure(workerID, j, err)
		return
	}

	// fresh context: record the result even if the worker is shutting down
	dbCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := p.store.CompleteJob(dbCtx, j.ID); err != nil {
		log.Printf("[%s] could not mark job %d done: %v", workerID, j.ID, err)
		return
	}
	log.Printf("[%s] job %d done in %v", workerID, j.ID, time.Since(start).Round(time.Millisecond))
}

// handleFailure (M7) decides: retry later, or give up (dead).
func (p *Pool) handleFailure(workerID string, j job.Job, jobErr error) {
	dbCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	msg := jobErr.Error()

	// give up if the error is permanent, or this was the last allowed attempt
	if IsPermanent(jobErr) || j.Attempts >= j.MaxAttempts {
		if err := p.store.FailJob(dbCtx, j.ID, msg); err != nil {
			log.Printf("[%s] could not mark job %d dead: %v", workerID, j.ID, err)
			return
		}
		log.Printf("[%s] job %d DEAD after %d attempt(s): %s", workerID, j.ID, j.Attempts, msg)
		return
	}

	delay := backoff(j.Attempts)
	if err := p.store.RetryJob(dbCtx, j.ID, msg, delay); err != nil {
		log.Printf("[%s] could not schedule retry for job %d: %v", workerID, j.ID, err)
		return
	}
	log.Printf("[%s] job %d failed (%s), retry %d/%d in %v",
		workerID, j.ID, msg, j.Attempts+1, j.MaxAttempts, delay.Round(time.Millisecond))
}

// backoff (M7) = exponential delay with jitter.
// After attempt 1 wait 0.5–1s, after 2: 1–2s, after 3: 2–4s, after 4: 4–8s ...
// (doubles each time), capped at 5 minutes.
// Jitter: half the delay is fixed, half is random, so 1000 jobs that failed
// together don't all retry at the same instant (the "thundering herd").
func backoff(attempt int) time.Duration {
	const (
		base     = time.Second
		maxDelay = 5 * time.Minute
	)
	if attempt < 1 {
		attempt = 1
	}
	d := maxDelay
	if attempt <= 20 { // avoid overflowing the shift for huge attempt numbers
		d = base << (attempt - 1)
		if d > maxDelay {
			d = maxDelay
		}
	}
	half := d / 2
	return half + time.Duration(rand.Int64N(int64(half)+1))
}

// sleep waits for d, but wakes up early if ctx is cancelled (so shutdown is instant).
func sleep(ctx context.Context, d time.Duration) {
	select {
	case <-time.After(d):
	case <-ctx.Done():
	}
}
