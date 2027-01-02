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
	// M8: these three also take workerID, so only the job's current owner can write a result
	CompleteJob(ctx context.Context, id int64, workerID string) error
	RetryJob(ctx context.Context, id int64, workerID string, errMsg string, delay time.Duration) error // M7
	FailJob(ctx context.Context, id int64, workerID string, errMsg string) error
	Heartbeat(ctx context.Context, id int64, workerID string) error                 // M8
	ReapStaleJobs(ctx context.Context, staleAfter time.Duration) ([]job.Job, error) // M8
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

	// M8: defaults are set in NewPool; change them before calling Run.
	// StaleAfter must be longer than HeartbeatInterval, or healthy jobs get reaped.
	HeartbeatInterval time.Duration // how often a running job says "still alive"
	ReaperInterval    time.Duration // how often we look for lost jobs
	StaleAfter        time.Duration // no heartbeat for this long = worker is gone
}

func NewPool(s JobStore, workers int, name string) *Pool {
	return &Pool{
		store:        s,
		handlers:     make(map[string]HandlerFunc),
		workers:      workers,
		pollInterval: time.Second,
		// M8: random suffix, new on every start. Without it two processes would both
		// have a "worker-1", and the locked_by check couldn't tell them apart.
		name: fmt.Sprintf("%s-%08x", name, rand.Uint32()),

		HeartbeatInterval: 5 * time.Second,  // M8
		ReaperInterval:    15 * time.Second, // M8
		StaleAfter:        30 * time.Second, // M8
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

	// M8: one reaper per process
	wg.Add(1)
	go func() {
		defer wg.Done()
		p.reapLoop(ctx)
	}()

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
	stopHeartbeat := p.startHeartbeat(workerID, j.ID, cancel) // M8
	err := h(jobCtx, j.Payload)
	stopHeartbeat() // M8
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
	if err := p.store.CompleteJob(dbCtx, j.ID, workerID); err != nil {
		log.Printf("[%s] could not mark job %d done: %v", workerID, j.ID, err)
		return
	}
	log.Printf("[%s] job %d done in %v", workerID, j.ID, time.Since(start).Round(time.Millisecond))
}

// startHeartbeat (M8) updates the job's heartbeat in the background while its handler runs.
// Call the returned stop function when the handler returns; it waits for the goroutine to end.
// If the job was taken away from us, cancelJob stops the handler: its result can't be saved anyway.
func (p *Pool) startHeartbeat(workerID string, jobID int64, cancelJob context.CancelFunc) (stop func()) {
	// Not based on the shutdown ctx: a handler that is still finishing during
	// shutdown must keep its heartbeat, or the reaper would take the job.
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})

	go func() {
		defer close(done)
		ticker := time.NewTicker(p.HeartbeatInterval)
		defer ticker.Stop()

		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}

			// one slow query must not block the heartbeats after it
			dbCtx, cancelDB := context.WithTimeout(ctx, p.HeartbeatInterval)
			err := p.store.Heartbeat(dbCtx, jobID, workerID)
			cancelDB()

			if ctx.Err() != nil {
				return // handler just finished, any error is only from our cancel
			}
			if errors.Is(err, store.ErrLockLost) {
				log.Printf("[%s] lost job %d, cancelling its handler", workerID, jobID)
				cancelJob()
				return
			}
			if err != nil {
				log.Printf("[%s] heartbeat error: %v", workerID, err) // temporary: next tick tries again
			}
		}
	}()

	return func() {
		cancel()
		<-done
	}
}

// reapLoop (M8) looks for lost jobs right away (e.g. left over from a crash just
// before this start), then every ReaperInterval, until ctx is cancelled.
func (p *Pool) reapLoop(ctx context.Context) {
	for ctx.Err() == nil {
		p.reap(ctx)
		sleep(ctx, p.ReaperInterval)
	}
}

// reap (M8) does one pass and logs what happened to each lost job.
func (p *Pool) reap(ctx context.Context) {
	dbCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	jobs, err := p.store.ReapStaleJobs(dbCtx, p.StaleAfter)
	if err != nil {
		if ctx.Err() == nil { // errors caused by shutdown are not interesting
			log.Printf("[reaper] error: %v", err)
		}
		return
	}
	for _, j := range jobs {
		log.Printf("[reaper] job %d lost its worker on attempt %d/%d -> %s", j.ID, j.Attempts, j.MaxAttempts, j.Status)
	}
}

// handleFailure (M7) decides: retry later, or give up (dead).
func (p *Pool) handleFailure(workerID string, j job.Job, jobErr error) {
	dbCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	msg := jobErr.Error()

	// give up if the error is permanent, or this was the last allowed attempt
	if IsPermanent(jobErr) || j.Attempts >= j.MaxAttempts {
		if err := p.store.FailJob(dbCtx, j.ID, workerID, msg); err != nil {
			log.Printf("[%s] could not mark job %d dead: %v", workerID, j.ID, err)
			return
		}
		log.Printf("[%s] job %d DEAD after %d attempt(s): %s", workerID, j.ID, j.Attempts, msg)
		return
	}

	delay := backoff(j.Attempts)
	if err := p.store.RetryJob(dbCtx, j.ID, workerID, msg, delay); err != nil {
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
