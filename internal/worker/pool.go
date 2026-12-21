package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/ojaswit10/dos/internal/job"
	"github.com/ojaswit10/dos/internal/store"
)

// JobStore is what the WORKER needs from storage (the API has its own, smaller one).
type JobStore interface {
	ClaimJob(ctx context.Context, workerID string) (job.Job, error)
	CompleteJob(ctx context.Context, id int64) error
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

// process runs one claimed job and records done / failed in Postgres.
func (p *Pool) process(ctx context.Context, workerID string, j job.Job) {
	h, ok := p.handlers[j.Type]
	if !ok {
		p.fail(workerID, j, fmt.Sprintf("unknown job type %q", j.Type))
		return
	}

	log.Printf("[%s] running job %d (%s), attempt %d", workerID, j.ID, j.Type, j.Attempts)
	start := time.Now()

	err := h(ctx, j.Payload)

	if err != nil && ctx.Err() != nil {
		// we were told to stop mid-job; leave it "running" — the reaper (M8) will requeue it
		log.Printf("[%s] job %d interrupted by shutdown", workerID, j.ID)
		return
	}
	if err != nil {
		p.fail(workerID, j, err.Error())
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

func (p *Pool) fail(workerID string, j job.Job, msg string) {
	dbCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := p.store.FailJob(dbCtx, j.ID, msg); err != nil {
		log.Printf("[%s] could not mark job %d failed: %v", workerID, j.ID, err)
		return
	}
	log.Printf("[%s] job %d failed: %s", workerID, j.ID, msg)
}

// sleep waits for d, but wakes up early if ctx is cancelled (so shutdown is instant).
func sleep(ctx context.Context, d time.Duration) {
	select {
	case <-time.After(d):
	case <-ctx.Done():
	}
}
