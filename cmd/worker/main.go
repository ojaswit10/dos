package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/ojaswit10/dos/internal/store"
	"github.com/ojaswit10/dos/internal/worker"
)

func main() {
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		dsn = "postgres://dos:dos@localhost:5433/dos?sslmode=disable"
	}

	workers := 4
	if v := os.Getenv("WORKERS"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 {
			log.Fatalf("WORKERS must be a positive number, got %q", v)
		}
		workers = n
	}

	name := os.Getenv("WORKER_NAME")
	if name == "" {
		name = "worker"
	}

	// M8: heartbeat + reaper timing
	heartbeat := envDuration("HEARTBEAT_INTERVAL", 5*time.Second)
	reaper := envDuration("REAPER_INTERVAL", 15*time.Second)
	stale := envDuration("STALE_AFTER", 30*time.Second)
	if stale <= heartbeat {
		log.Fatalf("STALE_AFTER (%s) must be longer than HEARTBEAT_INTERVAL (%s), or healthy jobs get requeued", stale, heartbeat)
	}

	// ctx is cancelled when you press Ctrl+C (or Docker sends SIGTERM)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	connectCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	st, err := store.New(connectCtx, dsn)
	cancel()
	if err != nil {
		log.Fatalf("connect db: %v", err)
	}
	defer st.Close()

	// *store.Store has ClaimJob/CompleteJob/RetryJob/FailJob, so it fits worker.JobStore
	pool := worker.NewPool(st, workers, name)
	pool.HeartbeatInterval = heartbeat // M8
	pool.ReaperInterval = reaper       // M8
	pool.StaleAfter = stale            // M8
	pool.Register("sleep", worker.SleepHandler)
	pool.Register("email", worker.EmailHandler)
	pool.Register("fail", worker.FailHandler)
	pool.Register("flaky", worker.FlakyHandler) // M7

	log.Printf("DOS worker starting %d workers", workers)
	pool.Run(ctx) // blocks until Ctrl+C and all workers have stopped
	log.Printf("all workers stopped, bye")
}

// envDuration (M8) reads a duration like "5s" or "1m" from an env var, or returns def if it's not set.
func envDuration(key string, def time.Duration) time.Duration {
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	d, err := time.ParseDuration(v)
	if err != nil || d < time.Millisecond {
		log.Fatalf("%s must be a duration like 5s or 1m, got %q", key, v)
	}
	return d
}
