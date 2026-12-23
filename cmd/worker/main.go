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
	pool.Register("sleep", worker.SleepHandler)
	pool.Register("email", worker.EmailHandler)
	pool.Register("fail", worker.FailHandler)
	pool.Register("flaky", worker.FlakyHandler) // M7

	log.Printf("DOS worker starting %d workers", workers)
	pool.Run(ctx) // blocks until Ctrl+C and all workers have stopped
	log.Printf("all workers stopped, bye")
}
