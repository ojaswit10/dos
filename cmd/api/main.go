package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal" // M9
	"syscall"   // M9
	"time"

	"github.com/ojaswit10/dos/internal/api"
	"github.com/ojaswit10/dos/internal/store"
)

func main() {
	// config from env vars, with local-dev fallbacks
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		dsn = "postgres://dos:dos@localhost:5433/dos?sslmode=disable"
	}
	addr := os.Getenv("ADDR")
	if addr == "" {
		addr = ":8080"
	}

	//main func uses context.background() since its empty
	// here it's wrapped in a 5s timeout: connecting may take at most 5s
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	st, err := store.New(ctx, dsn)
	cancel()
	if err != nil {
		log.Fatalf("connect db: %v", err)
	}
	defer st.Close()

	// *store.Store fits api.JobStore — main is the only place that knows it's Postgres
	h := api.NewHandler(st)

	srv := &http.Server{
		Addr:              addr,
		Handler:           h.Routes(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	// M9: sigCtx is cancelled when you press Ctrl+C (or Docker sends SIGTERM)
	sigCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// M9: ListenAndServe blocks, so it runs in a goroutine while main waits for a signal.
	// Buffered (1) so the goroutine can always send its error and exit, even if main isn't reading.
	serverErr := make(chan error, 1)
	go func() {
		log.Printf("DOS API listening on %s", addr)
		// ErrServerClosed only means Shutdown was called, so it's not a real error
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			serverErr <- err
		}
	}()

	select {
	case err := <-serverErr: // e.g. port already in use
		log.Fatalf("server error: %v", err)
	case <-sigCtx.Done():
	}
	stop() // M9: back to normal signal handling, so a second Ctrl+C quits immediately

	// M9: stop accepting new connections, let requests already running finish (max 10s).
	// Fresh context: sigCtx is already cancelled, Shutdown would give up instantly with it.
	log.Printf("shutdown signal received, waiting up to 10s for running requests")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		log.Printf("graceful shutdown failed: %v, closing remaining connections", err)
		srv.Close() // cancels their request contexts, so their queries stop and st.Close can't hang
	} else {
		log.Printf("all requests finished, server stopped")
	}

	// M9: only now, when no request can need the database anymore
	log.Printf("closing database pool")
	st.Close()
	log.Printf("bye")
}
