package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os"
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

	log.Printf("DOS API listening on %s", addr)
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatalf("server error: %v", err)
	}
}
