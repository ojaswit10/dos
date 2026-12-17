package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"

	"github.com/ojaswit10/dos/internal/store"
)

func main() {
	ctx := context.Background()

	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		dsn = "postgres://dos:dos@localhost:5433/dos?sslmode=disable"
	}

	st, err := store.New(ctx, dsn)
	if err != nil {
		log.Fatal(err)
	}
	defer st.Close()

	j, err := st.CreateJob(ctx, store.CreateJobParams{
		Type:        "email",
		Payload:     json.RawMessage(`{"to":"a@b.com"}`),
		MaxAttempts: 3,
	})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("created job", j.ID, "status:", j.Status)

	got, err := st.GetJob(ctx, j.ID)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("fetched:", got.Type, string(got.Payload), got.Status)
}
