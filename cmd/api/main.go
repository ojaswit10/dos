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

	//main func uses context.background() since its empty
	st, err := store.New(ctx, dsn)
	if err != nil {
		log.Fatal(err)
	}
	defer st.Close()

	//createjob takes ctx and createjobparams type
	//createjob returns j and err
	j, err := st.CreateJob(ctx, store.CreateJobParams{
		Type:        "email",
		Payload:     json.RawMessage(`{"to":"a@b.com"}`),
		MaxAttempts: 3,
	})
	if err != nil {
		log.Fatal(err)
	}
	//here we know if the job was created
	fmt.Println("created job", j.ID, "status:", j.Status)

	//this proves the job was created
	got, err := st.GetJob(ctx, j.ID)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("fetched:", got.Type, string(got.Payload), got.Status)
}
