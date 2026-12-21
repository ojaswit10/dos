package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"time"
)

// SleepHandler pretends to do work for payload.ms milliseconds (default 1000).
// payload: {"ms": 2000}
func SleepHandler(ctx context.Context, payload json.RawMessage) error {
	var p struct {
		MS int `json:"ms"`
	}
	if err := json.Unmarshal(payload, &p); err != nil {
		return fmt.Errorf("bad payload: %w", err)
	}
	if p.MS <= 0 {
		p.MS = 1000
	}
	return wait(ctx, time.Duration(p.MS)*time.Millisecond)
}

// EmailHandler fakes sending an email (no real email yet).
// payload: {"to": "a@b.com"}
func EmailHandler(ctx context.Context, payload json.RawMessage) error {
	var p struct {
		To string `json:"to"`
	}
	if err := json.Unmarshal(payload, &p); err != nil {
		return fmt.Errorf("bad payload: %w", err)
	}
	if p.To == "" {
		return errors.New("payload needs a \"to\" address")
	}
	log.Printf("pretending to send email to %s", p.To)
	return wait(ctx, 300*time.Millisecond)
}

// FailHandler always fails — used to test the failure path (and retries in M7).
func FailHandler(ctx context.Context, payload json.RawMessage) error {
	return errors.New("this job always fails")
}

// wait is a sleep that stops early if ctx is cancelled, returning ctx.Err().
func wait(ctx context.Context, d time.Duration) error {
	select {
	case <-time.After(d):
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
