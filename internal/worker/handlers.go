package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"math/rand/v2"
	"time"
)

// SleepHandler pretends to do work for payload.ms milliseconds (default 1000).
// payload: {"ms": 2000}
func SleepHandler(ctx context.Context, payload json.RawMessage) error {
	var p struct {
		MS int `json:"ms"`
	}
	if err := json.Unmarshal(payload, &p); err != nil {
		// M7: broken JSON will be broken on every retry too -> permanent
		return Permanent(fmt.Errorf("bad payload: %w", err))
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
		return Permanent(fmt.Errorf("bad payload: %w", err))
	}
	if p.To == "" {
		// M7: no address now = no address on retry -> permanent
		return Permanent(errors.New("payload needs a \"to\" address"))
	}
	log.Printf("pretending to send email to %s", p.To)
	return wait(ctx, 300*time.Millisecond)
}

// FailHandler always fails with a TEMPORARY error, so you can watch
// it retry with backoff until max_attempts, then go dead.
func FailHandler(ctx context.Context, payload json.RawMessage) error {
	return errors.New("this job always fails")
}

// FlakyHandler (M7) fails about half the time, like a real service that
// sometimes times out. Retries should eventually get most of these to "done".
func FlakyHandler(ctx context.Context, payload json.RawMessage) error {
	if err := wait(ctx, 200*time.Millisecond); err != nil {
		return err
	}
	if rand.Float64() < 0.5 {
		return errors.New("flaky service: temporary error")
	}
	return nil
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
