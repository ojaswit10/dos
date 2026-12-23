package job

import (
	"encoding/json"
	"time"
)

type Status string

const (
	StatusQueued  Status = "queued"
	StatusRunning Status = "running"
	StatusDone    Status = "done"
	StatusDead    Status = "dead"
)

type Job struct {
	ID          int64           `json:"id"`
	Type        string          `json:"type"`
	Payload     json.RawMessage `json:"payload"`
	Status      Status          `json:"status"`
	Attempts    int             `json:"attempts"`
	MaxAttempts int             `json:"max_attempts"`
	// M6: how long one attempt may run before it's cancelled
	TimeoutSeconds int        `json:"timeout_seconds"`
	RunAt          time.Time  `json:"run_at"`
	LockedBy       *string    `json:"locked_by,omitempty"`
	HeartbeatAt    *time.Time `json:"heartbeat_at,omitempty"`
	LastError      *string    `json:"last_error,omitempty"`
	CreatedAt      time.Time  `json:"created_at"`
	UpdatedAt      time.Time  `json:"updated_at"`
}
