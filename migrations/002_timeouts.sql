-- M6: every job gets its own time limit (seconds). Existing jobs get 30.
ALTER TABLE jobs
    ADD COLUMN IF NOT EXISTS timeout_seconds INT NOT NULL DEFAULT 30
    CHECK (timeout_seconds > 0);