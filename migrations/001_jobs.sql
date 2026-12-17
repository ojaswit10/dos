CREATE TABLE IF NOT EXISTS jobs (
    id            BIGSERIAL PRIMARY KEY, --auto incrementing 64bit but later to uuid
    type          TEXT        NOT NULL,
    payload       JSONB       NOT NULL DEFAULT '{}', -- stores json in binary
    status        TEXT        NOT NULL DEFAULT 'queued'
                  CHECK (status IN ('queued', 'running', 'done', 'dead')), -- great for typo check
    attempts      INT         NOT NULL DEFAULT 0,
    max_attempts  INT         NOT NULL DEFAULT 3,
    run_at        TIMESTAMPTZ NOT NULL DEFAULT now(), -- everywhere timestampz , timezone + time
    locked_by     TEXT,
    heartbeat_at  TIMESTAMPTZ,
    last_error    TEXT,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);


-- only queued jobs are indexed , thats what the workers ask
-- we do not need to index done jobs , which would mostly occupy the table

CREATE INDEX IF NOT EXISTS idx_jobs_claimable
    ON jobs (run_at) WHERE status = 'queued';

CREATE INDEX IF NOT EXISTS idx_jobs_running_heartbeat
    ON jobs (heartbeat_at) WHERE status = 'running';