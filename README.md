# DOS: Distributed Orchestration System

A distributed background job queue written in Go, backed by PostgreSQL.

Clients submit jobs over HTTP. Independent worker processes claim them concurrently, run them with time limits, retry failures with exponential backoff and jitter, and move jobs that can never succeed to a dead state, without two workers ever running the same job.

> **Status:** v1 complete: API, worker pool, timeouts, retries, crash recovery (heartbeat + reaper), graceful shutdown, Docker setup and automated tests. Load testing and benchmarks are still to come. See the [roadmap](#roadmap).

---

## Why

Slow work such as sending emails, parsing documents or calling an LLM shouldn't run inside an HTTP request. If it does, the client waits, a crash loses the work, and a traffic spike overloads the server.

DOS separates **accepting** work from **doing** it:

1. The API stores each job durably in Postgres and returns immediately.
2. A pool of workers processes jobs in the background, at a pace the system can handle.
3. Failures are retried automatically; jobs that can't succeed are kept with their error for inspection.

---

## Architecture

```mermaid
flowchart LR
    C[Client] -->|POST /jobs| API[API server<br/>Go net/http]
    API -->|INSERT| DB[(PostgreSQL<br/>jobs table)]
    W1[Worker pool<br/>N goroutines] -->|claim: FOR UPDATE SKIP LOCKED| DB
    W1 -->|done / retry / dead| DB
    C -->|GET /jobs/id| API
```

- **The API and the workers never talk to each other directly.** Postgres is the only point of coordination, so each side can be scaled, restarted or deployed independently.
- **The API and the worker are two separate programs** (`cmd/api`, `cmd/worker`) built from the same codebase.
- **The `jobs` table is the queue.** Every feature (claiming, retries, scheduling) is a query on it.

### Job lifecycle

```mermaid
stateDiagram-v2
    [*] --> queued: POST /jobs
    queued --> running: worker claims it (run_at <= now)
    running --> done: handler succeeds
    running --> queued: temporary failure, attempts left (run_at = now + backoff)
    running --> dead: permanent failure, or attempts exhausted
    running --> queued: worker lost (no heartbeat), attempts left
    done --> [*]
    dead --> [*]
```

---

## Features

**Working now**

- **HTTP API** to submit jobs and check their status, with input validation, a 1 MB body limit, unknown-field rejection and server timeouts.
- **Postgres-backed durable queue**: jobs survive restarts.
- **Concurrent worker pool**: N goroutines per worker process; run several processes for more capacity.
- **Safe concurrent claiming** with `SELECT ... FOR UPDATE SKIP LOCKED`: no job is ever claimed by two workers, and workers never block each other.
- **Pluggable job handlers**: map a job `type` to a Go function in one line.
- **Per-job timeouts** (`timeout_seconds`): a hung job can't hold a worker forever.
- **Automatic retries** with exponential backoff and equal jitter, up to `max_attempts`.
- **Permanent vs temporary errors**: unrecoverable failures (bad payload, unknown type) go straight to `dead` with no wasted retries.
- **Crash recovery**: running jobs send heartbeats; a reaper requeues jobs whose worker disappeared.
- **Graceful worker shutdown**: Ctrl+C / SIGTERM stops claiming new jobs and exits cleanly.
- **Graceful API shutdown**: on Ctrl+C / SIGTERM the API refuses new connections, gives running requests up to 10 s to finish, then closes the database pool.
- **Partial indexes** so the claim query stays fast however many finished jobs the table holds.

**Next:** see the [roadmap](#roadmap).

---

## How it works

### Claiming a job

Every worker runs this single atomic statement to grab the next due job:

```sql
UPDATE jobs
SET status = 'running', attempts = attempts + 1, locked_by = $1,
    heartbeat_at = now(), updated_at = now()
WHERE id = (
    SELECT id FROM jobs
    WHERE status = 'queued' AND run_at <= now()
    ORDER BY run_at, id
    LIMIT 1
    FOR UPDATE SKIP LOCKED
)
RETURNING ...;
```

- `FOR UPDATE` locks the chosen row; `SKIP LOCKED` makes other workers **skip** rows that are already locked instead of waiting for them. Four workers running this at the same instant get four different jobs.
- Because select, lock and update are one statement, there is no gap between "found a job" and "marked it running" for another worker to slip into.
- `run_at <= now()` is what makes delayed retries work: a job scheduled for later is invisible until its time comes.

### Retries: exponential backoff with jitter

When an attempt fails with a temporary error and attempts remain, the job goes back to `queued` with a later `run_at`:

| After attempt | Wait |
|---|---|
| 1 | 0.5 – 1 s |
| 2 | 1 – 2 s |
| 3 | 2 – 4 s |
| 4 | 4 – 8 s |
| … | doubles, capped at 5 min |

- **Exponential backoff** gives a struggling dependency more time to recover with each failure.
- **Jitter** (half the delay fixed, half random) stops many jobs that failed together from retrying at the same instant and overwhelming the system again (the *thundering herd* problem).

### Timeouts

Each attempt runs under `context.WithTimeout`, derived from the worker's shutdown context. The handler is cancelled if it exceeds its `timeout_seconds` **or** if the worker is shutting down, and the two cases are told apart: a timeout counts as a retryable failure, a shutdown does not.

### Crash recovery: heartbeat + reaper

- While a handler runs, its worker updates the job's `heartbeat_at` every `HEARTBEAT_INTERVAL`.
- Every worker process also runs a reaper. Each `REAPER_INTERVAL` it looks for `running` jobs with no heartbeat for `STALE_AFTER` and puts them back to `queued`, or `dead` if no attempts are left.
- Completing, failing or retrying a job requires `locked_by` to match, so a worker that lost its job can't overwrite the new owner's result. Worker IDs include a random per-process suffix to keep them unique.

---

## Design decisions

| Decision | Why | Trade-off |
|---|---|---|
| **Postgres as the queue** (not Kafka/Redis) | One system to run; durable; transactional claiming via `SKIP LOCKED` | Lower throughput ceiling than an in-memory queue |
| **At-least-once delivery** | A job is never lost, even if a worker crashes mid-run | A job may occasionally run twice, so handlers should be idempotent |
| **Retry delay uses the database clock** (`now() + interval`) | Workers on different machines with drifting clocks still agree on when a job is due | Slight coupling to Postgres time functions |
| **Equal jitter** (not full jitter) | Spreads retries out while guaranteeing a minimum wait | Slightly higher peak load than full jitter |
| **Consumer-defined interfaces** (`api.JobStore`, `worker.JobStore`) | Each package depends only on the methods it uses; storage is swappable and easy to fake in tests | A little more code than using the concrete store everywhere |
| **Sentinel errors** (`store.ErrNotFound`, `store.ErrNoJobs`) | The API and workers never import the database driver | — |
| **Polling every 1 s when idle** | Simple and robust | Up to 1 s pickup latency for a single new job (to be improved with `LISTEN/NOTIFY`) |

---

## Project structure

```
dos/
├── cmd/
│   ├── api/main.go          # HTTP server: config, DB connection, routes, timeouts
│   ├── worker/main.go       # Worker process: config, shutdown signal, handler registration
│   └── storetest/main.go    # Small script to exercise the store directly
├── internal/
│   ├── job/job.go           # Job struct and status constants shared by all packages
│   ├── store/
│   │   ├── store.go         # Connection pool, CreateJob, GetJob
│   │   └── queue.go         # ClaimJob, CompleteJob, RetryJob, FailJob
│   ├── api/handlers.go      # HTTP handlers, validation, JSON responses
│   └── worker/
│       ├── pool.go          # Worker pool, claim loop, timeouts, retry decisions, backoff
│       ├── handlers.go      # Job handlers (sleep, email, fail, flaky)
│       └── errors.go        # Permanent vs temporary errors
├── migrations/
│   ├── 001_jobs.sql         # jobs table and partial indexes
│   └── 002_timeouts.sql     # per-job timeout column
├── testdata/                # Sample requests and PowerShell test scripts
├── .github/workflows/ci.yml # Format check, vet, unit and integration tests
├── Dockerfile               # Builds the api and worker images
└── docker-compose.yml       # PostgreSQL 17, API and worker
```

---

## Getting started

### Run everything with Docker

Only Docker is needed:

```bash
docker compose up -d --build
docker compose ps                         # db should be "healthy", api and worker "running"
docker compose logs -f worker             # watch jobs being processed
docker compose up -d --scale worker=3     # optional: more worker processes
docker compose down                       # stop (jobs are kept in the dos-pgdata volume)
```

The API is on `localhost:8080`, Postgres on `localhost:5433` (user / password / database: `dos`).

Migrations run automatically the **first** time, when the database volume is empty. If your volume was created earlier, apply new files by hand (they are safe to run twice):

```bash
docker compose exec -T db psql -U dos -d dos < migrations/002_timeouts.sql
```

On Windows PowerShell:

```powershell
Get-Content migrations/002_timeouts.sql | docker compose exec -T db psql -U dos -d dos
```

### Run the Go code directly (for development)

Needs Go 1.27+. Start only the database in Docker, then the API and a worker in two terminals:

```bash
docker compose up -d db
go run ./cmd/api
go run ./cmd/worker
```

If the Docker API is running too, stop it first (`docker compose stop api worker`): both use port 8080.

### Submit a job

```bash
curl -X POST localhost:8080/jobs \
  -H "Content-Type: application/json" \
  -d '{"type":"sleep","payload":{"ms":2000}}'

curl localhost:8080/jobs/1
```

---

## API

### `POST /jobs`

Create a job.

```json
{
  "type": "email",
  "payload": { "to": "a@b.com" },
  "max_attempts": 3,
  "timeout_seconds": 30
}
```

| Field | Required | Default | Rules |
|---|---|---|---|
| `type` | yes | — | Must match a registered handler |
| `payload` | no | `{}` | Any JSON object; passed to the handler as-is |
| `max_attempts` | no | 3 | 1 – 10 |
| `timeout_seconds` | no | 30 | 1 – 3600 |

Any other field (e.g. `status`) is rejected with `400`, so clients can't set internal state.

**Responses:** `201` with the created job · `400` invalid input · `500` server error.

### `GET /jobs/{id}`

Fetch a job and its current state.

```json
{
  "id": 51,
  "type": "fail",
  "payload": {},
  "status": "dead",
  "attempts": 3,
  "max_attempts": 3,
  "timeout_seconds": 30,
  "run_at": "2026-12-23T23:48:10+05:30",
  "last_error": "this job always fails",
  "created_at": "2026-12-23T23:48:02+05:30",
  "updated_at": "2026-12-23T23:48:10+05:30"
}
```

**Responses:** `200` · `400` invalid ID · `404` not found.

### `GET /health`

Returns `{"status":"ok"}`.

---

## Job types

| Type | Payload | Behaviour |
|---|---|---|
| `sleep` | `{"ms": 2000}` | Simulates work for `ms` milliseconds (default 1000) |
| `email` | `{"to": "a@b.com"}` | Simulated email send; missing `to` is a permanent failure |
| `fail` | — | Always fails with a temporary error (exercises retries → dead) |
| `flaky` | — | Fails ~50% of the time (shows retries recovering jobs) |

### Adding a job type

Write a function with this signature in `internal/worker/handlers.go`:

```go
func MyHandler(ctx context.Context, payload json.RawMessage) error
```

Return `nil` on success, an error to retry, or `worker.Permanent(err)` to fail immediately without retrying. Then register it in `cmd/worker/main.go`:

```go
pool.Register("my_type", worker.MyHandler)
```

Pass `ctx` to any slow call (database, HTTP, LLM) so timeouts and shutdown can actually stop the work: Go can't force-stop a goroutine, so handlers must cooperate.

---

## Configuration

| Variable | Used by | Default |
|---|---|---|
| `DATABASE_URL` | API, worker | `postgres://dos:dos@localhost:5433/dos?sslmode=disable` |
| `ADDR` | API | `:8080` |
| `WORKERS` | worker | `4` |
| `WORKER_NAME` | worker | `worker` (worker IDs become `worker-<random>-1`, `worker-<random>-2`, …) |
| `HEARTBEAT_INTERVAL` | worker | `5s` |
| `REAPER_INTERVAL` | worker | `15s` |
| `STALE_AFTER` | worker | `30s` (must be longer than `HEARTBEAT_INTERVAL`) |

Tip: when running many workers, raise the connection pool to match, e.g. `...&pool_max_conns=25` in `DATABASE_URL`.

---

## Testing

### Automated tests

```bash
go test ./...                                  # unit tests, no database needed
docker compose up -d db
go test -tags integration ./internal/store     # against real Postgres
```

Integration tests create a temporary schema per test and drop it afterwards, so existing jobs aren't touched. GitHub Actions ([ci.yml](.github/workflows/ci.yml)) runs formatting, vet, unit and integration tests on pull requests and pushes to `main`.

### Manual scripts

With the API and a worker running:

```powershell
powershell -ExecutionPolicy Bypass -File testdata/test.ps1   # API + worker pool
powershell -ExecutionPolicy Bypass -File testdata/m7.ps1     # timeouts + retries
powershell -ExecutionPolicy Bypass -File testdata/crash.ps1  # crash recovery (asks you to kill the worker)
```

`m7.ps1` creates a job that times out, a permanently failing job, an always-failing job and ten flaky jobs, then prints their final states. Expected: the timeout and always-fail jobs end `dead` after using all attempts, the permanent failure ends `dead` after one attempt, and the flaky jobs almost all end `done` after retries.

---

## Known limitations

- **Crash recovery isn't instant.** With default settings a lost job is requeued roughly 30–45 s after its last heartbeat, and only while a worker process is running.
- **At-least-once delivery.** After a crash or lost connection a job can run more than once; handlers should be idempotent.
- **No authentication** on the API yet.
- **Polling latency:** an idle worker checks for new jobs once per second.
- **Finished jobs are never cleaned up**; a retention/archival job is planned.

---

## Roadmap

**v1**
- [x] Job model, schema and partial indexes
- [x] Postgres store layer
- [x] HTTP API
- [x] Worker pool with `SKIP LOCKED` claiming
- [x] Pluggable job handlers
- [x] Per-job timeouts
- [x] Retries with exponential backoff + jitter, permanent errors, dead-letter state
- [x] Heartbeat + reaper (recover jobs from crashed workers)
- [x] Graceful API shutdown
- [x] Dockerfiles + full Docker Compose setup
- [x] Automated tests (unit + integration, run in GitHub Actions)

**v2**
- [ ] Concert-ticket flash-sale demo (virtual queue, zero double bookings under contention)
- [ ] Nginx in front of multiple API instances
- [ ] Automatic deployment to AWS EC2 from GitHub Actions
- [ ] Delayed / scheduled jobs and priorities

**v3**
- [ ] Load testing (k6) and published benchmarks
- [ ] Prometheus + Grafana metrics
- [ ] `LISTEN/NOTIFY` instead of polling
- [ ] Batch claiming

**v4**
- [ ] Per-type concurrency limits
- [ ] Idempotency keys
- [ ] Elasticsearch for job history and search
- [ ] LLM job type with rate limiting and cost tracking

---

## Benchmarks

Coming with v3. Results will be published here along with the hardware they were measured on.

---

## Tech stack

Go · PostgreSQL 17 · pgx v5 · Docker Compose

---

## Author

**Ojaswit Singh**, B.Tech CSE, KIIT. [GitHub](https://github.com/ojaswit10)
