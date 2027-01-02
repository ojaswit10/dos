# What changed after M7: M8, M9 and M10

This is a study guide for the code that took DOS from M7 to v1. It contains the exact code of each change, why it exists, and the parts that are easy to get wrong.

## How to use this

### Branches

| Branch | Contains |
|---|---|
| `continue` | The project as it was after M7. Build M8, M9 and M10 here yourself. |
| `m8-heartbeat-reaper` | M7 + M8 |
| `m9-api-graceful-shutdown` | M7 + M8 + M9 |
| `m10-docker-tests-ci` | M7 + M8 + M9 + M10 |
| `main` | v1 complete, plus this guide |

The three middle branches are checkpoints you can compare against:

```bash
git switch continue
# ... write M8 yourself ...
git diff m8-heartbeat-reaper -- internal cmd     # your version compared with the finished one
```

This file is only on `main`. From `continue`, read it on GitHub (once pushed) or with `git show main:docs/after-m7.md`.

### Prompt for your learning chat

Upload this file and paste this:

> This file describes M8, M9 and M10 of my Go job queue. I understand the project up to M7. Teach me one module at a time, starting with M8. For each file in the order given, go through the code line by line: what the line does, why it's needed, and what would break without it. Explain new Go or SQL ideas when they first appear. After each file, ask me two or three questions, and wait for my answers before you continue. Don't skip ahead to the next module until I say so.

If the chat doesn't have the M7 code anymore, also give it `internal/store/queue.go`, `internal/worker/pool.go`, `cmd/worker/main.go` and `cmd/api/main.go` from the `continue` branch.

### Reading the diffs

Lines starting with `+` were added, lines starting with `-` were removed, and the rest is unchanged code shown for context. A changed line appears as one `-` followed by one `+`.

---

# M8: Heartbeat + reaper

## The problem

In M7, a worker claims a job by setting `status = 'running'`. If the worker process is killed at that moment, nobody ever changes the row again. The job stays `running` forever.

Postgres can't tell "still working" from "died". So two things are needed:

1. **Heartbeat:** while a job runs, its worker keeps writing "I'm alive" (`heartbeat_at = now()`).
2. **Reaper:** a loop looks for `running` jobs whose heartbeat is too old and puts them back in the queue.

That creates a third problem. A worker can be slow rather than dead, for example because its network dropped for a minute. The reaper gives its job to worker B, and then worker A wakes up and tries to save a result. So:

3. **Ownership check:** only the worker named in `locked_by` may write to the job.

```
worker A claims job ──heartbeat──heartbeat──X (killed)
                                            │ 30s without a heartbeat
reaper (any worker process) ────────────────┴─> status = queued
worker B claims job ──heartbeat── ... ──> done
```

| Setting | Default | Meaning |
|---|---|---|
| `HEARTBEAT_INTERVAL` | 5s | How often a running job says "alive" |
| `STALE_AFTER` | 30s | No heartbeat for this long = the worker is gone |
| `REAPER_INTERVAL` | 15s | How often the reaper looks |

A lost job is requeued 30 to 45 seconds after its last heartbeat: 30s to become stale, plus up to 15s until the next reaper pass. 30s allows several missed heartbeats, so one slow query doesn't cost a healthy worker its job.

## Order to build it

1. `internal/store/queue.go`: the SQL
2. `internal/worker/pool.go`: heartbeat goroutine and reaper loop
3. `cmd/worker/main.go`: settings from env vars
4. `testdata/crash.ps1`: prove that it works

The code won't compile between steps 1 and 2, because the method signatures change. That's expected.

## Step 1: `internal/store/queue.go`

```diff
@@ -17,6 +17,10 @@ import (
 // ErrNoJobs means the queue has nothing ready to run right now (not a real failure).
 var ErrNoJobs = errors.New("no jobs available")
 
+// ErrLockLost (M8) means this worker no longer owns the job: the reaper took it
+// away (heartbeat too old), so this worker must not write a result for it.
+var ErrLockLost = errors.New("job is not running or is locked by another worker")
+
 // ClaimJob atomically picks ONE queued job that is due, marks it running,
 // and returns it. FOR UPDATE SKIP LOCKED means two workers never get the same job.
 func (s *Store) ClaimJob(ctx context.Context, workerID string) (job.Job, error) {
@@ -46,21 +50,21 @@ func (s *Store) ClaimJob(ctx context.Context, workerID string) (job.Job, error)
 }
 
 // CompleteJob marks a running job as done and clears its lock.
-func (s *Store) CompleteJob(ctx context.Context, id int64) error {
+func (s *Store) CompleteJob(ctx context.Context, id int64, workerID string) error { // M8: workerID
 	q := `UPDATE jobs
 	      SET status = 'done',
 	          locked_by = NULL,
 	          heartbeat_at = NULL,
 	          last_error = NULL,
 	          updated_at = now()
-	      WHERE id = $1 AND status = 'running'`
+	      WHERE id = $1 AND status = 'running' AND locked_by = $2`
 
-	tag, err := s.pool.Exec(ctx, q, id)
+	tag, err := s.pool.Exec(ctx, q, id, workerID) // M8
 	if err != nil {
 		return fmt.Errorf("complete job %d: %w", id, err)
 	}
 	if tag.RowsAffected() == 0 {
-		return fmt.Errorf("complete job %d: job is not running", id)
+		return fmt.Errorf("complete job %d: %w", id, ErrLockLost) // M8
 	}
 	return nil
 }
@@ -68,7 +72,7 @@ func (s *Store) CompleteJob(ctx context.Context, id int64) error {
 // RetryJob (M7) puts a failed job back in the queue, to run again after `delay`.
 // run_at uses the DATABASE clock (now()), so workers on machines with slightly
 // different clocks can't schedule retries in the past or far future.
-func (s *Store) RetryJob(ctx context.Context, id int64, errMsg string, delay time.Duration) error {
+func (s *Store) RetryJob(ctx context.Context, id int64, workerID string, errMsg string, delay time.Duration) error { // M8: workerID
 	q := `UPDATE jobs
 	      SET status = 'queued',
 	          run_at = now() + ($3 * interval '1 millisecond'),
@@ -76,35 +80,90 @@ func (s *Store) RetryJob(ctx context.Context, id int64, errMsg string, delay tim
 	          heartbeat_at = NULL,
 	          last_error = $2,
 	          updated_at = now()
-	      WHERE id = $1 AND status = 'running'`
+	      WHERE id = $1 AND status = 'running' AND locked_by = $4`
 
-	tag, err := s.pool.Exec(ctx, q, id, errMsg, delay.Milliseconds())
+	tag, err := s.pool.Exec(ctx, q, id, errMsg, delay.Milliseconds(), workerID) // M8
 	if err != nil {
 		return fmt.Errorf("retry job %d: %w", id, err)
 	}
 	if tag.RowsAffected() == 0 {
-		return fmt.Errorf("retry job %d: job is not running", id)
+		return fmt.Errorf("retry job %d: %w", id, ErrLockLost) // M8
 	}
 	return nil
 }
 
 // FailJob marks a running job as dead (no more retries) and saves why it failed.
 // M7: the worker only calls this for permanent errors or when attempts run out.
-func (s *Store) FailJob(ctx context.Context, id int64, errMsg string) error {
+func (s *Store) FailJob(ctx context.Context, id int64, workerID string, errMsg string) error { // M8: workerID
 	q := `UPDATE jobs
 	      SET status = 'dead',
 	          locked_by = NULL,
 	          heartbeat_at = NULL,
 	          last_error = $2,
 	          updated_at = now()
-	      WHERE id = $1 AND status = 'running'`
+	      WHERE id = $1 AND status = 'running' AND locked_by = $3`
 
-	tag, err := s.pool.Exec(ctx, q, id, errMsg)
+	tag, err := s.pool.Exec(ctx, q, id, errMsg, workerID) // M8
 	if err != nil {
 		return fmt.Errorf("fail job %d: %w", id, err)
 	}
 	if tag.RowsAffected() == 0 {
-		return fmt.Errorf("fail job %d: job is not running", id)
+		return fmt.Errorf("fail job %d: %w", id, ErrLockLost) // M8
 	}
 	return nil
 }
+
+// Heartbeat (M8) says "I'm still alive and working on this job".
+// Returns ErrLockLost if the job no longer belongs to this worker.
+func (s *Store) Heartbeat(ctx context.Context, id int64, workerID string) error {
+	q := `UPDATE jobs
+	      SET heartbeat_at = now()
+	      WHERE id = $1 AND status = 'running' AND locked_by = $2`
+
+	tag, err := s.pool.Exec(ctx, q, id, workerID)
+	if err != nil {
+		return fmt.Errorf("heartbeat job %d: %w", id, err)
+	}
+	if tag.RowsAffected() == 0 {
+		return fmt.Errorf("heartbeat job %d: %w", id, ErrLockLost)
+	}
+	return nil
+}
+
+// ReapStaleJobs (M8) finds running jobs whose last heartbeat is older than
+// staleAfter (their worker is gone) and returns the jobs it changed:
+//   - attempts left    -> queued again, due immediately
+//   - no attempts left -> dead (the lost attempt counts, so a job that crashes
+//     its worker every time can't loop forever)
+//
+// Safe to run from many processes at once: SKIP LOCKED means a row another
+// reaper is already handling is skipped. Like RetryJob, it uses the database clock.
+func (s *Store) ReapStaleJobs(ctx context.Context, staleAfter time.Duration) ([]job.Job, error) {
+	q := `UPDATE jobs
+	      SET status = CASE WHEN attempts < max_attempts THEN 'queued' ELSE 'dead' END,
+	          run_at = CASE WHEN attempts < max_attempts THEN now() ELSE run_at END,
+	          locked_by = NULL,
+	          heartbeat_at = NULL,
+	          last_error = 'worker lost (heartbeat timeout)',
+	          updated_at = now()
+	      WHERE id IN (
+	          SELECT id FROM jobs
+	          WHERE status = 'running'
+	            AND heartbeat_at < now() - ($1 * interval '1 millisecond')
+	          FOR UPDATE SKIP LOCKED
+	      )
+	      RETURNING ` + jobColumns
+
+	rows, err := s.pool.Query(ctx, q, staleAfter.Milliseconds())
+	if err != nil {
+		return nil, fmt.Errorf("reap stale jobs: %w", err)
+	}
+	// CollectRows runs scanJob on every row and closes rows for us
+	jobs, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (job.Job, error) {
+		return scanJob(row)
+	})
+	if err != nil {
+		return nil, fmt.Errorf("reap stale jobs: %w", err)
+	}
+	return jobs, nil
+}
```

**`ClaimJob` isn't in the diff.** It already set `locked_by` and `heartbeat_at = now()` in M4, so the first heartbeat happens at claim time.

**`ErrLockLost`** is a sentinel error like `ErrNoJobs`. The worker needs to recognise this exact case with `errors.Is`, because it reacts differently to "I lost the job" than to "the database had a hiccup".

**`AND locked_by = $2`** is the ownership check. If the job now belongs to B, A's UPDATE matches zero rows, `RowsAffected()` is 0, and A gets `ErrLockLost`. Check and write are one statement, so nothing can happen between them. A separate SELECT followed by an UPDATE would leave a gap.

**`%w` instead of plain text** wraps `ErrLockLost`, so `errors.Is` still finds it inside the longer message.

**Parameter numbers:** in `RetryJob`, `workerID` is `$4` because `$1` to `$3` were already used. The numbers refer to the order of the arguments in `Exec`, not to the order in the SQL text.

**`Heartbeat`** doesn't touch `updated_at`. That column means "the job's state changed", and being alive isn't a state change.

**`ReapStaleJobs`**, piece by piece:

- `CASE WHEN attempts < max_attempts THEN 'queued' ELSE 'dead' END`: `attempts` was already increased when the job was claimed, so a lost attempt counts. Without that, a job that crashes its worker every time would loop forever.
- `run_at = CASE ... now()`: a requeued job is due immediately. There's no backoff, because the job itself didn't fail.
- `locked_by = NULL, heartbeat_at = NULL`: the job has no owner anymore.
- `heartbeat_at < now() - ($1 * interval '1 millisecond')`: uses the database clock on both sides, like `RetryJob` does. Worker machines with wrong clocks can't cause a mistake.
- `FOR UPDATE SKIP LOCKED`: every worker process runs a reaper. If two run at once, each skips the rows the other has already locked.
- `WHERE id IN (...)`: claiming takes one job (`id =` and `LIMIT 1`), but the reaper takes all stale jobs at once.
- The query can use the index `idx_jobs_running_heartbeat` from migration 001.

**`pgx.CollectRows`** loops over the rows, calls the function for each, collects the results in a slice, and closes `rows`. The small wrapper function is there because `scanJob` accepts a `pgx.Row`, while `CollectRows` wants a function that accepts a `pgx.CollectableRow`.

## Step 2: `internal/worker/pool.go`

```diff
@@ -17,9 +17,12 @@ import (
 // JobStore is what the WORKER needs from storage (the API has its own, smaller one).
 type JobStore interface {
 	ClaimJob(ctx context.Context, workerID string) (job.Job, error)
-	CompleteJob(ctx context.Context, id int64) error
-	RetryJob(ctx context.Context, id int64, errMsg string, delay time.Duration) error // M7
-	FailJob(ctx context.Context, id int64, errMsg string) error
+	// M8: these three also take workerID, so only the job's current owner can write a result
+	CompleteJob(ctx context.Context, id int64, workerID string) error
+	RetryJob(ctx context.Context, id int64, workerID string, errMsg string, delay time.Duration) error // M7
+	FailJob(ctx context.Context, id int64, workerID string, errMsg string) error
+	Heartbeat(ctx context.Context, id int64, workerID string) error                 // M8
+	ReapStaleJobs(ctx context.Context, staleAfter time.Duration) ([]job.Job, error) // M8
 }
 
 // HandlerFunc is the code that actually does a job of one type.
@@ -32,6 +35,12 @@ type Pool struct {
 	workers      int
 	pollInterval time.Duration
 	name         string
+
+	// M8: defaults are set in NewPool; change them before calling Run.
+	// StaleAfter must be longer than HeartbeatInterval, or healthy jobs get reaped.
+	HeartbeatInterval time.Duration // how often a running job says "still alive"
+	ReaperInterval    time.Duration // how often we look for lost jobs
+	StaleAfter        time.Duration // no heartbeat for this long = worker is gone
 }
 
 func NewPool(s JobStore, workers int, name string) *Pool {
@@ -40,7 +49,13 @@ func NewPool(s JobStore, workers int, name string) *Pool {
 		handlers:     make(map[string]HandlerFunc),
 		workers:      workers,
 		pollInterval: time.Second,
-		name:         name,
+		// M8: random suffix, new on every start. Without it two processes would both
+		// have a "worker-1", and the locked_by check couldn't tell them apart.
+		name: fmt.Sprintf("%s-%08x", name, rand.Uint32()),
+
+		HeartbeatInterval: 5 * time.Second,  // M8
+		ReaperInterval:    15 * time.Second, // M8
+		StaleAfter:        30 * time.Second, // M8
 	}
 }
 
@@ -61,6 +76,13 @@ func (p *Pool) Run(ctx context.Context) {
 		}(i)
 	}
 
+	// M8: one reaper per process
+	wg.Add(1)
+	go func() {
+		defer wg.Done()
+		p.reapLoop(ctx)
+	}()
+
 	wg.Wait()
 }
 
@@ -107,7 +129,9 @@ func (p *Pool) process(ctx context.Context, workerID string, j job.Job) {
 	// M6: this attempt gets its own deadline, on top of the shutdown signal
 	timeout := time.Duration(j.TimeoutSeconds) * time.Second
 	jobCtx, cancel := context.WithTimeout(ctx, timeout)
+	stopHeartbeat := p.startHeartbeat(workerID, j.ID, cancel) // M8
 	err := h(jobCtx, j.Payload)
+	stopHeartbeat() // M8
 	timedOut := errors.Is(jobCtx.Err(), context.DeadlineExceeded)
 	cancel()
 
@@ -127,13 +151,85 @@ func (p *Pool) process(ctx context.Context, workerID string, j job.Job) {
 	// fresh context: record the result even if the worker is shutting down
 	dbCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
 	defer cancel()
-	if err := p.store.CompleteJob(dbCtx, j.ID); err != nil {
+	if err := p.store.CompleteJob(dbCtx, j.ID, workerID); err != nil {
 		log.Printf("[%s] could not mark job %d done: %v", workerID, j.ID, err)
 		return
 	}
 	log.Printf("[%s] job %d done in %v", workerID, j.ID, time.Since(start).Round(time.Millisecond))
 }
 
+// startHeartbeat (M8) updates the job's heartbeat in the background while its handler runs.
+// Call the returned stop function when the handler returns; it waits for the goroutine to end.
+// If the job was taken away from us, cancelJob stops the handler: its result can't be saved anyway.
+func (p *Pool) startHeartbeat(workerID string, jobID int64, cancelJob context.CancelFunc) (stop func()) {
+	// Not based on the shutdown ctx: a handler that is still finishing during
+	// shutdown must keep its heartbeat, or the reaper would take the job.
+	ctx, cancel := context.WithCancel(context.Background())
+	done := make(chan struct{})
+
+	go func() {
+		defer close(done)
+		ticker := time.NewTicker(p.HeartbeatInterval)
+		defer ticker.Stop()
+
+		for {
+			select {
+			case <-ctx.Done():
+				return
+			case <-ticker.C:
+			}
+
+			// one slow query must not block the heartbeats after it
+			dbCtx, cancelDB := context.WithTimeout(ctx, p.HeartbeatInterval)
+			err := p.store.Heartbeat(dbCtx, jobID, workerID)
+			cancelDB()
+
+			if ctx.Err() != nil {
+				return // handler just finished, any error is only from our cancel
+			}
+			if errors.Is(err, store.ErrLockLost) {
+				log.Printf("[%s] lost job %d, cancelling its handler", workerID, jobID)
+				cancelJob()
+				return
+			}
+			if err != nil {
+				log.Printf("[%s] heartbeat error: %v", workerID, err) // temporary: next tick tries again
+			}
+		}
+	}()
+
+	return func() {
+		cancel()
+		<-done
+	}
+}
+
+// reapLoop (M8) looks for lost jobs right away (e.g. left over from a crash just
+// before this start), then every ReaperInterval, until ctx is cancelled.
+func (p *Pool) reapLoop(ctx context.Context) {
+	for ctx.Err() == nil {
+		p.reap(ctx)
+		sleep(ctx, p.ReaperInterval)
+	}
+}
+
+// reap (M8) does one pass and logs what happened to each lost job.
+func (p *Pool) reap(ctx context.Context) {
+	dbCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
+	defer cancel()
+
+	jobs, err := p.store.ReapStaleJobs(dbCtx, p.StaleAfter)
+	if err != nil {
+		if ctx.Err() == nil { // errors caused by shutdown are not interesting
+			log.Printf("[reaper] error: %v", err)
+		}
+		return
+	}
+	for _, j := range jobs {
+		log.Printf("[reaper] job %d lost its worker on attempt %d/%d -> %s", j.ID, j.Attempts, j.MaxAttempts, j.Status)
+	}
+}
+
 // handleFailure (M7) decides: retry later, or give up (dead).
 func (p *Pool) handleFailure(workerID string, j job.Job, jobErr error) {
 	dbCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
@@ -143,7 +239,7 @@ func (p *Pool) handleFailure(workerID string, j job.Job, jobErr error) {
 
 	// give up if the error is permanent, or this was the last allowed attempt
 	if IsPermanent(jobErr) || j.Attempts >= j.MaxAttempts {
-		if err := p.store.FailJob(dbCtx, j.ID, msg); err != nil {
+		if err := p.store.FailJob(dbCtx, j.ID, workerID, msg); err != nil {
 			log.Printf("[%s] could not mark job %d dead: %v", workerID, j.ID, err)
 			return
 		}
@@ -152,7 +248,7 @@ func (p *Pool) handleFailure(workerID string, j job.Job, jobErr error) {
 	}
 
 	delay := backoff(j.Attempts)
-	if err := p.store.RetryJob(dbCtx, j.ID, msg, delay); err != nil {
+	if err := p.store.RetryJob(dbCtx, j.ID, workerID, msg, delay); err != nil {
 		log.Printf("[%s] could not schedule retry for job %d: %v", workerID, j.ID, err)
 		return
 	}
```

**The interface** lists what the worker needs from storage. Adding methods here is what forces the store to have them: `cmd/worker/main.go` stops compiling if one is missing.

**The random suffix in `NewPool`.** By default every process is called `worker`, so two processes would both have a `worker-1`. Then `locked_by = 'worker-1'` would be true for both, and the ownership check would protect nothing. `%08x` prints a random 32-bit number as 8 hex digits, for example `worker-81b67bd5-1`.

**Exported fields** (`HeartbeatInterval` and so on) start with a capital letter so that `main.go`, a different package, can set them.

**`Run`** starts one extra goroutine for the reaper. It's in the same `WaitGroup`, so `Run` doesn't return until the reaper has stopped too.

**In `process`**, the order matters:

```go
stopHeartbeat := p.startHeartbeat(workerID, j.ID, cancel)
err := h(jobCtx, j.Payload)
stopHeartbeat()
timedOut := errors.Is(jobCtx.Err(), context.DeadlineExceeded)
cancel()
```

The heartbeat covers exactly the time the handler runs. `timedOut` is still computed before `cancel()`, as in M6.

**`startHeartbeat`** is the hardest function in M8:

- It returns a function. The caller gets a `stop` button and doesn't need to know about the channel and context inside.
- `ctx` comes from `context.Background()`, **not** from the shutdown context. After Ctrl+C a handler may still be finishing. If its heartbeat stopped at once, another process's reaper could take the job.
- `done` is closed when the goroutine ends. `stop` cancels and then waits on `<-done`, so no heartbeat can run after the result has been saved.
- `time.NewTicker` fires repeatedly. `defer ticker.Stop()` releases it.
- The `select` waits for whichever comes first: stop, or the next tick.
- `dbCtx` limits one heartbeat query to one interval, so a hanging query can't block all later ones.
- `if ctx.Err() != nil { return }`: if the handler finished while a heartbeat query was running, the query fails with "context canceled". That's not a real problem, so it isn't logged.
- On `ErrLockLost` it calls `cancelJob()`, which cancels `jobCtx`. The handler stops, because its result couldn't be saved anyway.
- Any other error is only logged. The next tick tries again, and there's time for several tries before 30s are over.

What happens after a lost job: the handler returns `context canceled`, `process` calls `handleFailure`, `RetryJob` returns `ErrLockLost`, and it's logged. The new owner's row isn't touched.

**`reapLoop`** runs one pass immediately and then sleeps. This helps after a crash: the restarted worker may find the lost job right away. It reuses `sleep` from M4, which wakes up early on shutdown.

**`reap`** uses a 5s limit per pass and logs every job it changed.

## Step 3: `cmd/worker/main.go`

```diff
@@ -33,6 +33,14 @@ func main() {
 		name = "worker"
 	}
 
+	// M8: heartbeat + reaper timing
+	heartbeat := envDuration("HEARTBEAT_INTERVAL", 5*time.Second)
+	reaper := envDuration("REAPER_INTERVAL", 15*time.Second)
+	stale := envDuration("STALE_AFTER", 30*time.Second)
+	if stale <= heartbeat {
+		log.Fatalf("STALE_AFTER (%s) must be longer than HEARTBEAT_INTERVAL (%s), or healthy jobs get requeued", stale, heartbeat)
+	}
+
 	// ctx is cancelled when you press Ctrl+C (or Docker sends SIGTERM)
 	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
 	defer stop()
@@ -47,6 +55,9 @@ func main() {
 
 	// *store.Store has ClaimJob/CompleteJob/RetryJob/FailJob, so it fits worker.JobStore
 	pool := worker.NewPool(st, workers, name)
+	pool.HeartbeatInterval = heartbeat // M8
+	pool.ReaperInterval = reaper       // M8
+	pool.StaleAfter = stale            // M8
 	pool.Register("sleep", worker.SleepHandler)
 	pool.Register("email", worker.EmailHandler)
 	pool.Register("fail", worker.FailHandler)
@@ -56,3 +67,16 @@ func main() {
 	pool.Run(ctx) // blocks until Ctrl+C and all workers have stopped
 	log.Printf("all workers stopped, bye")
 }
+
+// envDuration (M8) reads a duration like "5s" or "1m" from an env var, or returns def if it's not set.
+func envDuration(key string, def time.Duration) time.Duration {
+	v := os.Getenv(key)
+	if v == "" {
+		return def
+	}
+	d, err := time.ParseDuration(v)
+	if err != nil || d < time.Millisecond {
+		log.Fatalf("%s must be a duration like 5s or 1m, got %q", key, v)
+	}
+	return d
+}
```

**`envDuration`** uses `time.ParseDuration`, which understands `5s`, `1m` and `500ms`. A wrong value stops the program at startup. Silently using a default would hide the typo.

**The `stale <= heartbeat` check:** if jobs count as stale before the next heartbeat is due, the reaper would take healthy jobs all the time.

## Step 4: `testdata/crash.json` and `testdata/crash.ps1`

```json
{"type":"sleep","payload":{"ms":40000},"max_attempts":3,"timeout_seconds":120}
```

```powershell
# DOS M8 test: kill a worker mid-job and watch the job get recovered.
# Start the API and ONE worker first (default settings), then:
#   powershell -ExecutionPolicy Bypass -File testdata/crash.ps1
$base = "http://localhost:8080"
$json = "application/json"

function Get-DosJob($id) { Invoke-RestMethod "$base/jobs/$id" }
function Show-Job($j) {
    "{0}  {1,-8} {2,-9} {3,-22} {4}" -f (Get-Date -Format "HH:mm:ss"), $j.status, "$($j.attempts)/$($j.max_attempts)", $j.locked_by, $j.last_error
}

Write-Host "`n1. create a 40s sleep job" -ForegroundColor Cyan
$id = (Invoke-RestMethod -Method Post "$base/jobs" -ContentType $json -InFile "$PSScriptRoot/crash.json").id
"job $id"

Write-Host "`n2. wait for a worker to claim it" -ForegroundColor Cyan
$deadline = (Get-Date).AddSeconds(15)
do {
    Start-Sleep -Milliseconds 500
    $j = Get-DosJob $id
} while ($j.status -eq "queued" -and (Get-Date) -lt $deadline)
if ($j.status -ne "running") {
    Write-Host "job is '$($j.status)', not running - is the worker started?" -ForegroundColor Red
    exit 1
}
Show-Job $j
$first = $j.locked_by

Write-Host "`n3. NOW KILL THE WORKER (within 40s). In another terminal:" -ForegroundColor Yellow
Write-Host "     Stop-Process -Name worker -Force"
Write-Host "   then start it again:"
Write-Host "     go run ./cmd/worker"

Write-Host "`n4. watching the job (requeued about 30-45s after the kill)" -ForegroundColor Cyan
"{0,-8}  {1,-8} {2,-9} {3,-22} {4}" -f "time", "status", "attempts", "locked_by", "last_error"
$last = ""
$recovered = $false
$deadline = (Get-Date).AddMinutes(5)
while ((Get-Date) -lt $deadline) {
    $j = Get-DosJob $id
    $now = "$($j.status)|$($j.attempts)|$($j.locked_by)"
    if ($now -ne $last) { Show-Job $j; $last = $now }
    if ($j.last_error -like "worker lost*") { $recovered = $true }
    if ($j.status -eq "done" -or $j.status -eq "dead") { break }
    Start-Sleep -Milliseconds 500
}

if ($recovered -and $j.status -eq "done") {
    Write-Host "`nPASS: $first was lost, the job was requeued and finished on attempt $($j.attempts)" -ForegroundColor Green
} elseif ($j.status -eq "done") {
    Write-Host "`nthe job finished without a crash - the worker was not killed in time, run this again" -ForegroundColor Yellow
    exit 1
} else {
    Write-Host "`nFAIL: job ended as '$($j.status)' - is a worker running again?" -ForegroundColor Red
    exit 1
}
```

The script creates a 40s job, tells you to kill the worker, and prints every change until the job is finished.

Use `Stop-Process -Force`, not Ctrl+C. Ctrl+C is a graceful shutdown, and the point here is a crash. (An interrupted job is also recovered after Ctrl+C: M6 leaves it as `running`, and the reaper picks it up.)

## Check yourself

1. Why does the lost attempt count towards `max_attempts`?
2. Worker A loses its network for 60s and comes back. What happens, step by step, to its job?
3. What goes wrong if `startHeartbeat` uses the shutdown context?
4. What goes wrong if `stop` doesn't wait for `<-done`?
5. Why is delivery "at least once" and not "exactly once"? (Think of a worker that dies after sending the email but before `CompleteJob`.)

---

# M9: API graceful shutdown

## The problem

In M7, Ctrl+C kills the API instantly. A client in the middle of `POST /jobs` gets a broken connection and can't know whether the job was created. Docker does the same with SIGTERM on every stop or deploy.

Graceful shutdown means: accept nothing new, finish what's running, then close the database, then exit.

## `cmd/api/main.go`

```diff
@@ -6,6 +6,8 @@ import (
 	"log"
 	"net/http"
 	"os"
+	"os/signal" // M9
+	"syscall"   // M9
 	"time"
 
 	"github.com/ojaswit10/dos/internal/api"
@@ -45,8 +47,42 @@ func main() {
 		IdleTimeout:       60 * time.Second,
 	}
 
-	log.Printf("DOS API listening on %s", addr)
-	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
+	// M9: sigCtx is cancelled when you press Ctrl+C (or Docker sends SIGTERM)
+	sigCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
+	defer stop()
+
+	// M9: ListenAndServe blocks, so it runs in a goroutine while main waits for a signal.
+	// Buffered (1) so the goroutine can always send its error and exit, even if main isn't reading.
+	serverErr := make(chan error, 1)
+	go func() {
+		log.Printf("DOS API listening on %s", addr)
+		// ErrServerClosed only means Shutdown was called, so it's not a real error
+		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
+			serverErr <- err
+		}
+	}()
+
+	select {
+	case err := <-serverErr: // e.g. port already in use
 		log.Fatalf("server error: %v", err)
+	case <-sigCtx.Done():
 	}
+	stop() // M9: back to normal signal handling, so a second Ctrl+C quits immediately
+
+	// M9: stop accepting new connections, let requests already running finish (max 10s).
+	// Fresh context: sigCtx is already cancelled, Shutdown would give up instantly with it.
+	log.Printf("shutdown signal received, waiting up to 10s for running requests")
+	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
+	defer cancel()
+	if err := srv.Shutdown(shutdownCtx); err != nil {
+		log.Printf("graceful shutdown failed: %v, closing remaining connections", err)
+		srv.Close() // cancels their request contexts, so their queries stop and st.Close can't hang
+	} else {
+		log.Printf("all requests finished, server stopped")
+	}
+
+	// M9: only now, when no request can need the database anymore
+	log.Printf("closing database pool")
+	st.Close()
+	log.Printf("bye")
 }
```

**`signal.NotifyContext`** turns a signal into a cancelled context, the same as in the worker.

**Why a goroutine?** `ListenAndServe` blocks until the server stops. If `main` called it directly, it could never reach the code that waits for a signal.

**`serverErr := make(chan error, 1)`** carries a startup error back to `main`, for example "port already in use". The buffer of 1 means the goroutine can always send and exit, even if `main` is no longer listening on the channel.

**`http.ErrServerClosed`** is what `ListenAndServe` returns after a normal `Shutdown`. It isn't a failure, so it's ignored.

**The `select`** waits for whichever comes first: a server error or a signal.

**`stop()` right after the signal** restores the normal behaviour of Ctrl+C, so a second press quits at once if you don't want to wait.

**`context.WithTimeout(context.Background(), ...)`:** `sigCtx` is already cancelled at this point. Passing it to `Shutdown` would make it give up immediately.

**`srv.Shutdown`** closes the listener, so new connections are refused, and then waits until running requests are done. After 10s it returns an error.

**`srv.Close()` in the error case** cuts the remaining connections. That cancels each `r.Context()`, which cancels its SQL query. Without it, `st.Close()` could hang: closing the pool waits until every connection has been returned.

**The order is the point:** first the server, then the database. The other way round, running requests would lose their database in the middle of a query.

**`st.Close()` is called twice** (here and by the earlier `defer`). That's safe, because pgxpool closes only once. The explicit call is there so the log lines are in the right order.

**`log.Fatalf` skips all `defer`s**, because it calls `os.Exit`. That's fine here: the process is ending and the operating system cleans up.

## Try it

Start the API and press Ctrl+C. You should see:

```
DOS API listening on :8080
shutdown signal received, waiting up to 10s for running requests
all requests finished, server stopped
closing database pool
bye
```

To see it wait for a request, lock the table for 6 seconds in one terminal:

```powershell
docker compose exec db psql -U dos -d dos -c "BEGIN; LOCK TABLE jobs; SELECT pg_sleep(6); COMMIT;"
```

Send a `POST /jobs` from a second terminal (it hangs on the lock), then press Ctrl+C in the API terminal. The request still gets its `201`.

## Check yourself

1. Why can't `Shutdown` use `sigCtx`?
2. What would happen with an unbuffered `serverErr`, if the server failed just after the signal arrived?
3. Why is the database closed last?
4. What happens to a request that takes 15 seconds?

---

# M10: Docker, tests, CI

Three separate parts. The tests need no Docker knowledge, so you can start with either.

## Part A: Docker

### `Dockerfile`

```dockerfile
# One file, two images:
#   docker build --target api    -t dos-api .
#   docker build --target worker -t dos-worker .

# ---------- stage 1: compile (big image with the Go toolchain, thrown away afterwards) ----------
FROM golang:1.27-alpine AS build
WORKDIR /src

# dependencies first: this layer is reused from cache until go.mod/go.sum change
COPY go.mod go.sum ./
RUN go mod download

COPY cmd ./cmd
COPY internal ./internal

# CGO_ENABLED=0 -> static binaries that need no C library, so they run on an almost empty image
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/ ./cmd/api ./cmd/worker

# ---------- stage 2: run (only the binary; no shell, no package manager, non-root user) ----------
FROM gcr.io/distroless/static-debian12:nonroot AS api
COPY --from=build /out/api /api
EXPOSE 8080
ENTRYPOINT ["/api"]

FROM gcr.io/distroless/static-debian12:nonroot AS worker
COPY --from=build /out/worker /worker
ENTRYPOINT ["/worker"]
```

**Multi-stage build:** the first stage has the whole Go toolchain. The final images start from an almost empty base and copy in only the compiled binary, which makes them about 20 MB.

**`COPY go.mod go.sum` before the code:** Docker caches each step. As long as these two files are unchanged, `go mod download` is skipped, even when your code has changed.

**`CGO_ENABLED=0`** produces a binary that doesn't need the system's C library. The distroless base doesn't have one.

**`-trimpath -ldflags="-s -w"`** removes local file paths and debug data. The binary gets smaller.

**Two targets in one file:** `FROM ... AS api` and `FROM ... AS worker` share the same build stage.

**`:nonroot`** runs the program as a normal user, so a bug in it has less power inside the container.

**`ENTRYPOINT ["/api"]`** in this list form starts the program directly, without a shell. That's how it receives SIGTERM itself, which M9 depends on.

### `.dockerignore`

```text
# allow-list: ignore everything, then add back only what the Dockerfile needs
# (so .env, .git etc. can never end up in an image)
*
!go.mod
!go.sum
!cmd
!internal
```

`*` ignores everything and `!` adds something back. With an allow-list, a secret file you create later is excluded automatically.

### `docker-compose.yml`

```diff
@@ -10,11 +10,46 @@ services:
       - "5433:5432"
     volumes:
       - dos-pgdata:/var/lib/postgresql/data
+      # M10: Postgres runs these files in name order, but ONLY when the volume is empty (first start)
+      - ./migrations:/docker-entrypoint-initdb.d:ro
     healthcheck:
-      test: ["CMD-SHELL", "pg_isready -U dos -d dos"]
+      # M10: -h 127.0.0.1 because during first-start migrations Postgres only answers on its
+      # local socket; without it "healthy" would be reported before the jobs table exists
+      test: ["CMD-SHELL", "pg_isready -h 127.0.0.1 -U dos -d dos"]
       interval: 5s
       timeout: 3s
       retries: 5
+    restart: unless-stopped # M10
+
+  # M10
+  api:
+    build:
+      context: .
+      target: api
+    environment:
+      # inside the Compose network the host is the service name "db", on Postgres' own port
+      DATABASE_URL: postgres://dos:dos@db:5432/dos?sslmode=disable
+    ports:
+      - "8080:8080"
+    depends_on:
+      db:
+        condition: service_healthy
+    stop_grace_period: 15s # longer than the API's own 10s shutdown limit
+    restart: unless-stopped
+
+  # M10: no container_name or ports, so it can be scaled: docker compose up -d --scale worker=3
+  worker:
+    build:
+      context: .
+      target: worker
+    environment:
+      DATABASE_URL: postgres://dos:dos@db:5432/dos?sslmode=disable
+      WORKERS: "4"
+    depends_on:
+      db:
+        condition: service_healthy
+    stop_grace_period: 15s
+    restart: unless-stopped
 
 volumes:
   dos-pgdata:
\ No newline at end of file
```

**`/docker-entrypoint-initdb.d`:** the Postgres image runs every `.sql` file in this folder in name order, which is why the files are numbered. It does this **only when the data volume is empty**. A later migration 003 must be applied by hand to an existing volume.

**`-h 127.0.0.1` in the health check:** on first start, Postgres runs a temporary server for the migrations that answers only on its local socket. The old check used that socket, so it could report "healthy" before the `jobs` table existed.

**`@db:5432` and not `@localhost:5433`:** inside a container, `localhost` means the container itself. Compose makes each service reachable by its name. 5433 only exists on your PC.

**`depends_on` with `condition: service_healthy`** waits for the health check. Without the condition it would only wait for the container to start.

**`stop_grace_period: 15s`:** Docker sends SIGTERM, waits this long, and then kills. The default is 10s, which is exactly the API's own limit, so it could be killed just before it finishes.

**No `container_name` on the worker:** names must be unique, so a fixed name would prevent `--scale worker=3`.

## Part B: tests

### How they're organised

| File | Tests | Needs Postgres |
|---|---|---|
| `internal/worker/errors_test.go` | Permanent errors | no |
| `internal/worker/pool_test.go` | Backoff, retry decisions, `process`, heartbeat | no |
| `internal/api/handlers_test.go` | HTTP status codes and validation | no |
| `internal/store/store_integration_test.go` | The SQL | yes |

```bash
go test ./...                                  # unit tests
docker compose up -d db
go test -tags integration ./internal/store     # integration tests
```

**Fakes:** this is where the consumer-defined interfaces pay off. `NewPool` and `NewHandler` accept anything with the right methods, so a test can pass in a small struct that only remembers what was called.

**Table-driven tests:** a slice of cases and one loop. Adding a case is one line. `t.Run` gives each case its own name in the output.

### `internal/worker/errors_test.go`

```go
package worker

import (
	"errors"
	"fmt"
	"testing"
)

func TestPermanent(t *testing.T) {
	base := errors.New("boom")

	tests := []struct {
		name string
		err  error
		want bool
	}{
		{"nil", nil, false},
		{"plain error", base, false},
		{"permanent", Permanent(base), true},
		{"permanent wrapped again", fmt.Errorf("handler: %w", Permanent(base)), true},
		{"Permanent(nil) stays nil", Permanent(nil), false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := IsPermanent(tt.err); got != tt.want {
				t.Errorf("IsPermanent(%v) = %v, want %v", tt.err, got, tt.want)
			}
		})
	}

	// the original error must still be visible through the wrapper
	if p := Permanent(base); !errors.Is(p, base) || p.Error() != "boom" {
		t.Errorf("Permanent hides the original error: %v", p)
	}
}
```

The important case is "permanent wrapped again". It proves that `IsPermanent` uses `errors.As` and looks through wrapped errors.

### `internal/worker/pool_test.go`

```go
package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ojaswit10/dos/internal/job"
	"github.com/ojaswit10/dos/internal/store"
)

// fakeStore records what the pool asked for, so no Postgres is needed.
type fakeStore struct {
	mu           sync.Mutex // the heartbeat goroutine and the test both use it
	calls        []string   // e.g. "complete 1 w1"
	lastMsg      string
	lastDelay    time.Duration
	heartbeats   int
	heartbeatErr error
}

func (f *fakeStore) record(action string, id int64, workerID string) {
	f.calls = append(f.calls, fmt.Sprintf("%s %d %s", action, id, workerID))
}

func (f *fakeStore) ClaimJob(ctx context.Context, workerID string) (job.Job, error) {
	return job.Job{}, store.ErrNoJobs
}

func (f *fakeStore) CompleteJob(ctx context.Context, id int64, workerID string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.record("complete", id, workerID)
	return ctx.Err()
}

func (f *fakeStore) RetryJob(ctx context.Context, id int64, workerID string, errMsg string, delay time.Duration) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.record("retry", id, workerID)
	f.lastMsg, f.lastDelay = errMsg, delay
	return nil
}

func (f *fakeStore) FailJob(ctx context.Context, id int64, workerID string, errMsg string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.record("fail", id, workerID)
	f.lastMsg = errMsg
	return nil
}

func (f *fakeStore) Heartbeat(ctx context.Context, id int64, workerID string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.heartbeats++
	return f.heartbeatErr
}

func (f *fakeStore) ReapStaleJobs(ctx context.Context, staleAfter time.Duration) ([]job.Job, error) {
	return nil, nil
}

// wantCalls checks the exact list of results written to the store.
func (f *fakeStore) wantCalls(t *testing.T, want ...string) {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	if strings.Join(f.calls, ", ") != strings.Join(want, ", ") {
		t.Errorf("store calls = %q, want %q", f.calls, want)
	}
}

func testJob(attempts, maxAttempts int) job.Job {
	return job.Job{ID: 1, Type: "test", Attempts: attempts, MaxAttempts: maxAttempts, TimeoutSeconds: 30}
}

func TestBackoff(t *testing.T) {
	tests := []struct {
		attempt int
		max     time.Duration // the jittered delay must be between max/2 and max
	}{
		{-1, time.Second}, // nonsense input is treated as attempt 1
		{0, time.Second},
		{1, time.Second},
		{2, 2 * time.Second},
		{3, 4 * time.Second},
		{9, 256 * time.Second},
		{10, 5 * time.Minute}, // 512s -> capped
		{20, 5 * time.Minute},
		{1000, 5 * time.Minute}, // would overflow the shift without the guard
	}
	for _, tt := range tests {
		for range 1000 { // random, so try many times
			if d := backoff(tt.attempt); d < tt.max/2 || d > tt.max {
				t.Fatalf("backoff(%d) = %v, want between %v and %v", tt.attempt, d, tt.max/2, tt.max)
			}
		}
	}
}

func TestHandleFailure(t *testing.T) {
	temp := errors.New("temporary")

	tests := []struct {
		name string
		job  job.Job
		err  error
		want string
	}{
		{"temporary error, attempts left", testJob(1, 3), temp, "retry 1 w1"},
		{"temporary error, last attempt", testJob(3, 3), temp, "fail 1 w1"},
		{"permanent error on first attempt", testJob(1, 3), Permanent(temp), "fail 1 w1"},
		{"only one attempt allowed", testJob(1, 1), temp, "fail 1 w1"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := &fakeStore{}
			NewPool(f, 1, "test").handleFailure("w1", tt.job, tt.err)

			f.wantCalls(t, tt.want)
			if f.lastMsg != "temporary" {
				t.Errorf("saved error = %q, want %q", f.lastMsg, "temporary")
			}
			if strings.HasPrefix(tt.want, "retry") && f.lastDelay < 500*time.Millisecond {
				t.Errorf("retry delay = %v, want at least 500ms", f.lastDelay)
			}
		})
	}
}

func TestProcess(t *testing.T) {
	t.Run("success completes the job", func(t *testing.T) {
		f := &fakeStore{}
		p := NewPool(f, 1, "test")
		p.Register("test", func(context.Context, json.RawMessage) error { return nil })
		p.process(context.Background(), "w1", testJob(1, 3))
		f.wantCalls(t, "complete 1 w1")
	})

	t.Run("unknown type is dead at once", func(t *testing.T) {
		f := &fakeStore{}
		NewPool(f, 1, "test").process(context.Background(), "w1", testJob(1, 3))
		f.wantCalls(t, "fail 1 w1")
	})

	t.Run("timeout is retried", func(t *testing.T) {
		f := &fakeStore{}
		p := NewPool(f, 1, "test")
		p.Register("test", func(ctx context.Context, _ json.RawMessage) error {
			<-ctx.Done()
			return ctx.Err()
		})
		j := testJob(1, 3)
		j.TimeoutSeconds = 1
		p.process(context.Background(), "w1", j)
		f.wantCalls(t, "retry 1 w1")
		if f.lastMsg != "timed out after 1s" {
			t.Errorf("saved error = %q", f.lastMsg)
		}
	})

	t.Run("interrupted by shutdown writes nothing (the reaper requeues it)", func(t *testing.T) {
		f := &fakeStore{}
		p := NewPool(f, 1, "test")
		ctx, shutdown := context.WithCancel(context.Background())
		p.Register("test", func(ctx context.Context, _ json.RawMessage) error {
			shutdown()
			<-ctx.Done()
			return ctx.Err()
		})
		p.process(ctx, "w1", testJob(1, 3))
		f.wantCalls(t)
	})

	t.Run("job that finishes during shutdown is still saved", func(t *testing.T) {
		f := &fakeStore{}
		p := NewPool(f, 1, "test")
		ctx, shutdown := context.WithCancel(context.Background())
		p.Register("test", func(context.Context, json.RawMessage) error {
			shutdown()
			return nil
		})
		p.process(ctx, "w1", testJob(1, 3))
		f.wantCalls(t, "complete 1 w1")
	})
}

func TestHeartbeat(t *testing.T) {
	t.Run("beats while the handler runs, stops after", func(t *testing.T) {
		f := &fakeStore{}
		p := NewPool(f, 1, "test")
		p.HeartbeatInterval = 5 * time.Millisecond

		_, cancel := context.WithCancel(context.Background())
		defer cancel()
		stop := p.startHeartbeat("w1", 1, cancel)
		deadline := time.Now().Add(5 * time.Second)
		for {
			f.mu.Lock()
			n := f.heartbeats
			f.mu.Unlock()
			if n >= 3 {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("only %d heartbeats", n)
			}
			time.Sleep(time.Millisecond)
		}
		stop() // waits for the goroutine, so reading without the lock is safe now

		before := f.heartbeats
		time.Sleep(30 * time.Millisecond)
		if f.heartbeats != before {
			t.Error("heartbeat still running after stop")
		}
	})

	t.Run("losing the job cancels the handler", func(t *testing.T) {
		f := &fakeStore{heartbeatErr: fmt.Errorf("heartbeat: %w", store.ErrLockLost)}
		p := NewPool(f, 1, "test")
		p.HeartbeatInterval = 5 * time.Millisecond

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		stop := p.startHeartbeat("w1", 1, cancel)
		defer stop()
		select {
		case <-ctx.Done():
		case <-time.After(5 * time.Second):
			t.Fatal("handler context was not cancelled")
		}
	})
}

// Two processes started with the same WORKER_NAME must not share worker IDs.
func TestPoolNamesAreUnique(t *testing.T) {
	a, b := NewPool(&fakeStore{}, 1, "worker"), NewPool(&fakeStore{}, 1, "worker")
	if a.name == b.name {
		t.Errorf("both pools are named %q", a.name)
	}
}
```

- The test files use `package worker`, not `package worker_test`. That gives them access to private functions such as `backoff` and `handleFailure`.
- `fakeStore` has a mutex because the heartbeat goroutine and the test both use it.
- `CompleteJob` in the fake returns `ctx.Err()`.
- `TestBackoff` checks a range, because jitter makes the result random. It runs 1000 times per attempt to make a bad value likely to show up.
- `for range 1000` is the short loop form from Go 1.22.
- "interrupted by shutdown writes nothing" checks the M6 decision that the M8 reaper relies on.
- `TestHeartbeat` waits in a loop with a deadline. A fixed sleep would be either slow or unreliable on a busy machine.
- `t.Helper()` makes a failure point to the line in the test, not to the line inside the helper.

### `internal/api/handlers_test.go`

```go
package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/ojaswit10/dos/internal/job"
	"github.com/ojaswit10/dos/internal/store"
)

// fakeStore stands in for Postgres: it remembers the params and returns err if set.
type fakeStore struct {
	created *store.CreateJobParams // nil = CreateJob was never called
	err     error
}

func (f *fakeStore) CreateJob(ctx context.Context, p store.CreateJobParams) (job.Job, error) {
	f.created = &p
	return job.Job{ID: 7, Type: p.Type, Payload: p.Payload, Status: job.StatusQueued}, f.err
}

func (f *fakeStore) GetJob(ctx context.Context, id int64) (job.Job, error) {
	return job.Job{ID: id, Type: "email", Payload: json.RawMessage(`{}`), Status: job.StatusDone}, f.err
}

// do sends one request through the real router and returns the recorded response.
func do(f *fakeStore, method, path, body string) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	NewHandler(f).Routes().ServeHTTP(rec, httptest.NewRequest(method, path, strings.NewReader(body)))
	return rec
}

func TestHealth(t *testing.T) {
	if rec := do(&fakeStore{}, "GET", "/health", ""); rec.Code != http.StatusOK {
		t.Errorf("status = %d, want 200", rec.Code)
	}
}

func TestCreateJob(t *testing.T) {
	tests := []struct {
		name, body        string
		payload           string
		attempts, timeout int
	}{
		{"defaults", `{"type":"email"}`, `{}`, 3, 30},
		{"all fields", `{"type":"email","payload":{"to":"a@b.com"},"max_attempts":10,"timeout_seconds":3600}`, `{"to":"a@b.com"}`, 10, 3600},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := &fakeStore{}
			rec := do(f, "POST", "/jobs", tt.body)
			if rec.Code != http.StatusCreated {
				t.Fatalf("status = %d, want 201, body %s", rec.Code, rec.Body)
			}
			p := f.created
			if p.Type != "email" || string(p.Payload) != tt.payload || p.MaxAttempts != tt.attempts || p.TimeoutSeconds != tt.timeout {
				t.Errorf("store got %+v (payload %s)", *p, p.Payload)
			}
			var got job.Job
			if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil || got.ID != 7 || got.Status != job.StatusQueued {
				t.Errorf("response = %+v, err %v", got, err)
			}
		})
	}
}

func TestCreateJobRejectsBadInput(t *testing.T) {
	tests := []struct{ name, body string }{
		{"empty body", ``},
		{"broken JSON", `{"type":`},
		{"missing type", `{"payload":{}}`},
		{"client sets status", `{"type":"email","status":"done"}`},
		{"wrong field type", `{"type":5}`},
		{"max_attempts negative", `{"type":"email","max_attempts":-1}`},
		{"max_attempts too big", `{"type":"email","max_attempts":11}`},
		{"timeout negative", `{"type":"email","timeout_seconds":-1}`},
		{"timeout too big", `{"type":"email","timeout_seconds":3601}`},
		{"body over 1 MB", `{"type":"` + strings.Repeat("a", 1<<20) + `"}`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := &fakeStore{}
			if rec := do(f, "POST", "/jobs", tt.body); rec.Code != http.StatusBadRequest {
				t.Errorf("status = %d, want 400, body %s", rec.Code, rec.Body)
			}
			if f.created != nil {
				t.Error("invalid job reached the store")
			}
		})
	}
}

func TestGetJob(t *testing.T) {
	tests := []struct {
		name, path string
		storeErr   error
		want       int
	}{
		{"found", "/jobs/7", nil, http.StatusOK},
		{"not found", "/jobs/7", store.ErrNotFound, http.StatusNotFound},
		{"not a number", "/jobs/abc", nil, http.StatusBadRequest},
		{"zero", "/jobs/0", nil, http.StatusBadRequest},
		{"db error", "/jobs/7", errors.New("db down"), http.StatusInternalServerError},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if rec := do(&fakeStore{err: tt.storeErr}, "GET", tt.path, ""); rec.Code != tt.want {
				t.Errorf("status = %d, want %d, body %s", rec.Code, tt.want, rec.Body)
			}
		})
	}
}

// Database details belong in our log, never in the client's response.
func TestStoreErrorIsNotLeaked(t *testing.T) {
	f := &fakeStore{err: errors.New("password=secret")}
	rec := do(f, "POST", "/jobs", `{"type":"email"}`)
	if rec.Code != http.StatusInternalServerError || strings.Contains(rec.Body.String(), "secret") {
		t.Errorf("status = %d, body %s", rec.Code, rec.Body)
	}
}
```

- `httptest.NewRecorder` is a fake response. No port is opened.
- Requests go through `Routes()`, so the URL patterns are tested as well.
- `created` is a pointer, so `nil` can mean "CreateJob was never called". The bad-input test uses that to prove that invalid jobs never reach the store.
- `TestStoreErrorIsNotLeaked` checks that the client gets a generic message and not the database error.

### `internal/store/store_integration_test.go`

```go
//go:build integration

// These tests need a real Postgres, so they only run when asked for:
//
//	docker compose up -d db
//	go test -tags integration ./internal/store
//
// Every test gets its own temporary schema (a private namespace with its own jobs
// table) that is dropped afterwards, so your real jobs are never touched.
package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/url"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/ojaswit10/dos/internal/job"
)

func newTestStore(t *testing.T) *Store {
	t.Helper()
	ctx := context.Background()

	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		dsn = "postgres://dos:dos@localhost:5433/dos?sslmode=disable"
	}

	admin, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("connect (is Postgres running?): %v", err)
	}
	schema := fmt.Sprintf("test_%016x", rand.Uint64())
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatalf("create schema: %v", err)
	}
	t.Cleanup(func() {
		if _, err := admin.Exec(ctx, "DROP SCHEMA "+schema+" CASCADE"); err != nil {
			t.Errorf("drop schema: %v", err)
		}
		admin.Close(ctx)
	})

	// search_path makes "jobs" mean "<schema>.jobs" on every connection of this pool
	u, err := url.Parse(dsn)
	if err != nil {
		t.Fatalf("parse DATABASE_URL: %v", err)
	}
	q := u.Query()
	q.Set("search_path", schema)
	u.RawQuery = q.Encode()

	s, err := New(ctx, u.String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close) // cleanups run last-in first-out: pool closes, then the schema is dropped

	files, err := filepath.Glob("../../migrations/*.sql") // sorted by name
	if err != nil || len(files) == 0 {
		t.Fatalf("no migrations found: %v", err)
	}
	for _, f := range files {
		sql, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		// simple protocol: allows several statements in one Exec
		if _, err := s.pool.Exec(ctx, string(sql), pgx.QueryExecModeSimpleProtocol); err != nil {
			t.Fatalf("migration %s: %v", f, err)
		}
	}
	return s
}

func mustCreate(t *testing.T, s *Store, maxAttempts int) job.Job {
	t.Helper()
	j, err := s.CreateJob(context.Background(), CreateJobParams{
		Type: "test", Payload: json.RawMessage(`{"n": 1}`), MaxAttempts: maxAttempts, TimeoutSeconds: 30,
	})
	if err != nil {
		t.Fatal(err)
	}
	return j
}

func mustClaim(t *testing.T, s *Store, workerID string) job.Job {
	t.Helper()
	j, err := s.ClaimJob(context.Background(), workerID)
	if err != nil {
		t.Fatal(err)
	}
	return j
}

func mustGet(t *testing.T, s *Store, id int64) job.Job {
	t.Helper()
	j, err := s.GetJob(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	return j
}

// loseWorker makes a running job look like its worker crashed a minute ago.
func loseWorker(t *testing.T, s *Store, id int64) {
	t.Helper()
	_, err := s.pool.Exec(context.Background(),
		`UPDATE jobs SET heartbeat_at = now() - interval '1 minute' WHERE id = $1`, id)
	if err != nil {
		t.Fatal(err)
	}
}

func TestCreateClaimComplete(t *testing.T) {
	t.Parallel()
	s, ctx := newTestStore(t), context.Background()

	if _, err := s.ClaimJob(ctx, "A"); !errors.Is(err, ErrNoJobs) {
		t.Errorf("claim on empty queue: err = %v, want ErrNoJobs", err)
	}
	if _, err := s.GetJob(ctx, 1); !errors.Is(err, ErrNotFound) {
		t.Errorf("get missing job: err = %v, want ErrNotFound", err)
	}

	created := mustCreate(t, s, 3)
	if created.Status != job.StatusQueued || created.Attempts != 0 {
		t.Errorf("new job = %+v", created)
	}

	j := mustClaim(t, s, "A")
	if j.ID != created.ID || j.Status != job.StatusRunning || j.Attempts != 1 ||
		j.LockedBy == nil || *j.LockedBy != "A" || j.HeartbeatAt == nil {
		t.Errorf("claimed job = %+v", j)
	}

	if err := s.CompleteJob(ctx, j.ID, "A"); err != nil {
		t.Fatal(err)
	}
	if j = mustGet(t, s, j.ID); j.Status != job.StatusDone || j.LockedBy != nil || j.HeartbeatAt != nil {
		t.Errorf("completed job = %+v", j)
	}
}

func TestConcurrentClaimersNeverShareAJob(t *testing.T) {
	t.Parallel()
	s := newTestStore(t)

	const jobs, claimers = 200, 10
	for range jobs {
		mustCreate(t, s, 3)
	}

	var (
		mu      sync.Mutex
		claimed = map[int64]int{} // job id -> how many times it was claimed
		wg      sync.WaitGroup
	)
	for i := range claimers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				j, err := s.ClaimJob(context.Background(), fmt.Sprintf("w%d", i))
				if errors.Is(err, ErrNoJobs) {
					return
				}
				if err != nil {
					t.Error(err)
					return
				}
				mu.Lock()
				claimed[j.ID]++
				mu.Unlock()
			}
		}()
	}
	wg.Wait()

	if len(claimed) != jobs {
		t.Errorf("%d different jobs claimed, want %d", len(claimed), jobs)
	}
	for id, n := range claimed {
		if n != 1 {
			t.Errorf("job %d was claimed %d times", id, n)
		}
	}
}

func TestRetrySchedulesInTheFuture(t *testing.T) {
	t.Parallel()
	s, ctx := newTestStore(t), context.Background()

	mustCreate(t, s, 3)
	j := mustClaim(t, s, "A")
	if err := s.RetryJob(ctx, j.ID, "A", "try again", time.Hour); err != nil {
		t.Fatal(err)
	}

	j = mustGet(t, s, j.ID)
	// compare two database timestamps, so a clock difference with this machine doesn't matter
	if delay := j.RunAt.Sub(j.UpdatedAt); delay != time.Hour {
		t.Errorf("run_at is %v after the retry, want 1h", delay)
	}
	if j.Status != job.StatusQueued || j.LockedBy != nil || j.LastError == nil || *j.LastError != "try again" {
		t.Errorf("retried job = %+v", j)
	}
	if _, err := s.ClaimJob(ctx, "A"); !errors.Is(err, ErrNoJobs) {
		t.Errorf("job is claimable before run_at: err = %v", err)
	}
}

func TestReapStaleJobs(t *testing.T) {
	t.Parallel()
	s, ctx := newTestStore(t), context.Background()

	for _, maxAttempts := range []int{3, 1, 3} {
		mustCreate(t, s, maxAttempts)
	}
	retryable, lastChance, healthy := mustClaim(t, s, "A"), mustClaim(t, s, "A"), mustClaim(t, s, "B")
	for _, j := range []job.Job{retryable, lastChance, healthy} {
		loseWorker(t, s, j.ID)
	}
	if err := s.Heartbeat(ctx, healthy.ID, "B"); err != nil { // B was only slow: a heartbeat saves its job
		t.Fatal(err)
	}

	reaped, err := s.ReapStaleJobs(ctx, 30*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if len(reaped) != 2 {
		t.Errorf("reaped %d jobs, want 2", len(reaped))
	}
	want := map[int64]job.Status{
		retryable.ID:  job.StatusQueued,
		lastChance.ID: job.StatusDead,
		healthy.ID:    job.StatusRunning,
	}
	for id, status := range want {
		if got := mustGet(t, s, id).Status; got != status {
			t.Errorf("job %d is %s, want %s", id, got, status)
		}
	}
}

// After the reaper gave a job to worker B, the old worker A must not change it.
func TestOldWorkerCannotOverwrite(t *testing.T) {
	t.Parallel()
	s, ctx := newTestStore(t), context.Background()

	mustCreate(t, s, 3)
	id := mustClaim(t, s, "A").ID
	loseWorker(t, s, id)
	if _, err := s.ReapStaleJobs(ctx, 30*time.Second); err != nil {
		t.Fatal(err)
	}
	mustClaim(t, s, "B")

	for name, err := range map[string]error{
		"complete":  s.CompleteJob(ctx, id, "A"),
		"retry":     s.RetryJob(ctx, id, "A", "x", 0),
		"fail":      s.FailJob(ctx, id, "A", "x"),
		"heartbeat": s.Heartbeat(ctx, id, "A"),
	} {
		if !errors.Is(err, ErrLockLost) {
			t.Errorf("%s by old worker: err = %v, want ErrLockLost", name, err)
		}
	}
	if err := s.FailJob(ctx, id, "B", "boom"); err != nil {
		t.Errorf("current owner could not write: %v", err)
	}
	if j := mustGet(t, s, id); j.Status != job.StatusDead || *j.LastError != "boom" {
		t.Errorf("job = %+v", j)
	}
}
```

- `//go:build integration` on the first line hides the file from a normal `go test ./...`, so that command works without a database.
- **A schema per test:** a Postgres schema is a namespace for tables. Each test creates its own with a random name, runs the real migrations in it, and drops it at the end. Your own jobs are never touched, and tests can run at the same time (`t.Parallel()`).
- **`search_path`** tells Postgres which schema the plain name `jobs` refers to. It's part of the connection string, so it applies to every connection in the pool.
- **`t.Cleanup`** runs in reverse order: the pool closes first, then the schema is dropped.
- **`QueryExecModeSimpleProtocol`:** pgx normally allows one statement per `Exec`. Migration 001 has three.
- **`loseWorker`** moves `heartbeat_at` one minute back, so the test doesn't have to wait 30 real seconds.
- **`TestConcurrentClaimersNeverShareAJob`** is the test for the core promise of the project. Ten goroutines claim 200 jobs, and every job must be claimed exactly once.
- **`TestOldWorkerCannotOverwrite`** is the "worker A wakes up" story from M8.

## Part C: `.github/workflows/ci.yml`

```yaml
name: CI

on:
  push:
    branches: [main]
  pull_request:

permissions:
  contents: read

jobs:
  unit:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v7
      - uses: actions/setup-go@v7
        with:
          go-version-file: go.mod
      - name: gofmt
        run: |
          files=$(gofmt -l .)
          if [ -n "$files" ]; then
            echo "not formatted:"
            echo "$files"
            exit 1
          fi
      - name: vet
        run: |
          go vet ./...
          go vet -tags integration ./...
      - name: unit tests
        run: go test -race ./...

  integration:
    runs-on: ubuntu-latest
    services:
      postgres:
        image: postgres:17-alpine
        env:
          POSTGRES_USER: dos
          POSTGRES_PASSWORD: dos
          POSTGRES_DB: dos
        ports:
          - 5433:5432
        options: >-
          --health-cmd "pg_isready -h 127.0.0.1 -U dos -d dos"
          --health-interval 2s
          --health-timeout 3s
          --health-retries 15
    env:
      DATABASE_URL: postgres://dos:dos@localhost:5433/dos?sslmode=disable
    steps:
      - uses: actions/checkout@v7
      - uses: actions/setup-go@v7
        with:
          go-version-file: go.mod
      - name: integration tests
        run: go test -race -tags integration ./internal/store
```

- It runs on pull requests and on pushes to `main`. Pushing another branch alone doesn't start it.
- The two jobs run at the same time on separate machines.
- `gofmt -l` prints unformatted files but always reports success, so the script has to check the output itself.
- `go vet -tags integration` is needed because a normal `go vet` skips the integration test file.
- `-race` turns on the race detector, which finds goroutines using the same memory without a lock.
- `services: postgres` starts a real database next to the job. The `options` make GitHub wait until it's healthy.
- `permissions: contents: read` gives the workflow read access only.

## Check yourself

1. Why are `go.mod` and `go.sum` copied before the code?
2. You add `003_something.sql`, and your volume already exists. What happens on `docker compose up`?
3. Why does the worker connect to `db:5432` in Compose, but to `localhost:5433` with `go run`?
4. Remove `SKIP LOCKED` from `ClaimJob` and run the integration tests. Do they still pass? Why? (Hint: what does `FOR UPDATE` alone do, and what does it cost?)
5. Remove `AND locked_by = $2` from `CompleteJob`, and `workerID` from its `Exec` call. Which test fails?

---

# Summary of files

```text
 .dockerignore                            |   7 +
 .github/workflows/ci.yml                 |  58 +++++++
 Dockerfile                               |  27 +++
 README.md                                |  78 ++++++---
 cmd/api/main.go                          |  40 ++++-
 cmd/worker/main.go                       |  24 +++
 docker-compose.yml                       |  37 +++-
 internal/api/handlers_test.go            | 126 ++++++++++++++
 internal/store/queue.go                  |  83 +++++++--
 internal/store/store_integration_test.go | 286 +++++++++++++++++++++++++++++++
 internal/worker/errors_test.go           |  35 ++++
 internal/worker/pool.go                  | 110 +++++++++++-
 internal/worker/pool_test.go             | 248 +++++++++++++++++++++++++++
 testdata/crash.json                      |   1 +
 testdata/crash.ps1                       |  56 ++++++
 15 files changed, 1169 insertions(+), 47 deletions(-)
```

The README changes aren't shown in this guide. See them with `git diff 45824b8 b1ea97f -- README.md`.
