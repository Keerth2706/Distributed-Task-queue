# Distributed Task Queue and Job Scheduler

A job-processing backend built directly on Redis, without a queue library. An API accepts
jobs and returns at once; separate worker processes run them.

- Priorities (`high`, `normal`, `low`), first in first out within each
- Atomic claiming, so any number of workers can share one queue
- Retries with exponential backoff and jitter, a dead-letter queue and manual requeue
- Crash recovery with leases and heartbeats
- Delayed and timed jobs
- Status and result of every job over HTTP

## Architecture

```mermaid
flowchart LR
    Client -->|submit, check status| API[FastAPI]
    API --> Redis[(Redis)]
    Redis <-->|claim, heartbeat, report| W1[Worker 1]
    Redis <--> W2[Worker 2]
    Redis <--> W3[Worker N]
```

There is no separate scheduler process. Each time a worker asks for work, one script first
reclaims expired jobs, then moves due jobs to the pending queue, then claims the next one.

```
scheduled -> queued -> running -> succeeded
               ^          |-> retrying -> queued
               |          |-> dead -> (manual requeue) -> queued
               +----------+   (lease expired)
```

| Redis key | Type | Holds |
|---|---|---|
| `job:<id>` | hash | everything about one job |
| `queue:pending` | sorted set | ready jobs, scored by priority then arrival |
| `queue:delayed` | sorted set | scheduled and retrying jobs, scored by due time |
| `queue:running` | sorted set | claimed jobs, scored by lease expiry |
| `queue:dead` | sorted set | jobs out of attempts |

## Run

Needs Python 3.12 and Docker. From the project folder, in PowerShell:

```powershell
python -m venv .venv
.venv\Scripts\python -m pip install -r requirements.txt
docker compose up -d
```

API (terminal 1), then a worker (terminal 2, and as many more as you like):

```powershell
.venv\Scripts\python -m uvicorn taskqueue.api:app
```

```powershell
.venv\Scripts\python -m taskqueue.worker
```

Interactive API docs: http://localhost:8000/docs

## API

| Request | Does |
|---|---|
| `POST /jobs` | submit a job |
| `GET /jobs/{id}` | status, attempts, result or error |
| `GET /dead` | list dead jobs |
| `POST /jobs/{id}/requeue` | run a dead job again |

```json
{"task": "echo", "payload": {}, "priority": "high", "max_attempts": 3, "delay_seconds": 60}
```

Only `task` is required. Instead of `delay_seconds` you can give `run_at` with a time zone,
such as `2027-01-01T09:00:00+05:30`. Demo tasks: `echo`, `sleep`, `fail`, `flaky`.

## Design decisions and trade-offs

| Decision | Why | Cost |
|---|---|---|
| Redis as the central store | fast, sorted sets fit the queues, scripts give atomicity | single point of failure; limited by memory |
| Lua scripts for claiming and reporting | no other command can run between the steps | logic lives in two languages; would need changes for Redis Cluster |
| Workers poll every 0.1 s when idle | a script cannot block | about 40 ms typical pick-up delay, plus idle traffic |
| At-least-once execution | a lost job is worse than a repeated one | **tasks must be safe to repeat** |
| 15 s lease with heartbeats | dead workers are noticed quickly, long jobs are kept | a frozen worker can lose its job (its late result is rejected) |
| Retry every error | simple and predictable | a permanently bad job still uses all its attempts |
| Strict priority | urgent work always goes first | low-priority jobs can starve |

Lease length can be changed with the `LEASE_SECONDS` environment variable.

## Performance

Measured with `python -m benchmarks.load_test` on one laptop (Windows 11, 8 logical CPUs,
Python 3.12.4, Redis 7.4 in Docker Desktop, workers running on Windows). Ranges cover two runs.

| Workers | No-op jobs/s | 50 ms jobs/s | Share of ideal for 50 ms jobs |
|---|---|---|---|
| 1 | 101-109 | 16-17 | 80-85% |
| 2 | 206-218 | 33 | 83% |
| 4 | 361-378 | 65-67 | 81-84% |
| 8 | 490-513 | 119-130 | 74-81% |

- Pick-up latency with idle workers: median 40-43 ms, 95th percentile 81-85 ms.
- One API process accepted 195-202 submissions per second (20 concurrent clients).

**What limits it:** a Redis round trip from Windows into the container took about 3 ms,
against 0.2 ms measured inside the container, and each job needs about three round trips.
Running workers next to Redis should be noticeably faster, but that has not been measured.
These figures describe this setup, not the design's maximum.

## Tests

```powershell
.venv\Scripts\python -m pytest
```

Most tests use an in-memory stand-in for Redis and a fake clock. Two use the real server and
are skipped if it is not running: 10 workers draining 1,000 jobs with no job claimed twice,
and a worker process killed mid-job whose job another worker finishes.

## Known limitations

- No task timeout: a hung task keeps sending heartbeats and is never reclaimed.
- A worker exits if it loses its connection to Redis while claiming or reporting.
- Finished job records never expire, so memory grows.
- No cancelling, no recurring (cron) jobs, no authentication.
- Lease expiry uses the workers' clocks, which must roughly agree.
- Redis flushes to disk about once a second, so a Redis crash can lose the latest writes.
