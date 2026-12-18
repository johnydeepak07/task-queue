# task-queue

[![CI](https://github.com/johnydeepak07/task-queue/actions/workflows/ci.yml/badge.svg)](https://github.com/johnydeepak07/task-queue/actions/workflows/ci.yml)

Distributed task queue on Redis Streams with work-stealing workers, retry and dead-letter handling, and Prometheus observability.

- **Live API:** <!-- TODO: https://YOUR-API.onrender.com (append /docs and /metrics) --> _not deployed yet_
- **Live dashboard:** <!-- TODO: https://YOUR-DASHBOARD.vercel.app --> _not deployed yet_

> The API runs on Render's free tier, which sleeps after 15 minutes idle. The first request after that takes ~50 seconds while it wakes — the link isn't broken.

<!-- TODO: record with QuickTime (API + two workers + dashboard, click a burst button), convert at ezgif.com, save as outputs/demo.gif, then uncomment:
![Demo](outputs/demo.gif)
-->

![Dashboard draining a 40-task IO burst](outputs/dashboard.png)

## Architecture

```mermaid
flowchart LR
    P[Producers / Dashboard] -->|POST /tasks| API[FastAPI]
    API -->|XADD| CPU[(tasks:cpu)]
    API -->|XADD| IO[(tasks:io)]
    API -->|XADD| ML[(tasks:ml)]

    subgraph R["Redis Streams · consumer group: workers"]
        CPU
        IO
        ML
        DLQ[(tasks:dead_letter)]
    end

    CPU -->|XREADGROUP| W1[Worker · primary cpu]
    IO  -->|XREADGROUP| W2[Worker · primary io]
    ML  -.->|steal when own lane is empty| W1
    ML  -.->|steal| W2
    W1 -->|XACK + XDEL| CPU
    W1 -->|retries exhausted| DLQ

    API -->|GET /queue/stats every 2s| D[React dashboard]
    W1 -->|:8001/metrics| PR[Prometheus]
    API -->|/metrics| PR
```

**Work-stealing over static assignment.** Each worker has a primary lane. Every loop it tries its own lane first, then the other lanes ordered by current depth, deepest first. Round-robin starves fast lanes while slow ones back up; work-stealing lets idle workers converge on whatever is congested. The cost is one `XLEN` per lane per loop — O(1) in Redis.

**Every task is acknowledged explicitly.** A worker that crashes mid-task leaves its message in the stream's Pending Entries List. Every 50 loops each worker runs `XAUTOCLAIM` with a 30-second idle threshold and finishes anything abandoned. Nothing is lost silently; at worst a task is delayed by the timeout.

**Failures retry, then dead-letter.** A failed task is re-enqueued as a new message with `retries + 1` after exponential backoff (1s, 2s, 4s, capped at 8s). After 3 retries it goes to `tasks:dead_letter` with the failure reason. The original message is acked either way, so exactly one live copy of each task exists.

**Acked messages are deleted.** `XACK` only clears the pending entry — the message stays in the stream and `XLEN` would never fall. The queue deletes each message as it's acked so stream length is an honest backlog count for the dashboard, the benchmark, and the stealing order.

## Benchmarks

Measured with `python -m benchmarks.load_test --workers 1 2 4`, which spawns the workers itself, submits the batch, and polls until every lane is empty. Single runs on an Apple M3 (8 cores, 8 GB), Redis 8 local; Redis, the benchmark, and all workers share the machine.

**CPU lane — 5,000 × `sort_numbers` (n=5000, ~1 ms of work each)**

| Workers | Tasks/sec | Drain time | Speedup |
|---|---|---|---|
| 1 | 1,126 | 4.44s | 1.00× |
| 2 | 2,897 | 1.73s | 2.57× |
| 4 | 4,081 | 1.23s | 3.62× |

**IO lane — 200 × `simulated_io` (0.1 s sleep each)**

| Workers | Tasks/sec | Drain time | Speedup |
|---|---|---|---|
| 1 | 9.0 | 22.14s | 1.00× |
| 2 | 16.8 | 11.88s | 1.87× |
| 4 | 35.6 | 5.61s | 3.96× |

![Drain curves](outputs/throughput.png)

**Reading the numbers honestly:**

- **IO scales almost linearly** because workers spend their time sleeping, not competing. One worker tops out near 10 tasks/sec (one 0.1 s task at a time); the measured 9.0 means ~11 ms of per-task overhead — three `XLEN`s, an `XREADGROUP`, and an ack round trip.
- **CPU scales sub-linearly.** At ~1 ms of real work per task, those same Redis round trips are most of each task's cost, and four workers share eight cores with Redis and the benchmark itself.
- **The 1 → 2 worker jump (2.57×) is noise, not a real superlinear result.** These are single sub-five-second runs on a laptop. Rerun a few times before quoting a number.
- **The GIL is not what caps cross-worker scaling** — each worker is a separate process with its own interpreter. It would matter only if a single worker ran handlers on multiple threads.

What breaks first under load is Redis round trips: every loop issues three `XLEN`s plus an `XREADGROUP`, so worker count multiplies command volume. Fixes in order: cache lane depths for a few hundred milliseconds, claim with `COUNT > 1`, then shard lanes across Redis instances.

## Running locally

Prerequisite: Redis running (`brew install redis && brew services start redis`, then `redis-cli ping` → `PONG`).

```bash
python3.12 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

# API on :8000 — interactive docs at localhost:8000/docs
uvicorn api.main:app --reload

# Workers, one per terminal. Metrics on :8001, :8002, ... (auto-increments if taken)
PRIMARY_LANE=cpu WORKER_ID=cpu-1 python -m worker.worker
PRIMARY_LANE=io  WORKER_ID=io-1  python -m worker.worker

# Dashboard on :5173
cd dashboard && npm install && npm run dev
```

Generate load:

```bash
curl -X POST "localhost:8000/tasks/bulk?count=50" \
  -H "Content-Type: application/json" \
  -d '{"handler":"simulated_io","lane":"io","payload":{"seconds":0.2}}'
curl -s localhost:8000/queue/stats
```

### With Docker

```bash
docker compose up --build                  # Redis, API, 2 cpu + 1 io + 1 ml workers
docker compose up --scale worker-cpu=5     # horizontal scaling is a config value
```

### Tests

```bash
pytest tests/ -v
```

Tests use Redis database 15 so they never wipe your dev queue. If no Redis server is reachable they fall back to an in-memory `fakeredis`. CI runs them against a real Redis service container.

### Crash-recovery demo

```bash
# 1. Queue a long task
python -c "from taskqueue.streams import TaskQueue; from taskqueue.models import Task; \
TaskQueue().enqueue(Task(handler='simulated_io', lane='io', payload={'seconds': 30}))"

# 2. Start a worker, then kill it hard a few seconds in
PRIMARY_LANE=io WORKER_ID=doomed python -m worker.worker
pkill -9 -f worker.worker              # from another terminal

# 3. The task is stuck in the pending list
python -c "from taskqueue.streams import TaskQueue; print(TaskQueue().pending_counts())"

# 4. Start a fresh worker. After the 30 s claim timeout it reclaims and finishes the task.
PRIMARY_LANE=cpu WORKER_ID=rescuer python -m worker.worker
```

## API

| Method | Path | Purpose |
|---|---|---|
| `POST` | `/tasks` | Submit one task → `202 Accepted` |
| `POST` | `/tasks/bulk?count=N` | Submit N copies (max 1000) for load generation |
| `GET` | `/queue/stats` | Depths, pending, dead-letter count — one snapshot for the dashboard |
| `GET` | `/queue/dead-letter?limit=N` | Failed tasks with their failure reasons |
| `GET` | `/handlers` | Available task types |
| `GET` | `/metrics` | Prometheus exposition format |
| `GET` | `/health` | Pings Redis; `503` if unreachable |

Handlers: `sort_numbers`, `hash_rounds` (CPU), `simulated_io` (IO), `simulated_inference` (ML), `always_fails` (exercises retry and dead-letter).

## Metrics

| Metric | Type | Labels |
|---|---|---|
| `tasks_processed_total` | Counter | `lane`, `status` |
| `task_duration_seconds` | Histogram | `lane`, `handler` |
| `tasks_stolen_total` | Counter | `lane` |
| `tasks_reclaimed_total` | Counter | `lane` |
| `worker_idle_loops_total` | Counter | — |
| `queue_depth` | Gauge | `lane` |
| `pending_depth` | Gauge | `lane` |
| `dead_letter_depth` | Gauge | — |

Worker metrics are served by each worker on `METRICS_PORT` (default 8001); queue gauges are served by the API. Latency is a histogram because percentiles can't be recovered from a counter or a gauge — P99 needs the bucket distribution.

## Deployment

**Render (API, workers, Redis) — free:** Dashboard → New → Blueprint → select this repo. `render.yaml` creates a Key Value (Redis) instance with `noeviction` — the default policy would silently evict queued tasks under memory pressure — and the API web service, wired to the same `REDIS_URL`.

Render has no free background-worker plan, so in production the workers run as threads inside the API: setting `EMBEDDED_WORKERS=2` makes the API start two workers on startup (primary lanes `cpu` and `io`) and stop them cleanly on shutdown. The code path is the same `Worker` class; with more budget, drop the variable and run `python -m worker.worker` as a separate Background Worker service to scale workers independently of the API. Locally and in Docker the workers stay separate processes.

**Vercel (dashboard):** import the repo, set **Root Directory** to `dashboard`, and add `VITE_API_URL` = your Render API URL. Vite bakes it in at build time, so redeploy after changing it. Then set `ALLOWED_ORIGINS` on the Render API to your Vercel URL.

## Stack

Redis Streams (`XADD`, `XREADGROUP`, `XACK`, `XAUTOCLAIM`) · FastAPI · redis-py · prometheus-client · React + TypeScript + Recharts (Vite) · Docker Compose · GitHub Actions · pytest + httpx + fakeredis
