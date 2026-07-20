# Distributed Task Scheduler

A production-style distributed job queue system built with Python, FastAPI, and PostgreSQL. Supports priority scheduling, DAG job dependencies, retry/backoff, crash recovery, and a real-time WebSocket dashboard.

**Live Demo:** https://distributed-task-scheduler-production.up.railway.app/dashboard

---

## Features

- **Priority Queue** — jobs claimed by workers in priority order using PostgreSQL row-level locking (`SELECT ... FOR UPDATE SKIP LOCKED`)
- **DAG Dependencies** — jobs can declare dependencies; a job only becomes eligible once all parents succeed
- **DFS Cycle Detection** — circular dependencies rejected at submission time with named cycle path in error response
- **Retry + Exponential Backoff** — failed jobs retried with increasing delays; exceeded retries move to dead letter
- **Crash Recovery** — workers emit heartbeats; reaper detects stale leases and requeues orphaned jobs
- **Cascading Blocking** — if a parent job fails, all downstream jobs automatically marked blocked
- **Real-time Dashboard** — WebSocket dashboard powered by PostgreSQL LISTEN/NOTIFY
- **Batch Submission** — submit multiple interdependent jobs in one request using temporary IDs

---

## Benchmark Results

Tested with 5,000 jobs on PostgreSQL with FOR UPDATE SKIP LOCKED:

| Workers | Throughput (jobs/s) | p50 Latency | p95 Latency | p99 Latency | Failure Rate |
|---------|---------------------|-------------|-------------|-------------|--------------|
| 1       | 75.0                | 32,314 ms   | 59,221 ms   | 59,755 ms   | 0.00%        |
| 4       | 264.6               | 306 ms      | 13,639 ms   | 15,503 ms   | 0.00%        |
| 8       | 333.1               | 34 ms       | 798 ms      | 2,640 ms    | 0.00%        |

- 4.4x throughput increase from 1 to 8 workers
- p50 latency drops from 32s to 34ms at 8 workers
- 0% failure rate across 15,000 total jobs

---
---

## Tech Stack

| Layer | Technology |
|-------|------------|
| API | FastAPI + Uvicorn |
| Database | PostgreSQL 16 |
| ORM | SQLAlchemy |
| Real-time | WebSockets + PostgreSQL LISTEN/NOTIFY |
| Containerization | Docker + Docker Compose |
| Load Testing | asyncio + httpx |
| Deployment | Railway |

---

## Getting Started

```bash
# Clone the repo
git clone https://github.com/LaasyaBhelley/distributed-task-scheduler.git
cd distributed-task-scheduler

# Start PostgreSQL
docker compose up -d db

# Install dependencies
pip install -r requirements.txt

# Run database migrations
psql $DATABASE_URL -f init.sql

# Start the API server
uvicorn app.main:app --reload --port 8000

# Start workers (run in separate terminals)
python -u worker/worker.py

# Start the reaper
python reaper/reaper.py

# Open the dashboard
http://localhost:8000/dashboard
```

---

## API Reference

### Submit a single job
```json
POST /jobs
{
  "task_name": "sleep",
  "args": {"duration": 2},
  "priority": 10,
  "max_retries": 3,
  "depends_on": []
}
```

### Submit a batch with dependencies
```json
POST /jobs/batch
[
  {"temp_id": "job_a", "task_name": "sleep", "args": {}, "priority": 5, "depends_on": []},
  {"temp_id": "job_b", "task_name": "sleep", "args": {}, "priority": 3, "depends_on": ["job_a"]}
]
```

### Cycle detection — returns 400
```json
{"detail": "Cycle detected: job_1 → job_2 → job_1"}
```

---

## Key Design Decisions

**Why FOR UPDATE SKIP LOCKED?**
Prevents two workers from claiming the same job. SKIP LOCKED atomically skips rows already locked by another transaction — no race conditions, no duplicate processing.

**Why PostgreSQL LISTEN/NOTIFY?**
A trigger on the jobs table emits a notification on every status change. FastAPI picks it up via async listener and broadcasts to all WebSocket clients instantly — zero polling.

**Why DFS for cycle detection?**
Build a directed graph of job dependencies and run depth-first search to detect back edges. Reject the whole batch with the specific cycle path so the client knows exactly what to fix.

---

## Author

Laasya Bhelley — [GitHub](https://github.com/LaasyaBhelley)
