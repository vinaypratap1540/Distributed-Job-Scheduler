# Distributed Job Scheduler

A fault-tolerant background job system built with **Node.js, MongoDB and Redis**. Submit a job to run now, later, or on a cron schedule. A pool of workers executes it, and if a worker crashes halfway through, another one finishes the job.

## Features

- **Immediate, delayed and cron jobs** (timezone aware)
- **Transactional outbox**: the status change and the "publish to queue" event commit in one MongoDB transaction
- **Priority message queue** on Redis sorted sets, with weighted polling so low priority does not starve
- **Crash recovery** using leases, heartbeats, a local watchdog and a reaper process
- **Fencing tokens**, so a worker that lost its lease cannot overwrite the result
- **Retries** with exponential backoff and full jitter, plus a **dead letter queue** with replay
- **Circuit breaker** per job type, which defers jobs without using up their attempts
- **Idempotent submission** and **per-tenant rate limiting**
- **Sharding-ready**: shard `jobs` by `tenant_id` behind `mongos`
- **Nginx** load balancing over two API servers
- **Prometheus** metrics and a provisioned **Grafana** dashboard

## Architecture

```mermaid
flowchart TD
    C[Client] -->|1. POST /v1/jobs| N[Nginx]
    N --> A1[API server 1]
    N --> A2[API server 2]
    A1 & A2 -->|2. save as PENDING| M[(MongoDB replica set<br/>source of truth)]
    S[Schedulers] -->|3. one transaction:<br/>QUEUED + outbox event| M
    S -->|4. relay event| Q[[Redis priority queue]]
    Q -->|5. pop| W[Workers]
    W -->|6. lease, heartbeat, result| M
    R[Reaper] -->|expired leases| M
    P[Prometheus] -->|scrape /metrics| A1 & A2
    G[Grafana] --> P
```

Design docs: **[High-Level Design](docs/HLD.md)** ([PDF](docs/HLD-Architecture.pdf)) · **[Low-Level Design](docs/LLD.md)**

## Quick start

### Option A: everything in Docker

```bash
docker compose up --build
```

| What | URL |
| --- | --- |
| API (through Nginx) | http://localhost:3000 |
| Grafana dashboard (`admin` / `admin`) | http://localhost:3001 |
| Prometheus | http://localhost:9090 |

### Option B: databases in Docker, code on your machine

Needs Node.js 20+.

```bash
docker compose up -d --wait mongo redis
npm ci
npm run api         # terminal 1
npm run scheduler   # terminal 2
npm run worker      # terminal 3
```

MongoDB must run as a replica set because of the transactions. The Compose file sets this up for you.

## Try it

```bash
curl -X POST http://localhost:3000/v1/jobs \
  -H 'x-api-key: dev-key' \
  -H 'Idempotency-Key: rahul-welcome-1' \
  -H 'Content-Type: application/json' \
  -d '{"type":"email","priority":"high","payload":{"to":"rahul@example.com","subject":"Hello"}}'

curl http://localhost:3000/v1/jobs/<id> -H 'x-api-key: dev-key'
curl http://localhost:3000/v1/jobs/<id>/runs -H 'x-api-key: dev-key'
```

## API

All `/v1` routes need the `x-api-key` header.

| Method | Path | Description |
| --- | --- | --- |
| `POST` | `/v1/jobs` | Create a job. Body: `type`, `payload`, `priority`, `runAt`, `maxAttempts`. Needs `Idempotency-Key` |
| `GET` | `/v1/jobs/:id` | Job status |
| `GET` | `/v1/jobs/:id/runs` | Attempt history |
| `POST` | `/v1/jobs/:id/cancel` | Cancel a waiting or running job |
| `GET` | `/v1/dead-letter` | List permanently failed jobs |
| `POST` | `/v1/dead-letter/:id/replay` | Run a dead job again |
| `POST` | `/v1/schedules` | Create a cron schedule. Body: job fields + `cron`, `timezone` |
| `DELETE` | `/v1/schedules/:id` | Disable a schedule |
| `GET` | `/v1/queue` | Queue depth per priority |
| `GET` | `/health` | Health check |
| `GET` | `/metrics` | Prometheus metrics (blocked at Nginx, internal only) |

Built-in job types: `email` (simulated), `sleep`, `flaky` (fails N times, for testing retries).

## Testing

With MongoDB and Redis running:

```bash
npm test                        # 36 unit + integration tests, against real MongoDB and Redis
npm run demo:crash              # kills a worker mid-job and shows the recovery
npm run loadtest -- 5000 2      # 5000 jobs, 2 worker processes
```

Sample `demo:crash` output:

```text
[  0.2s] started scheduler and worker 1 (pid 1299)
[  0.2s] submitted job 6b236bce0460bab52ea7a420 (takes 4 seconds)
[  0.5s] job is RUNNING on worker 1
[  2.0s] >>> killed worker 1 in the middle of the job
[  4.6s] lease expired, reaper took the job back
[  4.6s] started worker 2 (pid 1351)
[  9.1s] job finished with status SUCCEEDED after 2 attempts
```

Reference load test: 5,000 no-op jobs in 16.1 s (~311 jobs/s) with 1 scheduler and 2 workers on a 2-core VM that was also running MongoDB and Redis. Numbers depend on hardware.

## Sharding

Point the app at a `mongos` router and run this once:

```bash
MONGO_URL=mongodb://<mongos-host>:27017 npm run shard:setup
```

It shards `jobs` by `tenant_id`. See [HLD section 8](docs/HLD.md#8-database-sharding).

## Project structure

```text
src/
  api/        routes, validation, rate limiter
  core/       state machine, repository, queue, circuit breaker, backoff
  handlers/   one class per job type
  services/   scheduler, worker, reaper, cron
  bin/        process entry points
scripts/      crash demo, load test, shard setup
test/         unit and integration tests
nginx/        load balancer config
monitoring/   Prometheus config, Grafana provisioning and dashboard
docs/         HLD (Markdown + PDF) and LLD
```

## Known limitations

- Execution is **at-least-once**. A handler can run again after a crash, so handlers with external side effects must be idempotent.
- The email handler is simulated.
- Circuit breaker state is per worker process.
- API keys come from an environment variable. There is no user management or TLS termination, and MongoDB/Redis run without auth in the local Compose setup. Change these before any public deployment.
