# Low-Level Design

## 1. Classes

```mermaid
classDiagram
    class JobRepository {
        +create(spec) Job
        +claimDue(limit) Job[]
        +start(id, tenantId, workerId, leaseMs) Job
        +heartbeat(job, leaseMs) Job
        +finish(job, to, opts) boolean
        +cancel(id, tenantId) Job
        +replay(id, tenantId) Job
    }
    class JobQueue {
        +push(job)
        +pop(timeoutSec) id, tenantId
        +depth() Object
    }
    class Scheduler {
        +tick() number
        +relay() number
    }
    class CircuitBreaker {
        +execute(fn, options)
    }
    class Reaper {
        +tick() Object
    }
    class CronService {
        +tick() number
    }
    class Worker {
        +start(makeQueue, concurrency)
        +stop()
        +process(item)
    }
    class JobHandler {
        <<interface>>
        +execute(job, ctx)
    }
    class EmailHandler
    class SleepHandler
    class FlakyHandler

    Scheduler --> JobRepository
    Scheduler --> JobQueue
    Reaper --> JobRepository
    Reaper --> JobQueue
    CronService --> JobRepository
    Worker --> JobRepository
    Worker --> JobQueue
    Worker --> JobHandler
    Worker --> CircuitBreaker
    JobHandler <|.. EmailHandler
    JobHandler <|.. SleepHandler
    JobHandler <|.. FlakyHandler
```

## 2. Job state machine

```mermaid
stateDiagram-v2
    [*] --> PENDING: job created
    PENDING --> QUEUED: scheduler claims it
    QUEUED --> RUNNING: worker takes lease
    RUNNING --> SUCCEEDED: handler returns
    RUNNING --> PENDING: retryable error or lease expired
    RUNNING --> DEAD: non-retryable or no attempts left
    PENDING --> CANCELLED: user cancels
    QUEUED --> CANCELLED: user cancels
    RUNNING --> CANCELLED: cooperative cancel
    DEAD --> PENDING: manual replay
    SUCCEEDED --> [*]
    CANCELLED --> [*]
```

## 3. Patterns used, and where to find them

| Pattern | File | Problem it solves |
| --- | --- | --- |
| State | `src/core/stateMachine.js` (table-driven) | One place defines legal status changes |
| Strategy | `src/handlers/index.js` | New job types without touching the worker |
| Factory / Registry | `createHandlerRegistry()` | Maps a type string to its handler |
| Transactional Outbox | `claimDue()` + `Scheduler.relay()` | Keeps MongoDB and Redis consistent across crashes |
| Circuit Breaker | `src/core/circuitBreaker.js` | Stops calling a dependency that keeps failing |
| Repository | `src/core/jobRepository.js` | Keeps MongoDB queries out of business logic |
| Dependency injection | Constructors in `src/services/` | Services receive their dependencies, so tests can control them |
| Middleware (Chain of Responsibility) | `src/api/app.js` | Auth, then rate limit, then the route |

## 4. SOLID in this code

- **Single responsibility:** the scheduler decides *when*, the worker decides *how to run*, the reaper decides *how to recover*.
- **Open/closed:** adding an `sms` job type means a new handler class and a registry entry.
- **Dependency inversion:** `Worker` depends on "something with `execute()`", not on `EmailHandler`.

## 5. Data model

```mermaid
erDiagram
    SCHEDULE ||--o{ JOB : "creates"
    JOB ||--o{ JOB_RUN : "has attempts"
    SCHEDULE {
        ObjectId _id
        string tenant_id
        string cron
        string timezone
        date next_fire_at
        boolean enabled
    }
    JOB {
        ObjectId _id
        string tenant_id
        string type
        object payload
        int priority
        string status
        date run_at
        int attempts
        int max_attempts
        int run_no
        string idempotency_key
        string lease_token
        date lease_until
    }
    JOB_RUN {
        ObjectId job_id
        int run_no
        int attempt
        string worker_id
        date started_at
        date finished_at
        string outcome
        string error
    }
```

## 6. Indexes

| Index | Used by |
| --- | --- |
| `{status, priority: -1, run_at}` | Scheduler: highest priority due job |
| `{status, lease_until}` | Reaper: expired leases |
| `{status, queued_at}` | Reaper: jobs stuck in QUEUED |
| `{tenant_id, idempotency_key}` unique, partial | API deduplication |
| `{tenant_id, schedule_id, fire_at}` unique, partial | One job per cron fire time |
| `job_runs {job_id, run_no}` unique, partial | Attempt history. `run_no` never resets, `attempts` resets on replay |
| `queue_outbox {dispatched_at, created_at}` | Outbox relay: oldest unpublished events |

## 7. How each race condition is closed

| Race | Solution | Test in `test/integration.test.js` |
| --- | --- | --- |
| Two requests with the same key | Unique index | `same Idempotency-Key creates one job, even concurrently` |
| Two schedulers, same job | Atomic `findOneAndUpdate` | `two schedulers racing never claim the same job` |
| Two workers, same job | Conditional update on `status: QUEUED` | `only one worker can start a job` |
| Frozen worker wakes up late | `lease_token` in the update filter (fencing) | `a zombie worker cannot overwrite the result (fencing)` |
| Reaper vs. a late heartbeat | Reaper re-checks `lease_until` inside its update | Guard is in `Reaper.tick()` |
| Two cron schedulers, same minute | Unique index + compare-and-set on `next_fire_at` | `two cron schedulers create one job per fire time` |
| Crash between status change and queue publish | Transactional outbox | `scheduler crash before publishing: the next scheduler delivers the event` |
| Heartbeat hangs instead of failing | Local watchdog timer in `Worker.process()` | `a worker stops when its heartbeat hangs` |
