# Distributed Job Scheduler: High-Level Design

## 1. Requirements

**Functional:** run a job now, at a future time or on a cron schedule; priorities; retries; cancellation; status and history.

**Non-functional:** an accepted job is not lost; at-least-once execution; no dependence on any single API server, scheduler or worker process; throughput grows by adding workers.

## 2. Full architecture

```mermaid
flowchart TD
    C[Client] -->|1. submit job| N[Nginx load balancer]
    N --> A1[API server 1]
    N --> A2[API server 2]
    A1 & A2 -->|rate limit| RL[(Redis token buckets)]
    A1 & A2 -->|2. save PENDING| DB[(MongoDB replica set)]
    S1[Scheduler 1] & S2[Scheduler 2] -->|3. QUEUED + outbox event<br/>in one transaction| DB
    S1 & S2 -->|4. relay event| MQ[[Redis message queue]]
    MQ -->|5. pop| W1[Worker 1]
    MQ -->|5. pop| W2[Worker 2]
    MQ -->|5. pop| W3[Worker 3]
    W1 & W2 & W3 -->|6. lease, heartbeat, result| DB
    RP[Reaper] -->|expired leases| DB
    RP -->|lost queue entries| MQ
```

The key idea: **MongoDB decides what is true, Redis only decides what to look at next.**

## 3. API server and load balancing

Nginx round-robins requests over two identical, stateless API servers. If one stops answering, Nginx sends traffic to the other.

```mermaid
flowchart TD
    R[Request] --> K{Valid API key?}
    K -->|no| E401[401 Unauthorized]
    K -->|yes| L{Token left in<br/>tenant's bucket?}
    L -->|no| E429[429 Too Many Requests]
    L -->|yes| V{Valid body?}
    V -->|no| E400[400 Bad Request]
    V -->|yes| I[Insert job<br/>unique index on tenant + Idempotency-Key]
    I -->|inserted| OK[201 Created]
    I -->|key exists| B{Same body as before?}
    B -->|yes| S200[200 with the existing job]
    B -->|no| E422[422 key reused]
```

We do not "check, then insert", because two identical requests could both pass the check. We insert and let the unique index pick the winner.

## 4. Scheduler and transactional outbox

The problem: moving a job to QUEUED (MongoDB) and pushing it to the queue (Redis) are writes to two different systems. A crash between them would leave a job that is marked queued but is in no queue.

The solution: write the intention to publish into MongoDB, **in the same transaction** as the status change, and publish afterwards.

```mermaid
sequenceDiagram
    participant S as Scheduler
    participant DB as MongoDB
    participant Q as Redis queue
    rect rgb(235, 242, 255)
    Note over S,DB: one transaction
    S->>DB: jobs: PENDING -> QUEUED
    S->>DB: queue_outbox: insert "publish job 42"
    S->>DB: COMMIT
    end
    S->>DB: read unpublished events
    S->>Q: ZADD job 42
    S->>DB: mark event as published
```

| Crash point | Result |
| --- | --- |
| Before COMMIT | Nothing happened. Job is still PENDING |
| After COMMIT, before ZADD | Event is unpublished. Any scheduler publishes it on its next tick |
| After ZADD, before marking | Event is published again. `ZADD NX` and the worker's conditional claim make this harmless |

If two schedulers pick the same jobs, MongoDB raises a write conflict for one of them and that transaction retries.

## 5. Message queue

```mermaid
flowchart LR
    S[Outbox relay] -->|ZADD by priority| H
    S --> N
    S --> L
    subgraph Redis
        H[[queue:3 HIGH]]
        N[[queue:2 NORMAL]]
        L[[queue:1 LOW]]
    end
    H --> P{Weighted pop<br/>3 : 2 : 1}
    N --> P
    L --> P
    P --> W[Free worker gets one job]
```

- One sorted set per priority. Out of every six pops, three start at high, two at normal and one at low, so a constant stream of high-priority jobs cannot starve the rest.
- If all queues are empty the worker blocks on `BZPOPMIN`, so there is no busy waiting.
- Workers **pull**, so a slow worker simply takes fewer jobs (natural backpressure).
- If Redis loses its data, the reaper re-pushes jobs that stay QUEUED too long.

## 6. Worker and circuit breaker

```mermaid
sequenceDiagram
    participant Q as Redis queue
    participant W as Worker
    participant DB as MongoDB
    participant H as Handler
    W->>Q: pop
    Q-->>W: job 42
    W->>DB: QUEUED -> RUNNING, token = abc, history row (one transaction)
    W->>H: execute through the circuit breaker
    loop every lease/3
        W->>DB: heartbeat: extend lease where token = abc
    end
    H-->>W: done
    W->>DB: RUNNING -> SUCCEEDED where token = abc
```

If a heartbeat fails, **or simply does not return before the lease is about to expire**, the worker aborts the handler.

```mermaid
stateDiagram-v2
    [*] --> CLOSED
    CLOSED --> OPEN: 5 consecutive failures
    OPEN --> HALF_OPEN: after 30 s
    HALF_OPEN --> CLOSED: probe succeeds
    HALF_OPEN --> OPEN: probe fails
```

While the circuit is open, jobs of that type go back to PENDING **without using up an attempt**, because they never ran. Bad input (non-retryable errors) and cancellations do not count as failures.

## 7. Failure handling

```mermaid
sequenceDiagram
    participant W1 as Worker 1
    participant DB as MongoDB
    participant R as Reaper
    participant S as Scheduler
    participant W2 as Worker 2
    W1->>DB: RUNNING, token = abc
    Note over W1: crash
    R->>DB: any RUNNING job with lease_until < now?
    R->>DB: RUNNING -> PENDING, remove token, set backoff
    S->>DB: PENDING -> QUEUED + outbox event
    W2->>DB: QUEUED -> RUNNING, token = xyz
    W2->>DB: RUNNING -> SUCCEEDED where token = xyz
    Note over W1: if W1 was only frozen and wakes up
    W1->>DB: RUNNING -> SUCCEEDED where token = abc
    DB-->>W1: 0 documents matched, write rejected
```

```mermaid
flowchart TD
    F[Job failed] --> P{Error retryable?}
    P -->|no| D[DEAD<br/>dead letter queue]
    P -->|yes| A{attempts < max?}
    A -->|no| D
    A -->|yes| B[PENDING again<br/>run_at = now + random 0..base * 2^attempt]
    D -->|replay| R[PENDING, attempts = 0]
```

| What breaks | Recovery |
| --- | --- |
| One API server dies | Nginx routes to the other. Clients retry with the same `Idempotency-Key` |
| Scheduler dies | Unpublished outbox events are published by the next tick |
| Worker dies after popping, before claiming | Job is still QUEUED. Reaper re-pushes it |
| Worker dies while running | Lease expires, reaper sends it back to PENDING |
| Worker finishes the work, dies before saving | Job runs again. The handler must be idempotent |
| Redis loses its data | Reaper re-pushes QUEUED jobs from MongoDB |

## 8. Database sharding

One replica set is enough to begin with. When a single primary cannot take the writes, `jobs` is sharded by `tenant_id` (`npm run shard:setup`).

```mermaid
flowchart TD
    APP[API / Scheduler / Worker] --> R[mongos router]
    R -->|reads chunk map| CFG[(Config servers)]
    R -->|tenant_id < m| S1[(Shard 1<br/>tenant alpha)]
    R -->|tenant_id >= m| S2[(Shard 2<br/>tenant zeta)]
```

What makes the code work on a sharded cluster:

- Single-job updates include `tenant_id`, so `mongos` can route them to one shard.
- Queue messages carry the tenant id, so a worker knows the shard key before it queries.
- Both unique indexes start with `tenant_id`, so MongoDB can still enforce them.
- A scheduler batch may span shards. MongoDB runs it as a distributed transaction.

Trade-offs: scheduler and reaper scans are scatter-gather, and one very large tenant can create a hot shard.

## 9. Monitoring

```mermaid
flowchart LR
    A1[API 1 /metrics] --> P[Prometheus<br/>scrapes every 5 s]
    A2[API 2 /metrics] --> P
    P --> G[Grafana dashboard]
```

The dashboard shows jobs by status, queue depth by priority, unpublished outbox events and how many API servers are up.

## 10. Technology and trade-offs

| Decision | Chosen | Alternative | Reason |
| --- | --- | --- | --- |
| Source of truth | MongoDB | PostgreSQL | Flexible payloads, transactions, built-in sharding. PostgreSQL with `SKIP LOCKED` is equally valid |
| Queue | Redis sorted sets | Kafka | Need priorities and per-job handling. Kafka suits ordered, replayable streams |
| DB + queue consistency | Transactional outbox | Dual write | A dual write can lose a job if the process crashes between the two writes |
| Guarantee | At-least-once | Exactly-once | Exactly-once with external side effects cannot be guaranteed in general |
| Finding due jobs | Indexed polling | Timing wheel | Simple and durable, at the cost of up to one poll interval of delay |
