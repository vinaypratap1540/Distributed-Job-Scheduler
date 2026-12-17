/** Runs against real MongoDB and Redis, in an isolated database and key prefix. */
import assert from 'node:assert/strict';
import { after, before, beforeEach, describe, test } from 'node:test';
import { setTimeout as sleep } from 'node:timers/promises';

process.env.MONGO_DB = 'job_scheduler_test';
process.env.KEY_PREFIX = 'djs-test';
const { config } = await import('../src/config.js');
const { connectDb } = await import('../src/core/db.js');
const { JobRepository } = await import('../src/core/jobRepository.js');
const { JobQueue } = await import('../src/core/queue.js');
const { createRedis } = await import('../src/core/redis.js');
const { createApp } = await import('../src/api/app.js');
const { createHandlerRegistry, NonRetryableError } = await import('../src/handlers/index.js');
const { Scheduler } = await import('../src/services/scheduler.js');
const { Reaper } = await import('../src/services/reaper.js');
const { Worker } = await import('../src/services/worker.js');
const { CronService } = await import('../src/services/cron.js');

describe('job scheduler', () => {
  let client, db, redis, repo, queue, scheduler, reaper, worker, server, base;
  const retry = { baseMs: 1, capMs: 5 };
  const make = (over = {}) =>
    repo.create({ tenantId: 'demo', type: 'sleep', payload: { ms: 1 }, priority: 2, maxAttempts: 3, ...over });
  const get = (job) => repo.findById(String(job._id), 'demo');
  const start = async (workerId, leaseMs) => {
    const { id, tenantId } = await queue.pop(1);
    return repo.start(id, tenantId, workerId, leaseMs);
  };
  const workerWith = (execute, over = {}) =>
    new Worker({ id: 'custom', repo, leaseMs: 5000, retry, handlers: new Map([['sleep', { execute }]]), ...over });
  const runWith = async (w) => {
    await sleep(15);
    await scheduler.tick();
    const item = await queue.pop(1);
    if (item) await w.process(item);
  };
  const runOne = async () => {
    await scheduler.tick();
    await worker.process(await queue.pop(1));
  };

  before(async () => {
    ({ client, db } = await connectDb());
    redis = createRedis();
    repo = new JobRepository(db);
    queue = new JobQueue(redis);
    scheduler = new Scheduler({ repo, queue, batchSize: 100 });
    reaper = new Reaper({ repo, queue, retry, queuedTimeoutMs: 100 });
    worker = new Worker({ id: 'test', repo, handlers: createHandlerRegistry(db), leaseMs: 600, retry });
    server = createApp({ db, redis, repo, queue, config }).listen(0);
    base = `http://127.0.0.1:${server.address().port}/v1`;
  });

  beforeEach(async () => {
    await Promise.all(['jobs', 'job_runs', 'queue_outbox', 'schedules', 'email_outbox'].map((c) => db.collection(c).deleteMany({})));
    const keys = await redis.keys('djs-test:*');
    if (keys.length) await redis.del(...keys);
  });

  after(async () => {
    server.close();
    await db.dropDatabase();
    redis.disconnect();
    await client.close();
  });

  const post = (body, key = 'k1') =>
    fetch(`${base}/jobs`, {
      method: 'POST',
      headers: { 'content-type': 'application/json', 'x-api-key': 'dev-key', 'idempotency-key': key },
      body: JSON.stringify(body),
    });

  test('API rejects requests without an API key', async () => {
    assert.equal((await fetch(`${base}/queue`)).status, 401);
  });

  test('API validates input', async () => {
    assert.equal((await post({ type: 'nope' })).status, 400);
  });

  test('same Idempotency-Key creates one job, even concurrently', async () => {
    const responses = await Promise.all(Array.from({ length: 20 }, () => post({ type: 'sleep' })));
    assert.equal(responses.filter((r) => r.status === 201).length, 1);
    assert.equal(await db.collection('jobs').countDocuments(), 1);
  });

  test('reusing a key with a different body is rejected', async () => {
    await post({ type: 'sleep' });
    assert.equal((await post({ type: 'email' })).status, 422);
  });

  test('rate limiter returns 429 once the bucket is empty', async () => {
    const statuses = await Promise.all(Array.from({ length: 250 }, () =>
      fetch(`${base}/queue`, { headers: { 'x-api-key': 'dev-key' } }).then((r) => r.status)));
    assert.ok(statuses.includes(200) && statuses.includes(429));
  });

  test('future jobs are not scheduled early', async () => {
    await make({ runAt: new Date(Date.now() + 60_000) });
    assert.equal(await scheduler.tick(), 0);
  });

  test('two schedulers racing never claim the same job', async () => {
    await Promise.all(Array.from({ length: 300 }, () => make()));
    const claim = async () => {
      const ids = [];
      for (let jobs; (jobs = await repo.claimDue(25)).length; ) ids.push(...jobs.map((j) => String(j._id)));
      return ids;
    };
    const ids = (await Promise.all([claim(), claim(), claim(), claim()])).flat();
    assert.equal(ids.length, 300);
    assert.equal(new Set(ids).size, 300);
  });

  test('only one worker can start a job', async () => {
    const job = await make();
    await scheduler.tick();
    const results = await Promise.all(Array.from({ length: 10 }, (_, i) => repo.start(String(job._id), 'demo', `w${i}`, 1000)));
    assert.equal(results.filter(Boolean).length, 1);
  });

  test('higher priority is popped first', async () => {
    queue.cursor = 0;
    const low = await make({ priority: 1 });
    const high = await make({ priority: 3 });
    await scheduler.tick();
    assert.equal((await queue.pop(1)).id, String(high._id));
    assert.equal((await queue.pop(1)).id, String(low._id));
  });

  test('a job runs end to end', async () => {
    const job = await make({ type: 'email', payload: { to: 'rahul@example.com' } });
    await runOne();
    assert.equal((await get(job)).status, 'SUCCEEDED');
    assert.equal(await db.collection('email_outbox').countDocuments(), 1);
  });

  test('a failing job is retried and then succeeds', async () => {
    const job = await make({ type: 'flaky', payload: { failTimes: 2 } });
    for (let i = 0; i < 3; i++) { await sleep(15); await runOne(); }
    const done = await get(job);
    assert.equal(done.status, 'SUCCEEDED');
    assert.equal(done.attempts, 3);
  });

  test('a job that keeps failing goes to the dead letter queue and can be replayed', async () => {
    const job = await make({ type: 'flaky', payload: { failTimes: 99 }, maxAttempts: 2 });
    for (let i = 0; i < 2; i++) { await sleep(15); await runOne(); }
    assert.equal((await get(job)).status, 'DEAD');
    assert.equal((await repo.replay(String(job._id), 'demo')).status, 'PENDING');
  });

  test('a non-retryable error goes straight to DEAD', async () => {
    const job = await make({ type: 'email', payload: {} });
    await runOne();
    const dead = await get(job);
    assert.equal(dead.status, 'DEAD');
    assert.equal(dead.attempts, 1);
  });

  test('a long job stays alive through heartbeats', async () => {
    const job = await make({ payload: { ms: 1500 } });
    const timer = setInterval(() => reaper.tick(), 100);
    await runOne();
    clearInterval(timer);
    const done = await get(job);
    assert.equal(done.status, 'SUCCEEDED');
    assert.equal(done.attempts, 1);
  });

  test('reaper recovers a job whose worker died', async () => {
    const job = await make();
    await scheduler.tick();
    await start('doomed', 50);
    await sleep(100);
    assert.equal((await reaper.tick()).recovered, 1);
    assert.equal((await get(job)).status, 'PENDING');
  });

  test('a zombie worker cannot overwrite the result (fencing)', async () => {
    const job = await make();
    await scheduler.tick();
    const zombie = await start('zombie', 50);
    await sleep(100);
    await reaper.tick();
    await sleep(15);
    await scheduler.tick();
    const owner = await start('owner', 5000);
    assert.equal(await repo.finish(zombie, 'DEAD'), false);
    assert.equal(await repo.finish(owner, 'SUCCEEDED'), true);
    assert.equal((await get(job)).status, 'SUCCEEDED');
  });

  test('reaper re-queues a job that was lost from Redis', async () => {
    const job = await make();
    await scheduler.tick();
    await redis.del(...queue.keys); // Redis "restarted empty" after the event was delivered
    await sleep(150);
    assert.equal((await reaper.tick()).requeued, 1);
    assert.equal((await queue.pop(1)).id, String(job._id));
  });

  test('a waiting job can be cancelled', async () => {
    const job = await make();
    assert.equal((await repo.cancel(String(job._id), 'demo')).status, 'CANCELLED');
    assert.equal(await scheduler.tick(), 0);
  });

  test('a running job is cancelled cooperatively', async () => {
    const job = await make({ payload: { ms: 10_000 } });
    await scheduler.tick();
    const running = worker.process(await queue.pop(1));
    await sleep(100);
    await repo.cancel(String(job._id), 'demo');
    await running;
    assert.equal((await get(job)).status, 'CANCELLED');
  });

  test('two cron schedulers create one job per fire time', async () => {
    await db.collection('schedules').insertOne({
      tenant_id: 'demo', type: 'sleep', payload: {}, priority: 2, max_attempts: 3,
      cron: '* * * * *', timezone: 'UTC', enabled: true, next_fire_at: new Date(Date.now() - 1000),
    });
    await Promise.all([new CronService({ db, repo }).tick(), new CronService({ db, repo }).tick()]);
    assert.equal(await db.collection('jobs').countDocuments(), 1);
  });

  describe('transactional outbox', () => {
    test('claiming a job and recording its event happen together', async () => {
      const job = await make();
      assert.equal((await repo.claimDue()).length, 1);
      assert.equal((await get(job)).status, 'QUEUED');
      assert.equal((await repo.pendingQueueEvents()).length, 1);
    });

    test('if the event cannot be written, the status change is rolled back', async () => {
      const job = await make();
      const broken = new JobRepository(db);
      broken.outbox = { insertMany: async () => { throw new Error('disk full'); } };
      await assert.rejects(() => broken.claimDue(), /disk full/);
      assert.equal((await get(job)).status, 'PENDING');
    });

    test('if the history row cannot be written, the worker claim is rolled back', async () => {
      const job = await make();
      await scheduler.tick();
      const broken = new JobRepository(db);
      broken.runs = { insertOne: async () => { throw new Error('disk full'); } };
      await assert.rejects(() => broken.start(String(job._id), 'demo', 'w', 1000), /disk full/);
      const after = await get(job);
      assert.equal(after.status, 'QUEUED');
      assert.equal(after.attempts, 0);
    });

    test('scheduler crash before publishing: the next scheduler delivers the event', async () => {
      const job = await make();
      await repo.claimDue(); // committed, then "crash"
      assert.equal(await queue.pop(0.05), null);
      assert.equal(await new Scheduler({ repo, queue, batchSize: 100 }).relay(), 1);
      assert.equal((await queue.pop(1)).id, String(job._id));
    });

    test('crash after publishing but before marking: re-publish creates no duplicate', async () => {
      await make();
      await repo.claimDue();
      const crashing = Object.create(repo);
      crashing.markQueueEventsDispatched = async () => { throw new Error('crash'); };
      await assert.rejects(() => new Scheduler({ repo: crashing, queue, batchSize: 100 }).relay(), /crash/);
      assert.equal(await scheduler.relay(), 1);
      assert.equal((await queue.depth()).normal, 1);
    });
  });

  describe('regressions', () => {
    test('a replayed dead-letter job actually runs, and keeps its full history', async () => {
      const job = await make({ maxAttempts: 1 });
      let healthy = false;
      const w = workerWith(async () => { if (!healthy) throw new Error('down'); });
      await runWith(w);
      assert.equal((await get(job)).status, 'DEAD');
      await repo.replay(String(job._id), 'demo');
      healthy = true;
      await runWith(w);
      assert.equal((await get(job)).status, 'SUCCEEDED');
      assert.deepEqual((await repo.listRuns(String(job._id))).map((r) => r.outcome), ['DEAD', 'SUCCEEDED']);
    });

    test('an open circuit defers jobs without using up their attempts', async () => {
      let healthy = false;
      let calls = 0;
      const w = workerWith(
        async () => { calls++; if (!healthy) throw new Error('down'); },
        { breaker: { failureThreshold: 2, resetMs: 400 } },
      );
      for (let i = 0; i < 2; i++) { await make({ maxAttempts: 1 }); await runWith(w); }
      const job = await make({ maxAttempts: 1 });
      await runWith(w);
      let current = await get(job);
      assert.equal(calls, 2);
      assert.equal(current.status, 'PENDING');
      assert.equal(current.attempts, 0);
      healthy = true;
      await db.collection('jobs').updateOne({ _id: job._id, tenant_id: 'demo' }, { $set: { run_at: new Date() } });
      await sleep(450);
      await runWith(w);
      current = await get(job);
      assert.equal(current.status, 'SUCCEEDED');
      assert.equal(current.attempts, 1);
    });

    test('bad payloads do not open the circuit for other jobs', async () => {
      const w = workerWith(async (j) => { if (j.payload.bad) throw new NonRetryableError('bad input'); });
      for (let i = 0; i < 6; i++) { await make({ payload: { bad: true } }); await runWith(w); }
      const job = await make({ maxAttempts: 1 });
      await runWith(w);
      assert.equal((await get(job)).status, 'SUCCEEDED');
    });

    test('a worker stops when its heartbeat hangs', async () => {
      const job = await make();
      const hanging = Object.create(repo);
      hanging.heartbeat = () => new Promise(() => {});
      let aborted = false;
      const w = workerWith(async (j, { signal }) => {
        try { await sleep(5000, null, { signal }); } catch (err) { aborted = true; throw err; }
      }, { repo: hanging, leaseMs: 600 });
      const began = Date.now();
      await runWith(w);
      assert.ok(aborted);
      assert.ok(Date.now() - began < 2000);
      assert.notEqual((await get(job)).status, 'SUCCEEDED');
    });

    test('low-priority jobs are served even while high-priority jobs keep waiting', async () => {
      for (let i = 0; i < 30; i++) await queue.push({ _id: `high${i}`, tenant_id: 'demo', priority: 3 });
      await queue.push({ _id: 'low', tenant_id: 'demo', priority: 1 });
      const fresh = new JobQueue(redis);
      const firstSix = [];
      for (let i = 0; i < 6; i++) firstSix.push((await fresh.pop(1)).id);
      assert.ok(firstSix.includes('low'));
    });
  });

  test('/metrics exposes job states, queue depth and outbox backlog', async () => {
    await make();
    const text = await (await fetch(base.replace('/v1', '/metrics'))).text();
    assert.match(text, /djs_jobs\{status="pending"\} 1/);
    assert.match(text, /djs_queue_depth\{priority="high"\} 0/);
    assert.match(text, /djs_outbox_pending 0/);
  });
});
