/**
 * Starts a real scheduler and worker, kills the worker (SIGKILL) in the middle
 * of a job, and shows a second worker finishing it.
 * Needs MongoDB and Redis running. Usage: npm run demo:crash
 */
import { spawn } from 'node:child_process';
import { setTimeout as sleep } from 'node:timers/promises';

Object.assign(process.env, {
  MONGO_DB: 'job_scheduler_demo', KEY_PREFIX: 'djs-demo',
  LEASE_MS: '3000', REAPER_INTERVAL_MS: '500', RETRY_BASE_MS: '200', WORKER_CONCURRENCY: '1',
});
const { connectDb } = await import('../src/core/db.js');
const { JobRepository } = await import('../src/core/jobRepository.js');
const { createRedis } = await import('../src/core/redis.js');

const children = [];
const run = (file) => {
  const child = spawn(process.execPath, [new URL(`../src/bin/${file}`, import.meta.url).pathname], { stdio: 'ignore' });
  children.push(child);
  return child;
};
process.on('exit', () => children.forEach((c) => c.kill('SIGKILL')));
process.on('SIGINT', () => process.exit(130));

const t0 = Date.now();
const log = (msg) => console.log(`[${((Date.now() - t0) / 1000).toFixed(1).padStart(5)}s] ${msg}`);

const { client, db } = await connectDb();
const redis = createRedis();
const cleanup = async () => {
  await db.dropDatabase();
  const keys = await redis.keys('djs-demo:*');
  if (keys.length) await redis.del(...keys);
};
await cleanup();
const repo = new JobRepository(db);

async function waitFor(id, predicate) {
  const deadline = Date.now() + 60_000;
  while (Date.now() < deadline) {
    const job = await repo.findById(String(id), 'demo');
    if (predicate(job)) return job;
    await sleep(100);
  }
  throw new Error('timed out');
}

let ok = false;
try {
  run('scheduler.js');
  const worker1 = run('worker.js');
  log(`started scheduler and worker 1 (pid ${worker1.pid})`);
  const { _id } = await repo.create({ tenantId: 'demo', type: 'sleep', payload: { ms: 4000 }, priority: 2, maxAttempts: 5 });
  log(`submitted job ${_id} (takes 4 seconds)`);
  await waitFor(_id, (j) => j.status === 'RUNNING');
  log('job is RUNNING on worker 1');
  await sleep(1500);
  worker1.kill('SIGKILL');
  log('>>> killed worker 1 in the middle of the job');
  await waitFor(_id, (j) => j.status !== 'RUNNING');
  log('lease expired, reaper took the job back');
  const worker2 = run('worker.js');
  log(`started worker 2 (pid ${worker2.pid})`);
  const done = await waitFor(_id, (j) => ['SUCCEEDED', 'DEAD'].includes(j.status));
  log(`job finished with status ${done.status} after ${done.attempts} attempts`);
  console.log('\nAttempt history:');
  for (const r of await repo.listRuns(String(_id))) {
    console.log(`  attempt ${r.attempt}  ${r.worker_id}  ${r.outcome}  ${r.error ?? ''}`);
  }
  ok = done.status === 'SUCCEEDED';
} finally {
  children.forEach((c) => c.kill('SIGKILL'));
  await cleanup();
  redis.disconnect();
  await client.close();
}
process.exit(ok ? 0 : 1);
