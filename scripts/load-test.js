/**
 * Inserts N jobs, then runs 1 scheduler + W worker processes and measures
 * how long it takes to complete all of them.
 * Usage: npm run loadtest -- 5000 3     (5000 jobs, 3 workers)
 */
import { spawn } from 'node:child_process';
import { setTimeout as sleep } from 'node:timers/promises';

const total = Number(process.argv[2] ?? 5000);
const workers = Number(process.argv[3] ?? 3);
Object.assign(process.env, {
  MONGO_DB: 'job_scheduler_loadtest', KEY_PREFIX: 'djs-load',
  SCHEDULER_POLL_MS: '50', SCHEDULER_BATCH_SIZE: '1000', QUEUED_TIMEOUT_MS: '600000',
});
const { connectDb } = await import('../src/core/db.js');
const { createRedis } = await import('../src/core/redis.js');

const { client, db } = await connectDb();
const redis = createRedis();
const jobs = db.collection('jobs');
const cleanup = async () => {
  await Promise.all(['jobs', 'job_runs'].map((c) => db.collection(c).deleteMany({})));
  const keys = await redis.keys('djs-load:*');
  if (keys.length) await redis.del(...keys);
};
await cleanup();

const now = new Date();
await jobs.insertMany(Array.from({ length: total }, () => ({
  tenant_id: 'load', type: 'sleep', payload: { ms: 0 }, priority: 2, status: 'PENDING',
  run_at: now, attempts: 0, max_attempts: 3, created_at: now, updated_at: now,
})));
console.log(`inserted ${total} jobs, starting 1 scheduler and ${workers} workers...`);

const children = ['scheduler.js', ...Array(workers).fill('worker.js')].map((f) =>
  spawn(process.execPath, [new URL(`../src/bin/${f}`, import.meta.url).pathname], { stdio: ['ignore', 'ignore', 'inherit'] }));
process.on('exit', () => children.forEach((c) => c.kill('SIGKILL')));
process.on('SIGINT', () => process.exit(130));

const t0 = Date.now();
let done = 0;
while (done < total && Date.now() - t0 < 300_000) {
  await sleep(250);
  done = await jobs.countDocuments({ status: 'SUCCEEDED' });
  process.stdout.write(`\r${done}/${total} completed`);
}
const secs = (Date.now() - t0) / 1000;
children.forEach((c) => c.kill('SIGKILL'));
const retried = await jobs.countDocuments({ attempts: { $gt: 1 } });
console.log(`\n\njobs completed : ${done}/${total}`);
console.log(`time           : ${secs.toFixed(1)} s (includes process startup)`);
console.log(`throughput     : ${Math.round(done / secs)} jobs/s`);
console.log(`jobs retried   : ${retried}`);
await cleanup();
redis.disconnect();
await client.close();
process.exit(done === total ? 0 : 1);
