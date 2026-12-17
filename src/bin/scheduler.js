import { setTimeout as sleep } from 'node:timers/promises';
import { config } from '../config.js';
import { connectDb } from '../core/db.js';
import { JobRepository } from '../core/jobRepository.js';
import { JobQueue } from '../core/queue.js';
import { createRedis } from '../core/redis.js';
import { CronService } from '../services/cron.js';
import { Reaper } from '../services/reaper.js';
import { Scheduler } from '../services/scheduler.js';

const { client, db } = await connectDb();
const redis = createRedis();
const repo = new JobRepository(db);
const queue = new JobQueue(redis);
const scheduler = new Scheduler({ repo, queue, batchSize: config.scheduler.batchSize });
const cron = new CronService({ db, repo });
const reaper = new Reaper({ repo, queue, retry: config.retry, queuedTimeoutMs: config.scheduler.queuedTimeoutMs });

let running = true;
for (const sig of ['SIGINT', 'SIGTERM']) process.once(sig, () => { running = false; });

async function every(ms, name, fn) {
  while (running) {
    try { await fn(); } catch (err) { console.error(`[${name}]`, err); }
    await sleep(ms);
  }
}

console.log('[scheduler] started (scheduler + cron + reaper)');
await Promise.all([
  every(config.scheduler.pollMs, 'scheduler', () => scheduler.tick()),
  every(1000, 'cron', () => cron.tick()),
  every(config.scheduler.reaperMs, 'reaper', () => reaper.tick()),
]);
redis.disconnect();
await client.close();
