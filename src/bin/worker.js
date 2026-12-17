import { hostname } from 'node:os';
import { config } from '../config.js';
import { connectDb } from '../core/db.js';
import { JobRepository } from '../core/jobRepository.js';
import { JobQueue } from '../core/queue.js';
import { createRedis } from '../core/redis.js';
import { createHandlerRegistry } from '../handlers/index.js';
import { Worker } from '../services/worker.js';

const { client, db } = await connectDb();
const worker = new Worker({
  id: `${hostname()}:${process.pid}`,
  repo: new JobRepository(db),
  handlers: createHandlerRegistry(db),
  leaseMs: config.worker.leaseMs,
  retry: config.retry,
  breaker: config.breaker,
});
worker.start(() => new JobQueue(createRedis()), config.worker.concurrency);
console.log(`[worker ${worker.id}] started with concurrency ${config.worker.concurrency}`);

for (const sig of ['SIGINT', 'SIGTERM']) {
  process.once(sig, async () => {
    console.log('[worker] finishing in-flight jobs...');
    await worker.stop();
    await client.close();
  });
}
