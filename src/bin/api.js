import { createApp } from '../api/app.js';
import { config } from '../config.js';
import { connectDb } from '../core/db.js';
import { JobRepository } from '../core/jobRepository.js';
import { JobQueue } from '../core/queue.js';
import { createRedis } from '../core/redis.js';

if (process.env.NODE_ENV === 'production' && !process.env.API_KEYS) {
  throw new Error('API_KEYS must be set when NODE_ENV=production');
}

const { client, db } = await connectDb();
const redis = createRedis();
const app = createApp({ db, redis, config, repo: new JobRepository(db), queue: new JobQueue(redis) });
const server = app.listen(config.port, () => console.log(`[api] listening on http://localhost:${config.port}`));

for (const sig of ['SIGINT', 'SIGTERM']) {
  process.once(sig, () => server.close(async () => {
    redis.disconnect();
    await client.close();
  }));
}
