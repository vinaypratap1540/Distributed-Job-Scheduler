const int = (name, fallback) => {
  const value = Number.parseInt(process.env[name] ?? '', 10);
  return Number.isFinite(value) ? value : fallback;
};

/** API_KEYS format: "key1:tenant1,key2:tenant2" */
const parseApiKeys = (raw) =>
  new Map(raw.split(',').map((pair) => pair.trim().split(':')));

export const config = {
  port: int('PORT', 3000),
  mongoUrl: process.env.MONGO_URL ?? 'mongodb://127.0.0.1:27017/?directConnection=true',
  mongoDb: process.env.MONGO_DB ?? 'job_scheduler',
  redisUrl: process.env.REDIS_URL ?? 'redis://127.0.0.1:6379',
  keyPrefix: process.env.KEY_PREFIX ?? 'djs',
  apiKeys: parseApiKeys(process.env.API_KEYS ?? 'dev-key:demo'),
  rateLimit: {
    capacity: int('RATE_LIMIT_CAPACITY', 100),
    refillPerSec: int('RATE_LIMIT_REFILL_PER_SEC', 50),
  },
  scheduler: {
    pollMs: int('SCHEDULER_POLL_MS', 500),
    batchSize: int('SCHEDULER_BATCH_SIZE', 200),
    reaperMs: int('REAPER_INTERVAL_MS', 2000),
    queuedTimeoutMs: int('QUEUED_TIMEOUT_MS', 30_000),
  },
  worker: {
    concurrency: int('WORKER_CONCURRENCY', 10),
    leaseMs: int('LEASE_MS', 15_000),
  },
  breaker: {
    failureThreshold: int('BREAKER_FAILURE_THRESHOLD', 5),
    resetMs: int('BREAKER_RESET_MS', 30_000),
  },
  retry: {
    baseMs: int('RETRY_BASE_MS', 1000),
    capMs: int('RETRY_CAP_MS', 3_600_000),
  },
};
