import { Redis } from 'ioredis';
import { config } from '../config.js';

export function createRedis() {
  const redis = new Redis(config.redisUrl, { maxRetriesPerRequest: null });
  redis.on('error', (err) => console.error('[redis]', err.message));
  return redis;
}
