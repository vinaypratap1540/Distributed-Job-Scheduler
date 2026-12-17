import { config } from '../config.js';

/**
 * Priority message queue on Redis: one sorted set per priority level.
 * A member is "<jobId>:<tenantId>", so pushing the same job twice is a no-op and
 * the worker knows the tenant (the shard key) before it queries MongoDB.
 */
export class JobQueue {
  constructor(redis, prefix = config.keyPrefix) {
    this.redis = redis;
    this.keys = [3, 2, 1].map((p) => `${prefix}:queue:${p}`);
    this.keyFor = (priority) => `${prefix}:queue:${priority}`;
    // Out of every 6 turns: 3 start at high, 2 at normal, 1 at low.
    this.weightedOrder = [3, 3, 3, 2, 2, 1];
    this.cursor = 0;
  }

  async push(job) {
    await this.redis.zadd(this.keyFor(job.priority), 'NX', Date.now(), `${job._id}:${job.tenant_id}`);
  }

  /** Returns { id, tenantId }, or null if nothing arrived within timeoutSec. */
  async pop(timeoutSec = 1) {
    const first = this.weightedOrder[this.cursor];
    this.cursor = (this.cursor + 1) % this.weightedOrder.length;
    for (const priority of new Set([first, 3, 2, 1])) {
      const result = await this.redis.zpopmin(this.keyFor(priority));
      if (result?.length) return parse(result[0]);
    }
    // Everything is empty: block instead of busy-waiting.
    const result = await this.redis.bzpopmin(...this.keys, timeoutSec);
    return result ? parse(result[1]) : null;
  }

  async depth() {
    const [high, normal, low] = await Promise.all(this.keys.map((k) => this.redis.zcard(k)));
    return { high, normal, low };
  }
}

function parse(member) {
  const i = member.indexOf(':');
  return { id: member.slice(0, i), tenantId: member.slice(i + 1) };
}
