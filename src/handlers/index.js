import { setTimeout as sleep } from 'node:timers/promises';

/** Throw this for errors that will never succeed on retry (bad input, etc). */
export class NonRetryableError extends Error {}

/**
 * Strategy pattern: each job type is a class with the same execute() method.
 * To add a job type, write a class and register it below. The worker never changes.
 */
class EmailHandler {
  constructor(db) {
    this.outbox = db.collection('email_outbox');
  }

  async execute(job, { signal }) {
    const { to, subject = '' } = job.payload;
    if (typeof to !== 'string' || !to.includes('@')) throw new NonRetryableError('payload.to must be an email address');
    await sleep(50, null, { signal });
    // Simulated provider that deduplicates on an idempotency key (the job id),
    // the same way you would pass an idempotency key to a real provider.
    await this.outbox.updateOne(
      { _id: String(job._id) },
      { $setOnInsert: { to, subject, sent_at: new Date() } },
      { upsert: true },
    );
  }
}

class SleepHandler {
  async execute(job, { signal }) {
    await sleep(Number(job.payload.ms ?? 100), null, { signal });
  }
}

class FlakyHandler {
  async execute(job) {
    if (job.attempts <= Number(job.payload.failTimes ?? 2)) {
      throw new Error(`simulated failure on attempt ${job.attempts}`);
    }
  }
}

/** Factory: maps a job type string to its handler. */
export function createHandlerRegistry(db) {
  return new Map([
    ['email', new EmailHandler(db)],
    ['sleep', new SleepHandler()],
    ['flaky', new FlakyHandler()],
  ]);
}

export const JOB_TYPES = ['email', 'sleep', 'flaky'];
