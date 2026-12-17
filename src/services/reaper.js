import { backoffMs } from '../core/backoff.js';
import { Status } from '../core/stateMachine.js';

/** Repairs what crashes leave behind. Safe to run multiple copies. */
export class Reaper {
  constructor({ repo, queue, retry, queuedTimeoutMs, batchSize = 200 }) {
    Object.assign(this, { repo, queue, retry, queuedTimeoutMs, batchSize });
  }

  async tick() {
    let recovered = 0;
    for (const job of await this.repo.findExpiredLeases()) {
      const to = job.cancel_requested ? Status.CANCELLED
        : job.attempts >= job.max_attempts ? Status.DEAD
        : Status.PENDING;
      const ok = await this.repo.finish(job, to, {
        error: 'lease expired (worker crashed or hung)',
        runAt: to === Status.PENDING ? new Date(Date.now() + backoffMs(job.attempts, this.retry)) : undefined,
        // Re-check expiry atomically: a heartbeat may have landed since we read the job.
        extraFilter: { lease_until: { $lt: new Date() } },
      });
      if (ok) {
        recovered++;
        console.log(`[reaper] job ${job._id}: lease expired -> ${to}`);
      }
    }

    let requeued = 0;
    while (requeued < this.batchSize) {
      const job = await this.repo.claimStaleQueued(this.queuedTimeoutMs);
      if (!job) break;
      await this.queue.push(job);
      requeued++;
    }
    return { recovered, requeued };
  }
}
