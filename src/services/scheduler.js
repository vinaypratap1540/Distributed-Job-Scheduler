/**
 * Two steps, safe to run in multiple copies:
 *  1. claim: PENDING -> QUEUED + outbox event, in one MongoDB transaction
 *  2. relay: publish undelivered outbox events to Redis, then mark them delivered
 * A crash between 2's publish and mark only causes a re-publish, which is harmless.
 */
export class Scheduler {
  constructor({ repo, queue, batchSize }) {
    Object.assign(this, { repo, queue, batchSize });
  }

  async tick() {
    const claimed = await this.repo.claimDue(this.batchSize);
    await this.relay();
    return claimed.length;
  }

  async relay() {
    const events = await this.repo.pendingQueueEvents(this.batchSize);
    if (!events.length) return 0;
    await Promise.all(events.map((e) => this.queue.push({ _id: e.job_id, tenant_id: e.tenant_id, priority: e.priority })));
    await this.repo.markQueueEventsDispatched(events.map((e) => e.event_id));
    return events.length;
  }
}
