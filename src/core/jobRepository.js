import { randomUUID } from 'node:crypto';
import { ObjectId } from 'mongodb';
import { Status, assertTransition } from './stateMachine.js';

const majority = { writeConcern: { w: 'majority' } };

/**
 * Repository pattern: all job persistence lives here.
 *
 * - Every status change is conditional ("only if it is still in the state I expect").
 * - Changes that touch two collections run in a MongoDB transaction.
 * - Single-job updates include tenant_id, the shard key, so they work through mongos.
 */
export class JobRepository {
  constructor(db) {
    this.client = db.client;
    this.jobs = db.collection('jobs');
    this.runs = db.collection('job_runs');
    this.outbox = db.collection('queue_outbox');
  }

  _transaction(fn) {
    return this.client.withSession((session) => session.withTransaction(fn, majority));
  }

  async create({ tenantId, type, payload, priority, runAt, maxAttempts, idempotencyKey, requestHash, scheduleId, fireAt }) {
    const now = new Date();
    const job = {
      _id: new ObjectId(),
      tenant_id: tenantId,
      type,
      payload,
      priority,
      status: Status.PENDING,
      run_at: runAt ?? now,
      attempts: 0,
      max_attempts: maxAttempts,
      idempotency_key: idempotencyKey,
      request_hash: requestHash,
      schedule_id: scheduleId,
      fire_at: fireAt,
      created_at: now,
      updated_at: now,
    };
    await this.jobs.insertOne(job, majority);
    return job;
  }

  findById(id, tenantId) {
    return this.jobs.findOne({ _id: new ObjectId(id), tenant_id: tenantId });
  }

  findByIdempotencyKey(tenantId, key) {
    return this.jobs.findOne({ tenant_id: tenantId, idempotency_key: key });
  }

  listRuns(id) {
    return this.runs.find({ job_id: new ObjectId(id) }).sort({ run_no: 1 }).toArray();
  }

  /**
   * Transactional outbox. In ONE transaction: move due jobs PENDING -> QUEUED and
   * insert a "publish this to Redis" event for each. Either both happen or neither.
   * If two schedulers pick the same jobs, one hits a write conflict and retries.
   * Returns the claimed jobs.
   */
  claimDue(limit = 100) {
    return this._transaction(async (session) => {
      const now = new Date();
      const due = await this.jobs
        .find({ status: Status.PENDING, run_at: { $lte: now } }, { session })
        .sort({ priority: -1, run_at: 1 })
        .limit(limit)
        .toArray();
      if (!due.length) return [];

      const res = await this.jobs.updateMany(
        { status: Status.PENDING, $or: due.map(({ _id, tenant_id }) => ({ _id, tenant_id })) },
        { $set: { status: assertTransition(Status.PENDING, Status.QUEUED), queued_at: now, updated_at: now } },
        { session },
      );
      if (res.modifiedCount !== due.length) throw new Error('claimed set changed inside a transaction');

      await this.outbox.insertMany(
        due.map((job) => ({
          event_id: randomUUID(),
          job_id: job._id,
          tenant_id: job.tenant_id,
          priority: job.priority,
          created_at: now,
          dispatched_at: null,
        })),
        { session },
      );
      return due;
    });
  }

  pendingQueueEvents(limit = 200) {
    return this.outbox.find({ dispatched_at: null }).sort({ created_at: 1 }).limit(limit).toArray();
  }

  markQueueEventsDispatched(eventIds) {
    const now = new Date();
    return this.outbox.updateMany(
      { event_id: { $in: eventIds }, dispatched_at: null },
      { $set: { dispatched_at: now, delivered_at: now } },
    );
  }

  /**
   * Worker: QUEUED -> RUNNING with a fresh lease, plus the attempt-history row, atomically.
   * `run_no` only ever goes up (unlike `attempts`, which a replay resets).
   * Returns null if someone else got the job first.
   */
  start(id, tenantId, workerId, leaseMs) {
    return this._transaction(async (session) => {
      const now = new Date();
      const job = await this.jobs.findOneAndUpdate(
        { _id: new ObjectId(id), tenant_id: tenantId, status: Status.QUEUED },
        {
          $set: {
            status: assertTransition(Status.QUEUED, Status.RUNNING),
            lease_token: randomUUID(),
            lease_until: new Date(now.getTime() + leaseMs),
            updated_at: now,
          },
          $inc: { attempts: 1, run_no: 1 },
        },
        { returnDocument: 'after', session },
      );
      if (!job) return null;
      await this.runs.insertOne(
        { job_id: job._id, run_no: job.run_no, attempt: job.attempts, worker_id: workerId, lease_token: job.lease_token, started_at: now },
        { session },
      );
      return job;
    });
  }

  /** Extends the lease. Returns null if this worker no longer owns the job. */
  heartbeat(job, leaseMs) {
    return this.jobs.findOneAndUpdate(
      { _id: job._id, tenant_id: job.tenant_id, status: Status.RUNNING, lease_token: job.lease_token },
      { $set: { lease_until: new Date(Date.now() + leaseMs) } },
      { returnDocument: 'after' },
    );
  }

  /**
   * Leaves RUNNING and closes the attempt-history row, atomically.
   * The lease_token in the filter is the fencing check: a zombie worker with an
   * old token matches nothing and changes nothing.
   * `deferred` gives the attempt back, for jobs that were never actually executed.
   */
  finish(job, to, { error, runAt, extraFilter = {}, deferred = false } = {}) {
    return this._transaction(async (session) => {
      const now = new Date();
      const res = await this.jobs.updateOne(
        { _id: job._id, tenant_id: job.tenant_id, status: Status.RUNNING, lease_token: job.lease_token, ...extraFilter },
        {
          $set: { status: assertTransition(Status.RUNNING, to), updated_at: now, last_error: error ?? null, ...(runAt && { run_at: runAt }) },
          $unset: { lease_token: '', lease_until: '' },
          ...(deferred && { $inc: { attempts: -1 } }),
        },
        { session },
      );
      if (res.modifiedCount === 0) return false;
      const outcome = deferred ? 'DEFERRED' : to === Status.PENDING ? 'RETRY' : to;
      await this.runs.updateOne(
        { job_id: job._id, lease_token: job.lease_token },
        { $set: { finished_at: now, outcome, error: error ?? null } },
        { session },
      );
      return true;
    });
  }

  async cancel(id, tenantId) {
    const _id = new ObjectId(id);
    const now = new Date();
    const waiting = await this.jobs.findOneAndUpdate(
      { _id, tenant_id: tenantId, status: { $in: [Status.PENDING, Status.QUEUED] } },
      { $set: { status: Status.CANCELLED, updated_at: now } },
      { returnDocument: 'after' },
    );
    if (waiting) return waiting;
    // A running job is cancelled cooperatively: the worker sees the flag on its next heartbeat.
    return this.jobs.findOneAndUpdate(
      { _id, tenant_id: tenantId, status: Status.RUNNING },
      { $set: { cancel_requested: true, updated_at: now } },
      { returnDocument: 'after' },
    );
  }

  replay(id, tenantId) {
    const now = new Date();
    return this.jobs.findOneAndUpdate(
      { _id: new ObjectId(id), tenant_id: tenantId, status: Status.DEAD },
      {
        $set: { status: assertTransition(Status.DEAD, Status.PENDING), attempts: 0, run_at: now, updated_at: now },
        $unset: { cancel_requested: '' },
      },
      { returnDocument: 'after' },
    );
  }

  listDead(tenantId, limit = 50) {
    return this.jobs.find({ tenant_id: tenantId, status: Status.DEAD }).sort({ updated_at: -1 }).limit(limit).toArray();
  }

  findExpiredLeases(limit = 100) {
    return this.jobs.find({ status: Status.RUNNING, lease_until: { $lt: new Date() } }).limit(limit).toArray();
  }

  /** QUEUED for too long: the Redis entry may have been lost (e.g. Redis restarted empty). */
  async claimStaleQueued(timeoutMs) {
    const cutoff = new Date(Date.now() - timeoutMs);
    for (;;) {
      const stale = await this.jobs.findOne({ status: Status.QUEUED, queued_at: { $lt: cutoff } });
      if (!stale) return null;
      const job = await this.jobs.findOneAndUpdate(
        { _id: stale._id, tenant_id: stale.tenant_id, status: Status.QUEUED, queued_at: stale.queued_at },
        { $set: { queued_at: new Date() } },
        { returnDocument: 'after' },
      );
      if (job) return job; // otherwise another reaper or a worker got there first; look again
    }
  }
}
