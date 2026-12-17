import { MongoClient } from 'mongodb';
import { config } from '../config.js';

export async function connectDb() {
  const client = new MongoClient(config.mongoUrl, { ignoreUndefined: true });
  await client.connect();
  try {
    const hello = await client.db('admin').command({ hello: 1 });
    if (!hello.setName && hello.msg !== 'isdbgrid') {
      throw new Error(
        'MongoDB must run as a replica set (or behind mongos), because the outbox uses transactions. ' +
        'Start it with: docker compose up -d --wait mongo redis',
      );
    }
    const db = client.db(config.mongoDb);
    await ensureIndexes(db);
    return { client, db };
  } catch (err) {
    await client.close();
    throw err;
  }
}

async function ensureIndexes(db) {
  const jobs = db.collection('jobs');
  const runs = db.collection('job_runs');
  // Older versions had a unique index on (job_id, attempt), which breaks dead-letter replay
  // because replay resets `attempts`. Remove it if this database still has it.
  await runs.dropIndex('job_id_1_attempt_1').catch((err) => {
    if (!['IndexNotFound', 'NamespaceNotFound'].includes(err.codeName)) throw err;
  });
  await Promise.all([
    // Scheduler: "highest priority due job"
    jobs.createIndex({ status: 1, priority: -1, run_at: 1 }),
    // Reaper: expired leases and stale queue entries
    jobs.createIndex({ status: 1, lease_until: 1 }),
    jobs.createIndex({ status: 1, queued_at: 1 }),
    // Unique indexes start with tenant_id (the shard key), so they stay valid on a sharded cluster.
    jobs.createIndex(
      { tenant_id: 1, idempotency_key: 1 },
      { unique: true, partialFilterExpression: { idempotency_key: { $type: 'string' } } },
    ),
    jobs.createIndex(
      { tenant_id: 1, schedule_id: 1, fire_at: 1 },
      { unique: true, partialFilterExpression: { fire_at: { $type: 'date' } } },
    ),
    runs.createIndex(
      { job_id: 1, run_no: 1 },
      { unique: true, partialFilterExpression: { run_no: { $exists: true } } },
    ),
    db.collection('queue_outbox').createIndex({ event_id: 1 }, { unique: true }),
    db.collection('queue_outbox').createIndex({ dispatched_at: 1, created_at: 1 }),
    // Delivered events are deleted automatically after 7 days.
    db.collection('queue_outbox').createIndex({ delivered_at: 1 }, { expireAfterSeconds: 7 * 24 * 3600 }),
    db.collection('schedules').createIndex({ enabled: 1, next_fire_at: 1 }),
  ]);
}
