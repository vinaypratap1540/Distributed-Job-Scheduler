import { createHash } from 'node:crypto';
import express from 'express';
import { ObjectId } from 'mongodb';
import { Status } from '../core/stateMachine.js';
import { nextFire } from '../services/cron.js';
import { rateLimiter } from './rateLimiter.js';
import { HttpError, parseJobSpec, parseRunAt } from './validation.js';

const view = ({ _id, request_hash, lease_token, ...rest }) => ({ id: String(_id), ...rest });
const route = (fn) => (req, res, next) => fn(req, res).catch(next);
const validId = (id) => {
  if (!/^[a-f\d]{24}$/i.test(id)) throw new HttpError(400, 'invalid id');
  return id;
};

export function createApp({ db, redis, repo, queue, config }) {
  const app = express();
  app.use(express.json({ limit: '64kb' }));

  app.get('/health', route(async (req, res) => {
    await Promise.all([db.command({ ping: 1 }), redis.ping()]);
    res.json({ ok: true });
  }));

  app.get('/metrics', route(async (req, res) => {
    const [states, depths, outboxPending] = await Promise.all([
      db.collection('jobs').aggregate([{ $group: { _id: '$status', count: { $sum: 1 } } }]).toArray(),
      queue.depth(),
      db.collection('queue_outbox').countDocuments({ dispatched_at: null }),
    ]);
    const counts = Object.fromEntries(states.map((s) => [s._id, s.count]));
    const lines = ['# HELP djs_jobs Jobs grouped by lifecycle state', '# TYPE djs_jobs gauge'];
    for (const status of Object.values(Status)) lines.push(`djs_jobs{status="${status.toLowerCase()}"} ${counts[status] ?? 0}`);
    lines.push('# HELP djs_queue_depth Jobs waiting in Redis priority queues', '# TYPE djs_queue_depth gauge');
    for (const [priority, count] of Object.entries(depths)) lines.push(`djs_queue_depth{priority="${priority}"} ${count}`);
    lines.push('# HELP djs_outbox_pending Outbox events not yet published to Redis', '# TYPE djs_outbox_pending gauge', `djs_outbox_pending ${outboxPending}`);
    res.type('text/plain; version=0.0.4').send(`${lines.join('\n')}\n`);
  }));

  const v1 = express.Router();
  v1.use((req, res, next) => {
    req.tenantId = config.apiKeys.get(req.get('x-api-key') ?? '');
    if (!req.tenantId) return res.status(401).json({ error: 'missing or invalid x-api-key' });
    next();
  });
  v1.use(rateLimiter(redis, config.rateLimit, config.keyPrefix));

  v1.post('/jobs', route(async (req, res) => {
    const key = req.get('idempotency-key');
    if (!key) throw new HttpError(400, 'Idempotency-Key header is required');
    const spec = parseJobSpec(req.body);
    const runAt = parseRunAt(req.body.runAt);
    const requestHash = createHash('sha256').update(JSON.stringify(req.body)).digest('hex');
    try {
      const job = await repo.create({ ...spec, runAt, tenantId: req.tenantId, idempotencyKey: key, requestHash });
      res.status(201).json(view(job));
    } catch (err) {
      if (err.code !== 11000) throw err;
      const existing = await repo.findByIdempotencyKey(req.tenantId, key);
      if (existing.request_hash !== requestHash) throw new HttpError(422, 'Idempotency-Key was already used with a different request');
      res.status(200).json(view(existing));
    }
  }));

  v1.get('/jobs/:id', route(async (req, res) => {
    const job = await repo.findById(validId(req.params.id), req.tenantId);
    if (!job) throw new HttpError(404, 'job not found');
    res.json(view(job));
  }));

  v1.get('/jobs/:id/runs', route(async (req, res) => {
    const id = validId(req.params.id);
    if (!(await repo.findById(id, req.tenantId))) throw new HttpError(404, 'job not found');
    res.json((await repo.listRuns(id)).map(view));
  }));

  v1.post('/jobs/:id/cancel', route(async (req, res) => {
    const job = await repo.cancel(validId(req.params.id), req.tenantId);
    if (!job) throw new HttpError(409, 'job does not exist or has already finished');
    res.json(view(job));
  }));

  v1.get('/dead-letter', route(async (req, res) => {
    res.json((await repo.listDead(req.tenantId)).map(view));
  }));

  v1.post('/dead-letter/:id/replay', route(async (req, res) => {
    const job = await repo.replay(validId(req.params.id), req.tenantId);
    if (!job) throw new HttpError(409, 'job does not exist or is not DEAD');
    res.json(view(job));
  }));

  v1.post('/schedules', route(async (req, res) => {
    const spec = parseJobSpec(req.body);
    const { cron, timezone = 'Asia/Kolkata' } = req.body;
    let next;
    try {
      if (typeof cron !== 'string' || cron.trim().split(/\s+/).length !== 5) throw new Error();
      next = nextFire(cron, timezone);
    } catch {
      throw new HttpError(400, 'cron must be a valid 5-field expression and timezone a valid IANA zone');
    }
    const doc = {
      tenant_id: req.tenantId, type: spec.type, payload: spec.payload, priority: spec.priority,
      max_attempts: spec.maxAttempts, cron, timezone, enabled: true, next_fire_at: next,
    };
    const { insertedId } = await db.collection('schedules').insertOne({ ...doc });
    res.status(201).json(view({ _id: insertedId, ...doc }));
  }));

  v1.delete('/schedules/:id', route(async (req, res) => {
    const r = await db.collection('schedules').updateOne(
      { _id: new ObjectId(validId(req.params.id)), tenant_id: req.tenantId }, { $set: { enabled: false } });
    if (!r.matchedCount) throw new HttpError(404, 'schedule not found');
    res.status(204).end();
  }));

  v1.get('/queue', route(async (req, res) => res.json(await queue.depth())));

  app.use('/v1', v1);
  app.use((err, req, res, next) => {
    const status = err.status ?? 500;
    if (status >= 500) console.error(err);
    res.status(status).json({ error: status >= 500 ? 'internal server error' : err.message });
  });
  return app;
}
