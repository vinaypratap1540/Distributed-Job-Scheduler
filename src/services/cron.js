import parser from 'cron-parser';

export function nextFire(expr, timezone, from = new Date()) {
  return parser.parseExpression(expr, { tz: timezone, currentDate: from }).next().toDate();
}

/** Turns due cron schedules into ordinary jobs, once per fire time. */
export class CronService {
  constructor({ db, repo }) {
    this.schedules = db.collection('schedules');
    this.repo = repo;
  }

  async tick() {
    const due = await this.schedules.find({ enabled: true, next_fire_at: { $lte: new Date() } }).limit(100).toArray();
    for (const s of due) {
      try {
        await this.repo.create({
          tenantId: s.tenant_id, type: s.type, payload: s.payload, priority: s.priority,
          maxAttempts: s.max_attempts, scheduleId: s._id, fireAt: s.next_fire_at,
        });
      } catch (err) {
        // 11000 = another scheduler already created the job for this fire time.
        if (err.code !== 11000) throw err;
      }
      // Compare-and-set: advance only if nobody else has advanced it already.
      await this.schedules.updateOne(
        { _id: s._id, next_fire_at: s.next_fire_at },
        { $set: { next_fire_at: nextFire(s.cron, s.timezone) } },
      );
    }
    return due.length;
  }
}
