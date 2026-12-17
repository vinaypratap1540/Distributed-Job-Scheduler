import { setTimeout as sleep } from 'node:timers/promises';
import { backoffMs } from '../core/backoff.js';
import { CircuitBreaker, CircuitOpenError } from '../core/circuitBreaker.js';
import { Status } from '../core/stateMachine.js';
import { NonRetryableError } from '../handlers/index.js';

export class Worker {
  constructor({ id, repo, handlers, leaseMs, retry, breaker }) {
    Object.assign(this, { id, repo, handlers, leaseMs, retry, breakerOptions: breaker });
    this.running = false;
    this.loops = [];
    this.breakers = new Map();
  }

  /** Each slot gets its own queue connection, because a blocking pop occupies a connection. */
  start(makeQueue, concurrency) {
    this.running = true;
    this.loops = Array.from({ length: concurrency }, () => this.#loop(makeQueue()));
  }

  /** Graceful shutdown: stop taking new jobs, let the current ones finish. */
  async stop() {
    this.running = false;
    await Promise.all(this.loops);
  }

  async #loop(queue) {
    while (this.running) {
      try {
        const item = await queue.pop(1);
        if (item) await this.process(item);
      } catch (err) {
        console.error(`[${this.id}]`, err);
        await sleep(1000);
      }
    }
    queue.redis.disconnect();
  }

  async process({ id, tenantId }) {
    let leaseStart = Date.now();
    const job = await this.repo.start(id, tenantId, this.id, this.leaseMs);
    if (!job) return; // cancelled, or another worker claimed it first

    const controller = new AbortController();
    // Watchdog: a heartbeat that fails is easy to notice, one that simply hangs is not.
    // If the lease has not been renewed in time by our own clock, stop working.
    let watchdog;
    const armWatchdog = () => {
      clearTimeout(watchdog);
      watchdog = setTimeout(
        () => controller.abort(new Error('lease uncertain')),
        Math.max(0, leaseStart + this.leaseMs * 0.9 - Date.now()),
      );
    };
    armWatchdog();

    let beating = false;
    const timer = setInterval(async () => {
      if (beating || controller.signal.aborted) return;
      beating = true;
      const sentAt = Date.now();
      try {
        const current = await this.repo.heartbeat(job, this.leaseMs);
        if (!current) controller.abort(new Error('lease lost'));
        else if (current.cancel_requested) controller.abort(new Error('cancelled'));
        else if (!controller.signal.aborted) {
          leaseStart = sentAt;
          armWatchdog();
        }
      } catch (err) {
        console.error(`[${this.id}] heartbeat failed, stopping work:`, err.message);
        controller.abort(new Error('lease uncertain'));
      } finally {
        beating = false;
      }
    }, Math.max(100, Math.floor(this.leaseMs / 3)));

    try {
      const handler = this.handlers.get(job.type);
      if (!handler) throw new NonRetryableError(`no handler for type "${job.type}"`);
      await this.#breakerFor(job.type).execute(
        () => handler.execute(job, { signal: controller.signal }),
        { isFailure: (err) => !(err instanceof NonRetryableError) && !controller.signal.aborted },
      );
      controller.signal.throwIfAborted();
      await this.repo.finish(job, Status.SUCCEEDED);
    } catch (err) {
      await this.#handleFailure(job, err, controller.signal);
    } finally {
      clearInterval(timer);
      clearTimeout(watchdog);
    }
  }

  #breakerFor(type) {
    if (!this.breakers.has(type)) this.breakers.set(type, new CircuitBreaker(this.breakerOptions));
    return this.breakers.get(type);
  }

  async #handleFailure(job, err, signal) {
    if (signal.aborted) {
      if (signal.reason.message === 'cancelled') await this.repo.finish(job, Status.CANCELLED);
      return; // lease lost or uncertain: touch nothing, the reaper decides
    }
    const error = err.message;
    if (err instanceof CircuitOpenError) {
      // The handler never ran, so this must not use up one of the job's attempts.
      const runAt = new Date(Date.now() + err.retryAfterMs + Math.floor(Math.random() * 1000));
      await this.repo.finish(job, Status.PENDING, { error, runAt, deferred: true });
    } else if (err instanceof NonRetryableError || job.attempts >= job.max_attempts) {
      await this.repo.finish(job, Status.DEAD, { error });
    } else {
      const runAt = new Date(Date.now() + backoffMs(job.attempts, this.retry));
      await this.repo.finish(job, Status.PENDING, { error, runAt });
    }
  }
}
