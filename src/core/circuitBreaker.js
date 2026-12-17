export class CircuitOpenError extends Error {
  constructor(retryAfterMs) {
    super('circuit breaker is OPEN');
    this.retryAfterMs = retryAfterMs;
  }
}

/**
 * CLOSED -> OPEN after `failureThreshold` consecutive failures.
 * OPEN -> HALF-OPEN after `resetMs`, where a single probe call is let through.
 * The probe closes the circuit on success and re-opens it on failure.
 *
 * `isFailure(err)` decides what counts against the dependency. A bad payload or a
 * cancelled job says nothing about whether the downstream service is healthy.
 *
 * State is per worker process.
 */
export class CircuitBreaker {
  constructor({ failureThreshold = 5, resetMs = 30_000 } = {}) {
    this.failureThreshold = failureThreshold;
    this.resetMs = resetMs;
    this.failures = 0;
    this.openedAt = 0;
    this.probing = false;
  }

  async execute(fn, { isFailure = () => true } = {}) {
    let probe = false;
    if (this.openedAt) {
      const remaining = this.openedAt + this.resetMs - Date.now();
      if (remaining > 0) throw new CircuitOpenError(remaining);
      if (this.probing) throw new CircuitOpenError(1000);
      this.probing = probe = true;
    }
    try {
      const result = await fn();
      this.failures = 0;
      this.openedAt = 0;
      return result;
    } catch (err) {
      if (isFailure(err)) {
        this.failures++;
        if (probe || this.failures >= this.failureThreshold) this.openedAt = Date.now();
      }
      throw err;
    } finally {
      if (probe) this.probing = false;
    }
  }
}
