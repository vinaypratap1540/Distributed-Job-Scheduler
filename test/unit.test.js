import assert from 'node:assert/strict';
import { test } from 'node:test';
import { backoffMs } from '../src/core/backoff.js';
import { assertTransition } from '../src/core/stateMachine.js';
import { nextFire } from '../src/services/cron.js';
import { CircuitBreaker } from '../src/core/circuitBreaker.js';

test('state machine allows legal transitions', () => {
  assert.equal(assertTransition('PENDING', 'QUEUED'), 'QUEUED');
  assert.equal(assertTransition('RUNNING', 'PENDING'), 'PENDING');
});

test('state machine rejects illegal transitions', () => {
  assert.throws(() => assertTransition('SUCCEEDED', 'RUNNING'));
  assert.throws(() => assertTransition('PENDING', 'SUCCEEDED'));
});

test('backoff grows exponentially and respects the cap', () => {
  const opts = { baseMs: 1000, capMs: 10_000 };
  assert.equal(backoffMs(1, opts, () => 0.5), 1000);
  assert.equal(backoffMs(3, opts, () => 0.5), 4000);
  assert.equal(backoffMs(20, opts, () => 0.5), 5000);
});

test('cron respects the timezone', () => {
  const next = nextFire('0 9 * * *', 'Asia/Kolkata', new Date('2026-01-01T00:00:00Z'));
  assert.equal(next.toISOString(), '2026-01-01T03:30:00.000Z');
});

test('circuit breaker opens after threshold and permits a half-open probe', async () => {
  const breaker = new CircuitBreaker({ failureThreshold: 2, resetMs: 5 });
  await assert.rejects(() => breaker.execute(async () => { throw new Error('down'); }));
  await assert.rejects(() => breaker.execute(async () => { throw new Error('down'); }));
  await assert.rejects(() => breaker.execute(async () => 'should not run'), /OPEN/);
  await new Promise((resolve) => setTimeout(resolve, 8));
  assert.equal(await breaker.execute(async () => 'recovered'), 'recovered');
});
