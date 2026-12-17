/** Exponential backoff with full jitter: random(0, min(cap, base * 2^attempt)). */
export function backoffMs(attempt, { baseMs, capMs }, random = Math.random) {
  return Math.floor(random() * Math.min(capMs, baseMs * 2 ** attempt));
}
