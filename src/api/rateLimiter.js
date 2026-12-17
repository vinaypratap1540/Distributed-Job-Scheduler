// Token bucket. It runs as a Lua script so read-refill-take is atomic across all API servers.
const SCRIPT = `
local capacity = tonumber(ARGV[1])
local rate = tonumber(ARGV[2])
local t = redis.call('TIME')
local now = tonumber(t[1]) + tonumber(t[2]) / 1000000
local b = redis.call('HMGET', KEYS[1], 'tokens', 'ts')
local tokens = tonumber(b[1]) or capacity
local ts = tonumber(b[2]) or now
tokens = math.min(capacity, tokens + (now - ts) * rate)
local allowed = 0
if tokens >= 1 then
  tokens = tokens - 1
  allowed = 1
end
redis.call('HSET', KEYS[1], 'tokens', tokens, 'ts', now)
redis.call('EXPIRE', KEYS[1], math.ceil(capacity / rate) + 1)
return allowed
`;

export function rateLimiter(redis, { capacity, refillPerSec }, prefix) {
  return async (req, res, next) => {
    try {
      const allowed = await redis.eval(SCRIPT, 1, `${prefix}:ratelimit:${req.tenantId}`, capacity, refillPerSec);
      if (allowed) return next();
      res.set('Retry-After', '1').status(429).json({ error: 'rate limit exceeded' });
    } catch (err) {
      next(err);
    }
  };
}
