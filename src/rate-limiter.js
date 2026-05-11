/**
 * apexgateway/src/rate-limiter.js
 *
 * Hybrid rate limiter combining:
 *   1. Token Bucket     — controls burst capacity
 *   2. Sliding Window   — enforces requests-per-window smoothly
 *
 * Per-key limiting (by IP, API key, user ID, etc.)
 * Supports multiple tiers with different limits.
 *
 * Designed to be backed by an in-process store here;
 * in production, swap the store for Redis with Lua scripts
 * for distributed rate limiting across gateway instances.
 */

class TokenBucket {
  constructor({ capacity, refillRate }) {
    this.capacity = capacity;          // max tokens
    this.refillRate = refillRate;      // tokens per second
    this.tokens = capacity;
    this.lastRefill = Date.now();
  }

  consume(n = 1) {
    this._refill();
    if (this.tokens < n) return false;
    this.tokens -= n;
    return true;
  }

  _refill() {
    const now = Date.now();
    const elapsed = (now - this.lastRefill) / 1000;
    this.tokens = Math.min(this.capacity, this.tokens + elapsed * this.refillRate);
    this.lastRefill = now;
  }

  remaining() {
    this._refill();
    return Math.floor(this.tokens);
  }
}

class SlidingWindowRateLimiter {
  /**
   * @param {number} limit     - max requests per window
   * @param {number} windowMs  - window size in ms
   */
  constructor({ limit, windowMs }) {
    this.limit = limit;
    this.windowMs = windowMs;
    this._timestamps = []; // sorted ascending
  }

  allow() {
    const now = Date.now();
    const cutoff = now - this.windowMs;
    // Evict old entries
    let lo = 0;
    while (lo < this._timestamps.length && this._timestamps[lo] <= cutoff) lo++;
    this._timestamps = this._timestamps.slice(lo);

    if (this._timestamps.length >= this.limit) {
      return { allowed: false, retryAfter: this._timestamps[0] + this.windowMs - now };
    }
    this._timestamps.push(now);
    return { allowed: true, retryAfter: 0 };
  }

  remaining() {
    const now = Date.now();
    const cutoff = now - this.windowMs;
    const active = this._timestamps.filter(t => t > cutoff).length;
    return Math.max(0, this.limit - active);
  }
}

/**
 * RateLimiter ties bucket + sliding window per identity key.
 */
class RateLimiter {
  /**
   * @param {object} config
   * @param {object} config.tiers  - named tiers: { default, premium, ... }
   *   Each tier: { requestsPerSecond, burst, windowMs, windowLimit }
   */
  constructor(config = {}) {
    this._tiers = config.tiers || {
      default: { requestsPerSecond: 10, burst: 20, windowMs: 60_000, windowLimit: 100 },
      premium: { requestsPerSecond: 100, burst: 200, windowMs: 60_000, windowLimit: 1000 },
    };
    // key -> { bucket, window, tier }
    this._keys = new Map();
    this._cleanupInterval = setInterval(() => this._cleanup(), 60_000);
    this._cleanupInterval.unref();
  }

  /**
   * Check if a request is allowed.
   * @param {string} key      - identity (IP, API key, user ID)
   * @param {string} tier     - tier name
   * @param {number} tokens   - tokens to consume (default 1)
   * @returns {{ allowed: boolean, remaining: number, retryAfter: number, resetAt: number }}
   */
  check(key, tier = "default", tokens = 1) {
    const tierCfg = this._tiers[tier] || this._tiers.default;
    let entry = this._keys.get(key);

    if (!entry) {
      entry = {
        bucket: new TokenBucket({
          capacity: tierCfg.burst,
          refillRate: tierCfg.requestsPerSecond,
        }),
        window: new SlidingWindowRateLimiter({
          limit: tierCfg.windowLimit,
          windowMs: tierCfg.windowMs,
        }),
        tier,
        lastSeen: Date.now(),
      };
      this._keys.set(key, entry);
    }

    entry.lastSeen = Date.now();

    // Both must pass
    const windowResult = entry.window.allow();
    const bucketAllowed = entry.bucket.consume(tokens);

    if (!windowResult.allowed || !bucketAllowed) {
      return {
        allowed: false,
        remaining: Math.min(entry.bucket.remaining(), entry.window.remaining()),
        retryAfter: windowResult.retryAfter || Math.ceil(tokens / tierCfg.requestsPerSecond * 1000),
        resetAt: Date.now() + tierCfg.windowMs,
        key,
        tier,
      };
    }

    return {
      allowed: true,
      remaining: Math.min(entry.bucket.remaining(), entry.window.remaining()),
      retryAfter: 0,
      resetAt: Date.now() + tierCfg.windowMs,
      key,
      tier,
    };
  }

  /**
   * Middleware for Express/Fastify-style frameworks.
   * @param {Function} keyExtractor  - fn(req) -> string
   * @param {Function} tierExtractor - fn(req) -> string
   */
  middleware(keyExtractor = (req) => req.ip, tierExtractor = () => "default") {
    return (req, res, next) => {
      const key = keyExtractor(req);
      const tier = tierExtractor(req);
      const result = this.check(key, tier);

      res.setHeader("X-RateLimit-Limit", this._tiers[tier]?.windowLimit || 100);
      res.setHeader("X-RateLimit-Remaining", result.remaining);
      res.setHeader("X-RateLimit-Reset", result.resetAt);

      if (!result.allowed) {
        res.setHeader("Retry-After", Math.ceil(result.retryAfter / 1000));
        return res.status(429).json({
          error: "Too Many Requests",
          retryAfter: result.retryAfter,
          tier,
        });
      }
      next();
    };
  }

  _cleanup() {
    const staleAfter = 5 * 60 * 1000; // 5 min
    const now = Date.now();
    for (const [key, entry] of this._keys) {
      if (now - entry.lastSeen > staleAfter) {
        this._keys.delete(key);
      }
    }
  }

  stats() {
    return {
      trackedKeys: this._keys.size,
      tiers: Object.keys(this._tiers),
    };
  }

  destroy() {
    clearInterval(this._cleanupInterval);
  }
}

module.exports = { RateLimiter, TokenBucket, SlidingWindowRateLimiter };
