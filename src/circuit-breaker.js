/**
 * apexgateway/src/circuit-breaker.js
 *
 * Circuit Breaker pattern for resilient upstream calls.
 *
 * State machine:
 *   CLOSED   -> (failure rate exceeds threshold) -> OPEN
 *   OPEN     -> (after cooldown period)          -> HALF_OPEN
 *   HALF_OPEN -> (probe succeeds)                -> CLOSED
 *   HALF_OPEN -> (probe fails)                   -> OPEN
 *
 * Uses a sliding window (ring buffer) to track success/failure rates
 * without unbounded memory growth.
 */

const EventEmitter = require("events");

const State = Object.freeze({
  CLOSED: "CLOSED",
  OPEN: "OPEN",
  HALF_OPEN: "HALF_OPEN",
});

class SlidingWindowCounter {
  constructor(windowSize = 20) {
    this.windowSize = windowSize;
    this._buffer = new Array(windowSize).fill(null); // null = empty slot
    this._pos = 0;
    this._total = 0;
    this._failures = 0;
  }

  record(success) {
    const old = this._buffer[this._pos];
    if (old !== null) {
      this._total--;
      if (!old) this._failures--;
    }
    this._buffer[this._pos] = success;
    this._total++;
    if (!success) this._failures++;
    this._pos = (this._pos + 1) % this.windowSize;
  }

  failureRate() {
    if (this._total === 0) return 0;
    return this._failures / this._total;
  }

  get total() { return this._total; }
  get failures() { return this._failures; }

  reset() {
    this._buffer.fill(null);
    this._pos = 0;
    this._total = 0;
    this._failures = 0;
  }
}

class CircuitBreaker extends EventEmitter {
  /**
   * @param {object} options
   * @param {string} options.name           - Identifier for this breaker
   * @param {number} options.failureThreshold  - Failure rate (0-1) to trip (default 0.5)
   * @param {number} options.minRequests       - Min requests before tripping (default 10)
   * @param {number} options.cooldownMs        - Open state duration in ms (default 10000)
   * @param {number} options.windowSize        - Sliding window size (default 20)
   * @param {number} options.halfOpenMaxCalls  - Probe calls allowed in HALF_OPEN (default 3)
   */
  constructor(options = {}) {
    super();
    this.name = options.name || "default";
    this.failureThreshold = options.failureThreshold ?? 0.5;
    this.minRequests = options.minRequests ?? 10;
    this.cooldownMs = options.cooldownMs ?? 10_000;
    this.windowSize = options.windowSize ?? 20;
    this.halfOpenMaxCalls = options.halfOpenMaxCalls ?? 3;

    this._state = State.CLOSED;
    this._window = new SlidingWindowCounter(this.windowSize);
    this._openedAt = null;
    this._halfOpenCalls = 0;
    this._consecutiveSuccesses = 0;
  }

  get state() { return this._state; }

  isCallAllowed() {
    const now = Date.now();
    switch (this._state) {
      case State.CLOSED:
        return true;
      case State.OPEN:
        if (now - this._openedAt >= this.cooldownMs) {
          this._transitionTo(State.HALF_OPEN);
          return true;
        }
        return false;
      case State.HALF_OPEN:
        return this._halfOpenCalls < this.halfOpenMaxCalls;
      default:
        return false;
    }
  }

  /**
   * Wrap an async function call with circuit-breaker protection.
   * @param {Function} fn - async function to call
   * @returns {Promise<any>}
   */
  async call(fn) {
    if (!this.isCallAllowed()) {
      const err = new Error(`Circuit breaker [${this.name}] is OPEN`);
      err.code = "CIRCUIT_OPEN";
      throw err;
    }

    if (this._state === State.HALF_OPEN) {
      this._halfOpenCalls++;
    }

    const start = Date.now();
    try {
      const result = await fn();
      this._onSuccess(Date.now() - start);
      return result;
    } catch (err) {
      this._onFailure(Date.now() - start, err);
      throw err;
    }
  }

  _onSuccess(latencyMs) {
    this._window.record(true);
    if (this._state === State.HALF_OPEN) {
      this._consecutiveSuccesses++;
      if (this._consecutiveSuccesses >= this.halfOpenMaxCalls) {
        this._transitionTo(State.CLOSED);
      }
    }
    this.emit("success", { latencyMs, state: this._state });
  }

  _onFailure(latencyMs, error) {
    this._window.record(false);
    if (this._state === State.HALF_OPEN) {
      this._transitionTo(State.OPEN);
    } else if (this._state === State.CLOSED) {
      const rate = this._window.failureRate();
      if (this._window.total >= this.minRequests && rate >= this.failureThreshold) {
        this._transitionTo(State.OPEN);
      }
    }
    this.emit("failure", { latencyMs, error: error.message, state: this._state });
  }

  _transitionTo(newState) {
    const prev = this._state;
    this._state = newState;
    if (newState === State.OPEN) {
      this._openedAt = Date.now();
    }
    if (newState === State.CLOSED) {
      this._window.reset();
      this._consecutiveSuccesses = 0;
    }
    if (newState === State.HALF_OPEN) {
      this._halfOpenCalls = 0;
      this._consecutiveSuccesses = 0;
    }
    this.emit("stateChange", { from: prev, to: newState, name: this.name });
  }

  stats() {
    return {
      name: this.name,
      state: this._state,
      failureRate: this._window.failureRate().toFixed(3),
      totalRequests: this._window.total,
      failures: this._window.failures,
      openedAt: this._openedAt,
      cooldownRemaining: this._state === State.OPEN
        ? Math.max(0, this.cooldownMs - (Date.now() - this._openedAt))
        : null,
    };
  }
}

module.exports = { CircuitBreaker, State };
