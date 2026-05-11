/**
 * apexgateway/src/load-balancer.js
 *
 * Load balancing strategies:
 *   - Round Robin
 *   - Weighted Round Robin
 *   - Least Connections
 *   - IP Hash (sticky sessions)
 *   - P2C (Power of Two Choices) — near-optimal with minimal state
 *
 * Each upstream tracks:
 *   - active connections
 *   - health status
 *   - response time EWMA
 *   - error count
 */

const crypto = require("crypto");

class Upstream {
  constructor({ id, url, weight = 1 }) {
    this.id = id;
    this.url = url;
    this.weight = weight;
    this.healthy = true;
    this.activeConnections = 0;
    this.totalRequests = 0;
    this.totalErrors = 0;
    this.latencyEwma = 0;   // exponential weighted moving average (ms)
    this._ewmaAlpha = 0.1;
  }

  recordRequest(latencyMs, success) {
    this.totalRequests++;
    if (!success) this.totalErrors++;
    this.latencyEwma = this._ewmaAlpha * latencyMs + (1 - this._ewmaAlpha) * this.latencyEwma;
  }

  errorRate() {
    if (this.totalRequests === 0) return 0;
    return this.totalErrors / this.totalRequests;
  }

  stats() {
    return {
      id: this.id,
      url: this.url,
      healthy: this.healthy,
      activeConnections: this.activeConnections,
      totalRequests: this.totalRequests,
      errorRate: this.errorRate().toFixed(4),
      latencyEwmaMs: Math.round(this.latencyEwma),
    };
  }
}

class LoadBalancer {
  /**
   * @param {object[]} upstreams  - array of { id, url, weight? }
   * @param {string}   strategy   - "round_robin" | "weighted" | "least_conn" | "ip_hash" | "p2c"
   */
  constructor(upstreams = [], strategy = "round_robin") {
    this._upstreams = upstreams.map(u => new Upstream(u));
    this.strategy = strategy;
    this._rrIndex = 0;
    this._weightedState = this._buildWeightedState();
  }

  /** Select an upstream for a request. Returns Upstream or null if all unhealthy. */
  pick(context = {}) {
    const healthy = this._upstreams.filter(u => u.healthy);
    if (healthy.length === 0) return null;

    switch (this.strategy) {
      case "round_robin":    return this._roundRobin(healthy);
      case "weighted":       return this._weightedRoundRobin(healthy);
      case "least_conn":     return this._leastConnections(healthy);
      case "ip_hash":        return this._ipHash(healthy, context.clientIp || "");
      case "p2c":            return this._powerOfTwoChoices(healthy);
      default:               return this._roundRobin(healthy);
    }
  }

  acquire(context = {}) {
    const upstream = this.pick(context);
    if (!upstream) return null;
    upstream.activeConnections++;
    return upstream;
  }

  release(upstream, latencyMs, success) {
    upstream.activeConnections = Math.max(0, upstream.activeConnections - 1);
    upstream.recordRequest(latencyMs, success);
  }

  markUnhealthy(id) {
    const u = this._find(id);
    if (u) {
      u.healthy = false;
      console.warn(`[LoadBalancer] upstream ${id} marked UNHEALTHY`);
    }
  }

  markHealthy(id) {
    const u = this._find(id);
    if (u) {
      u.healthy = true;
      console.info(`[LoadBalancer] upstream ${id} marked HEALTHY`);
    }
  }

  addUpstream(opts) {
    this._upstreams.push(new Upstream(opts));
    this._weightedState = this._buildWeightedState();
  }

  removeUpstream(id) {
    this._upstreams = this._upstreams.filter(u => u.id !== id);
    this._weightedState = this._buildWeightedState();
  }

  stats() {
    return this._upstreams.map(u => u.stats());
  }

  // ---------------------------------------------------------------- //
  //  Strategies                                                       //
  // ---------------------------------------------------------------- //

  _roundRobin(healthy) {
    const u = healthy[this._rrIndex % healthy.length];
    this._rrIndex = (this._rrIndex + 1) % healthy.length;
    return u;
  }

  _weightedRoundRobin(healthy) {
    // Smooth weighted round robin (Nginx algorithm)
    let maxWeight = -Infinity;
    let selected = null;
    const totalWeight = healthy.reduce((s, u) => s + u.weight, 0);

    for (const u of healthy) {
      const state = this._weightedState.get(u.id) || { current: 0 };
      state.current += u.weight;
      if (state.current > maxWeight) {
        maxWeight = state.current;
        selected = u;
      }
      this._weightedState.set(u.id, state);
    }
    if (selected) {
      const state = this._weightedState.get(selected.id);
      state.current -= totalWeight;
    }
    return selected || healthy[0];
  }

  _leastConnections(healthy) {
    return healthy.reduce((best, u) =>
      u.activeConnections < best.activeConnections ? u : best
    );
  }

  _ipHash(healthy, clientIp) {
    const hash = crypto.createHash("sha256").update(clientIp).digest("hex");
    const idx = parseInt(hash.slice(0, 8), 16) % healthy.length;
    return healthy[idx];
  }

  _powerOfTwoChoices(healthy) {
    if (healthy.length === 1) return healthy[0];
    // Pick 2 random candidates, choose the one with fewer active connections
    const i = Math.floor(Math.random() * healthy.length);
    let j = Math.floor(Math.random() * (healthy.length - 1));
    if (j >= i) j++;
    const a = healthy[i];
    const b = healthy[j];
    // Tiebreak by latency EWMA
    if (a.activeConnections !== b.activeConnections) {
      return a.activeConnections < b.activeConnections ? a : b;
    }
    return a.latencyEwma <= b.latencyEwma ? a : b;
  }

  _buildWeightedState() {
    const map = new Map();
    for (const u of this._upstreams) {
      map.set(u.id, { current: 0 });
    }
    return map;
  }

  _find(id) {
    return this._upstreams.find(u => u.id === id);
  }
}

module.exports = { LoadBalancer, Upstream };
