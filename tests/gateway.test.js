/**
 * apexgateway/tests/gateway.test.js
 *
 * Tests: circuit breaker state machine, rate limiter accuracy,
 * load balancer strategy correctness, route matching.
 */

const { CircuitBreaker, State } = require("../src/circuit-breaker");
const { RateLimiter, TokenBucket, SlidingWindowRateLimiter } = require("../src/rate-limiter");
const { LoadBalancer } = require("../src/load-balancer");

// --- simple async test runner ---
const tests = [];
const test = (name, fn) => tests.push({ name, fn });

async function runAll() {
  let passed = 0, failed = 0;
  for (const { name, fn } of tests) {
    try {
      await fn();
      console.log(`  ✓ ${name}`);
      passed++;
    } catch (e) {
      console.error(`  ✗ ${name}`);
      console.error(`    ${e.message}`);
      failed++;
    }
  }
  console.log(`\n  ${passed} passed, ${failed} failed\n`);
  if (failed > 0) process.exit(1);
}

const assert = (cond, msg) => { if (!cond) throw new Error(msg || "assertion failed"); };
const assertEqual = (a, b, msg) => {
  if (a !== b) throw new Error(msg || `expected ${JSON.stringify(b)}, got ${JSON.stringify(a)}`);
};
const sleep = ms => new Promise(r => setTimeout(r, ms));

// ============================================================ //
//  Circuit Breaker                                             //
// ============================================================ //

test("circuit breaker: starts CLOSED", () => {
  const cb = new CircuitBreaker({ name: "test" });
  assertEqual(cb.state, State.CLOSED);
  assert(cb.isCallAllowed());
});

test("circuit breaker: trips to OPEN after failure threshold", async () => {
  const cb = new CircuitBreaker({ name: "trip", failureThreshold: 0.5, minRequests: 4, windowSize: 10 });
  // 4 failures -> rate = 1.0 >= 0.5
  for (let i = 0; i < 4; i++) {
    try { await cb.call(() => Promise.reject(new Error("fail"))); } catch {}
  }
  assertEqual(cb.state, State.OPEN);
  assert(!cb.isCallAllowed(), "should reject while OPEN");
});

test("circuit breaker: OPEN -> HALF_OPEN after cooldown", async () => {
  const cb = new CircuitBreaker({ name: "cooldown", failureThreshold: 0.5, minRequests: 2, cooldownMs: 50 });
  for (let i = 0; i < 2; i++) {
    try { await cb.call(() => Promise.reject(new Error("fail"))); } catch {}
  }
  assertEqual(cb.state, State.OPEN);
  await sleep(60);
  assert(cb.isCallAllowed(), "should allow probe after cooldown");
});

test("circuit breaker: HALF_OPEN -> CLOSED on success", async () => {
  const cb = new CircuitBreaker({ name: "recover", failureThreshold: 0.5, minRequests: 2,
                                   cooldownMs: 30, halfOpenMaxCalls: 2 });
  for (let i = 0; i < 2; i++) {
    try { await cb.call(() => Promise.reject(new Error("fail"))); } catch {}
  }
  await sleep(40); // trip cooldown
  // Two successful probes -> CLOSED
  await cb.call(() => Promise.resolve("ok"));
  await cb.call(() => Promise.resolve("ok"));
  assertEqual(cb.state, State.CLOSED);
});

test("circuit breaker: HALF_OPEN -> OPEN on probe failure", async () => {
  const cb = new CircuitBreaker({ name: "reopen", failureThreshold: 0.5, minRequests: 2,
                                   cooldownMs: 30, halfOpenMaxCalls: 3 });
  for (let i = 0; i < 2; i++) {
    try { await cb.call(() => Promise.reject(new Error("fail"))); } catch {}
  }
  await sleep(40);
  try { await cb.call(() => Promise.reject(new Error("probe fail"))); } catch {}
  assertEqual(cb.state, State.OPEN);
});

test("circuit breaker: wraps return value correctly", async () => {
  const cb = new CircuitBreaker({ name: "wrap" });
  const result = await cb.call(() => Promise.resolve(42));
  assertEqual(result, 42);
});

// ============================================================ //
//  Token Bucket                                                //
// ============================================================ //

test("token bucket: allows up to capacity", () => {
  const tb = new TokenBucket({ capacity: 5, refillRate: 1 });
  for (let i = 0; i < 5; i++) assert(tb.consume(), `should allow #${i}`);
  assert(!tb.consume(), "should deny when empty");
});

test("token bucket: refills over time", async () => {
  const tb = new TokenBucket({ capacity: 10, refillRate: 100 }); // 100 tokens/sec
  for (let i = 0; i < 10; i++) tb.consume();
  assert(!tb.consume());
  await sleep(20); // ~2 tokens refilled
  assert(tb.consume());
});

// ============================================================ //
//  Sliding Window Rate Limiter                                 //
// ============================================================ //

test("sliding window: allows up to limit", () => {
  const sw = new SlidingWindowRateLimiter({ limit: 3, windowMs: 1000 });
  assert(sw.allow().allowed);
  assert(sw.allow().allowed);
  assert(sw.allow().allowed);
  assert(!sw.allow().allowed, "4th request should be denied");
});

test("sliding window: resets after window", async () => {
  const sw = new SlidingWindowRateLimiter({ limit: 2, windowMs: 50 });
  sw.allow(); sw.allow();
  assert(!sw.allow().allowed);
  await sleep(60);
  assert(sw.allow().allowed, "should allow after window reset");
});

// ============================================================ //
//  RateLimiter combined                                        //
// ============================================================ //

test("rate limiter: different keys are independent", () => {
  const rl = new RateLimiter({
    tiers: { default: { requestsPerSecond: 1, burst: 2, windowMs: 1000, windowLimit: 2 } }
  });
  assert(rl.check("alice").allowed);
  assert(rl.check("alice").allowed);
  assert(!rl.check("alice").allowed, "alice exhausted");
  assert(rl.check("bob").allowed, "bob should still be allowed");
  rl.destroy();
});

test("rate limiter: returns correct headers data", () => {
  const rl = new RateLimiter({
    tiers: { premium: { requestsPerSecond: 100, burst: 200, windowMs: 60000, windowLimit: 1000 } }
  });
  const result = rl.check("user1", "premium");
  assert(result.allowed);
  assert(typeof result.remaining === "number");
  assert(typeof result.resetAt === "number");
  rl.destroy();
});

// ============================================================ //
//  Load Balancer                                               //
// ============================================================ //

test("load balancer: round robin distributes evenly", () => {
  const lb = new LoadBalancer([
    { id: "a", url: "http://a" },
    { id: "b", url: "http://b" },
    { id: "c", url: "http://c" },
  ], "round_robin");
  const counts = { a: 0, b: 0, c: 0 };
  for (let i = 0; i < 12; i++) {
    const u = lb.pick();
    counts[u.id]++;
  }
  assertEqual(counts.a, 4);
  assertEqual(counts.b, 4);
  assertEqual(counts.c, 4);
});

test("load balancer: least connections picks the one with fewer", () => {
  const lb = new LoadBalancer([
    { id: "a", url: "http://a" },
    { id: "b", url: "http://b" },
  ], "least_conn");
  const ua = lb.acquire();
  // b should now have 0 conns, a has 1
  const next = lb.pick();
  assertEqual(next.id, "b");
  lb.release(ua, 10, true);
});

test("load balancer: unhealthy upstreams are excluded", () => {
  const lb = new LoadBalancer([
    { id: "a", url: "http://a" },
    { id: "b", url: "http://b" },
  ], "round_robin");
  lb.markUnhealthy("a");
  for (let i = 0; i < 5; i++) {
    const u = lb.pick();
    assertEqual(u.id, "b", "only b should be picked");
  }
});

test("load balancer: ip_hash is sticky per IP", () => {
  const lb = new LoadBalancer([
    { id: "a", url: "http://a" },
    { id: "b", url: "http://b" },
    { id: "c", url: "http://c" },
  ], "ip_hash");
  const picks = new Set();
  for (let i = 0; i < 10; i++) {
    picks.add(lb.pick({ clientIp: "192.168.1.1" }).id);
  }
  assertEqual(picks.size, 1, "same IP should always hit same upstream");
});

test("load balancer: p2c prefers less loaded upstream", () => {
  const lb = new LoadBalancer([
    { id: "a", url: "http://a" },
    { id: "b", url: "http://b" },
  ], "p2c");
  // Manually inflate b's connections
  const upstreams = lb._upstreams;
  upstreams.find(u => u.id === "b").activeConnections = 100;
  // p2c should consistently pick a
  let pickedA = 0;
  for (let i = 0; i < 20; i++) {
    if (lb.pick().id === "a") pickedA++;
  }
  assert(pickedA >= 15, `expected mostly 'a', got ${pickedA}/20`);
});

// run
console.log("\n  ApexGateway test suite\n");
runAll();
