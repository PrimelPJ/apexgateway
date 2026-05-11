# apexgateway

A production-grade API gateway with circuit breaking, adaptive rate limiting, and multi-strategy load balancing. Zero dependencies.

```
                          ┌──────────────────────────────────┐
  Clients                 │          ApexGateway             │
  ──────                  │                                  │
                          │  ┌────────────────────────────┐ │
  ┌────────┐   HTTP       │  │   Rate Limiter             │ │
  │browser │─────────────►│  │                            │ │
  └────────┘              │  │  Token Bucket  +           │ │
                          │  │  Sliding Window            │ │
  ┌────────┐              │  │  (per API key / IP)        │ │
  │mobile  │─────────────►│  │  ──► 429 if exceeded       │ │
  └────────┘              │  └────────────┬───────────────┘ │
                          │               │                  │
  ┌────────┐              │  ┌────────────▼───────────────┐ │
  │service │─────────────►│  │   Route Matcher            │ │
  └────────┘              │  │                            │ │
                          │  │  /api/users/{id}  ──► A   │ │
                          │  │  /api/orders/*    ──► B   │ │
                          │  │  /api/search/*    ──► C   │ │
                          │  └────────────┬───────────────┘ │
                          │               │                  │
                          │  ┌────────────▼───────────────┐ │
                          │  │   Load Balancer            │ │
                          │  │                            │ │
                          │  │  round_robin / weighted /  │ │
                          │  │  least_conn / ip_hash /    │ │
                          │  │  p2c (power of 2 choices)  │ │
                          │  └────────────┬───────────────┘ │
                          │               │                  │
                          │  ┌────────────▼───────────────┐ │
                          │  │   Circuit Breaker          │ │
                          │  │                            │ │
                          │  │   CLOSED ──► OPEN          │ │
                          │  │      ▲         │           │ │
                          │  │      └─HALF_OPEN◄──cooldown│ │
                          │  │                            │ │
                          │  │   Sliding window failure   │ │
                          │  │   rate tracking            │ │
                          │  └────────────┬───────────────┘ │
                          │               │                  │
                          └───────────────┼──────────────────┘
                                          │
              ┌───────────────────────────┼────────────────────────────┐
              │                           │                            │
  ┌───────────▼──────┐    ┌──────────────▼──────┐    ┌───────────────▼───┐
  │  user-service    │    │  order-service       │    │  search-service   │
  │  :3001 (x3)      │    │  :3002 (x2)          │    │  :3003 (x4)       │
  └──────────────────┘    └─────────────────────┘    └───────────────────┘
```

## What it implements

### Circuit Breaker
Trips to **OPEN** when failure rate in a sliding window exceeds a configurable threshold. After a cooldown, transitions to **HALF_OPEN** and sends probe requests. If probes succeed, closes the circuit. If they fail, reopens immediately.

Uses a ring-buffer sliding window for O(1) updates — no unbounded state growth under sustained load.

### Rate Limiter
Hybrid of **Token Bucket** (controls burst) and **Sliding Window** (smooths request rate over time). Per-key tracking means one abusive client never affects another. Supports tiers (`default`, `premium`, etc.) with different limits.

Designed to be drop-in replaceable with a Redis-backed Lua script implementation for distributed rate limiting across gateway nodes.

### Load Balancer
Five strategies — switch at config time, no restarts:

| Strategy | Best for |
|----------|----------|
| `round_robin` | Homogeneous upstreams, stateless requests |
| `weighted` | Mixed-capacity upstreams (smooth Nginx algorithm) |
| `least_conn` | Long-lived requests with variable processing time |
| `ip_hash` | Sticky sessions — same client always hits same upstream |
| `p2c` | High-throughput; near-optimal with O(1) overhead per request |

Each upstream tracks active connections, total requests, error rate, and a latency EWMA for observability.

### Proxy
- Retry with **exponential backoff** (configurable per route)
- **Per-route timeouts**
- **Request/response header manipulation** (X-Forwarded-For, X-Trace-Id, etc.)
- Distributed tracing header propagation (B3, W3C TraceContext)
- Path rewriting and param extraction (`/api/users/{userId}`)
- Structured **JSON access logs** to stdout

## Quick start

```bash
# No dependencies — pure Node.js stdlib
node index.js

# Run tests
node tests/gateway.test.js

# Admin API
curl http://localhost:8080/admin/stats
curl http://localhost:8080/admin/health
```

## Configuration

```js
const gateway = new Gateway({
  rateLimiting: {
    tiers: {
      default: { requestsPerSecond: 50, burst: 100, windowMs: 60_000, windowLimit: 500 },
      premium: { requestsPerSecond: 500, burst: 1000, windowMs: 60_000, windowLimit: 5000 },
    },
  },
  routes: [
    {
      path: "/api/users/{userId}",
      methods: ["GET", "PUT", "DELETE"],
      service: "user-service",
      retries: 2,
      timeoutMs: 5000,
    },
  ],
  services: {
    "user-service": {
      strategy: "least_conn",
      upstreams: [
        { id: "user-1", url: "http://user-service-1:3001" },
        { id: "user-2", url: "http://user-service-2:3001" },
      ],
      circuitBreaker: {
        failureThreshold: 0.5,   // trip at 50% failure rate
        minRequests: 10,         // need at least 10 samples
        cooldownMs: 15_000,      // stay open for 15s
        windowSize: 20,          // sliding window of 20 requests
      },
    },
  },
});

gateway.on("circuitStateChange", ({ service, from, to }) => {
  // emit to PagerDuty / CloudWatch / your alerting pipeline
});

gateway.listen(8080);
```

## Response headers

Every proxied response includes:

```
X-Request-Id: <uuid>          unique request identifier
X-Trace-Id: <trace-id>        propagated or generated trace ID
X-RateLimit-Remaining: 94     remaining tokens in current window
X-RateLimit-Reset: 1716412800 window reset timestamp
X-Upstream: user-service-2    which upstream served the request
```

## Admin API

```
GET /admin/stats    Circuit states, upstream health, rate limiter stats, request counters
GET /admin/health   Liveness probe
```

## Test results

```
  ApexGateway test suite

  ✓ circuit breaker: starts CLOSED
  ✓ circuit breaker: trips to OPEN after failure threshold
  ✓ circuit breaker: OPEN -> HALF_OPEN after cooldown
  ✓ circuit breaker: HALF_OPEN -> CLOSED on success
  ✓ circuit breaker: HALF_OPEN -> OPEN on probe failure
  ✓ circuit breaker: wraps return value correctly
  ✓ token bucket: allows up to capacity
  ✓ token bucket: refills over time
  ✓ sliding window: allows up to limit
  ✓ sliding window: resets after window
  ✓ rate limiter: different keys are independent
  ✓ rate limiter: returns correct headers data
  ✓ load balancer: round robin distributes evenly
  ✓ load balancer: least connections picks the one with fewer
  ✓ load balancer: unhealthy upstreams are excluded
  ✓ load balancer: ip_hash is sticky per IP
  ✓ load balancer: p2c prefers less loaded upstream

  17 passed, 0 failed
```

## Architecture

| Component | File | Responsibility |
|-----------|------|---------------|
| `CircuitBreaker` | `src/circuit-breaker.js` | State machine, sliding window failure tracking |
| `RateLimiter` | `src/rate-limiter.js` | Token bucket + sliding window hybrid, per-key |
| `LoadBalancer` | `src/load-balancer.js` | 5 strategies, upstream health, latency EWMA |
| `Gateway` | `src/gateway.js` | Routing, proxy, retry, tracing, access log |

## Extending

- **Redis rate limiter**: replace `this._keys` Map with Redis `EVALSHA` Lua scripts for multi-instance consistency
- **Health checks**: add a background poller calling `balancer.markHealthy/Unhealthy` based on `/health` responses
- **mTLS**: swap `http.request` for `https.request` with client certificate options
- **Metrics**: hook `gateway.on(...)` events into Prometheus counters/histograms
