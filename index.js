/**
 * apexgateway/index.js
 *
 * Example: Start a gateway routing /api/users/* to a user-service
 * and /api/orders/* to an order-service, with full resilience.
 */

const { Gateway } = require("./src/gateway");

const gateway = new Gateway({
  rateLimiting: {
    tiers: {
      default: { requestsPerSecond: 50,  burst: 100,  windowMs: 60_000, windowLimit: 500 },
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
    {
      path: "/api/users",
      methods: ["GET", "POST"],
      service: "user-service",
      retries: 1,
    },
    {
      path: "/api/orders/*",
      service: "order-service",
      retries: 3,
      timeoutMs: 10_000,
    },
    {
      path: "/api/search/*",
      service: "search-service",
      retries: 0,
      timeoutMs: 2000,
    },
  ],

  services: {
    "user-service": {
      strategy: "least_conn",
      upstreams: [
        { id: "user-1", url: "http://user-service-1:3001", weight: 1 },
        { id: "user-2", url: "http://user-service-2:3001", weight: 1 },
        { id: "user-3", url: "http://user-service-3:3001", weight: 1 },
      ],
      circuitBreaker: {
        failureThreshold: 0.5,
        minRequests: 10,
        cooldownMs: 15_000,
        windowSize: 20,
      },
    },
    "order-service": {
      strategy: "round_robin",
      upstreams: [
        { id: "order-1", url: "http://order-service-1:3002", weight: 2 },
        { id: "order-2", url: "http://order-service-2:3002", weight: 1 },
      ],
      circuitBreaker: {
        failureThreshold: 0.6,
        minRequests: 5,
        cooldownMs: 30_000,
      },
    },
    "search-service": {
      strategy: "p2c",
      upstreams: [
        { id: "search-1", url: "http://search-service-1:3003" },
        { id: "search-2", url: "http://search-service-2:3003" },
        { id: "search-3", url: "http://search-service-3:3003" },
        { id: "search-4", url: "http://search-service-4:3003" },
      ],
      circuitBreaker: {
        failureThreshold: 0.4,
        minRequests: 8,
        cooldownMs: 5_000,
      },
    },
  },
});

// Listen for circuit breaker events
gateway.on("circuitStateChange", ({ service, from, to }) => {
  console.error(`[ALERT] ${service} circuit: ${from} -> ${to}`);
  // In production: emit to PagerDuty / CloudWatch / your alerting pipeline
});

const PORT = process.env.PORT || 8080;
gateway.listen(PORT);

console.log(`
  ┌─────────────────────────────────────────────┐
  │          ApexGateway running                │
  │                                             │
  │  Proxy    http://localhost:${PORT}             │
  │  Admin    http://localhost:${PORT}/admin/stats │
  │  Health   http://localhost:${PORT}/admin/health│
  └─────────────────────────────────────────────┘
`);
