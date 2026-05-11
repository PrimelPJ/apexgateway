/**
 * apexgateway/src/gateway.js
 *
 * Core gateway: request routing, middleware pipeline, proxy forwarding.
 *
 * Pipeline per request:
 *   Receive -> Rate Limit -> Auth -> Route Match ->
 *   Load Balance -> Circuit Breaker -> Proxy -> Transform -> Respond
 *
 * Features:
 *   - YAML/JSON route config with path params and wildcards
 *   - Per-route middleware overrides
 *   - Request/response header manipulation
 *   - Retry with exponential backoff
 *   - Distributed tracing headers (B3 / W3C TraceContext)
 *   - Structured access log (JSON)
 *   - Health check endpoint
 *   - Admin API (/admin/...)
 */

const http = require("http");
const https = require("https");
const { URL } = require("url");
const crypto = require("crypto");
const EventEmitter = require("events");

const { CircuitBreaker } = require("./circuit-breaker");
const { RateLimiter } = require("./rate-limiter");
const { LoadBalancer } = require("./load-balancer");

class Gateway extends EventEmitter {
  constructor(config = {}) {
    super();
    this._config = config;
    this._routes = [];
    this._rateLimiter = new RateLimiter(config.rateLimiting || {});
    this._breakers = new Map();    // service_name -> CircuitBreaker
    this._balancers = new Map();   // service_name -> LoadBalancer
    this._middleware = [];
    this._accessLog = config.accessLog !== false;

    this._stats = {
      requestsTotal: 0,
      requestsSuccess: 0,
      requestsError: 0,
      requestsRateLimited: 0,
      requestsCircuitOpen: 0,
    };

    this._loadRoutes(config.routes || []);
    this._loadServices(config.services || {});
  }

  // ---------------------------------------------------------------- //
  //  Configuration                                                    //
  // ---------------------------------------------------------------- //

  _loadRoutes(routes) {
    for (const r of routes) {
      this._routes.push({
        ...r,
        _regex: this._pathToRegex(r.path),
        _paramNames: this._extractParamNames(r.path),
      });
    }
    // Sort: more specific (longer, fewer wildcards) routes first
    this._routes.sort((a, b) => b.path.length - a.path.length);
  }

  _loadServices(services) {
    for (const [name, svcConfig] of Object.entries(services)) {
      const balancer = new LoadBalancer(
        svcConfig.upstreams || [],
        svcConfig.strategy || "round_robin"
      );
      this._balancers.set(name, balancer);

      const breaker = new CircuitBreaker({
        name,
        ...svcConfig.circuitBreaker,
      });
      breaker.on("stateChange", ({ from, to }) => {
        console.log(`[Circuit] ${name}: ${from} -> ${to}`);
        this.emit("circuitStateChange", { service: name, from, to });
      });
      this._breakers.set(name, breaker);
    }
  }

  // ---------------------------------------------------------------- //
  //  Main request handler                                            //
  // ---------------------------------------------------------------- //

  async handleRequest(req, res) {
    const startMs = Date.now();
    const traceId = this._getOrCreateTraceId(req);
    const requestId = crypto.randomUUID();

    req._traceId = traceId;
    req._requestId = requestId;
    res.setHeader("X-Request-Id", requestId);
    res.setHeader("X-Trace-Id", traceId);

    this._stats.requestsTotal++;

    try {
      // --- Rate limiting ---
      const clientKey = req.headers["x-api-key"] || req.socket.remoteAddress || "unknown";
      const tier = req.headers["x-tier"] || "default";
      const rlResult = this._rateLimiter.check(clientKey, tier);

      res.setHeader("X-RateLimit-Remaining", rlResult.remaining);
      res.setHeader("X-RateLimit-Reset", rlResult.resetAt);

      if (!rlResult.allowed) {
        this._stats.requestsRateLimited++;
        res.setHeader("Retry-After", Math.ceil(rlResult.retryAfter / 1000));
        return this._sendJSON(res, 429, {
          error: "Too Many Requests",
          retryAfter: rlResult.retryAfter,
        });
      }

      // --- Route matching ---
      const route = this._matchRoute(req.method, req.url);
      if (!route) {
        return this._sendJSON(res, 404, { error: "No matching route" });
      }

      // --- Proxy to upstream ---
      const response = await this._proxyRequest(req, route, traceId);
      this._stats.requestsSuccess++;
      this._writeAccessLog(req, response.statusCode, Date.now() - startMs, traceId);
      return this._pipeResponse(res, response);

    } catch (err) {
      this._stats.requestsError++;
      this._writeAccessLog(req, 502, Date.now() - startMs, traceId, err.message);

      if (err.code === "CIRCUIT_OPEN") {
        this._stats.requestsCircuitOpen++;
        return this._sendJSON(res, 503, {
          error: "Service temporarily unavailable (circuit open)",
          service: err.service,
        });
      }
      return this._sendJSON(res, 502, { error: "Bad Gateway", detail: err.message });
    }
  }

  // ---------------------------------------------------------------- //
  //  Proxying                                                         //
  // ---------------------------------------------------------------- //

  async _proxyRequest(req, route, traceId, attempt = 0) {
    const serviceName = route.service;
    const balancer = this._balancers.get(serviceName);
    const breaker = this._breakers.get(serviceName);

    if (!balancer || !breaker) {
      throw Object.assign(new Error(`Service '${serviceName}' not configured`), { code: "NO_SERVICE" });
    }

    const upstream = balancer.acquire({ clientIp: req.socket.remoteAddress });
    if (!upstream) {
      throw Object.assign(new Error(`No healthy upstreams for '${serviceName}'`), { code: "NO_UPSTREAM" });
    }

    const startMs = Date.now();

    try {
      const response = await breaker.call(() =>
        this._forwardHTTP(req, upstream.url, route, traceId)
      );
      balancer.release(upstream, Date.now() - startMs, true);
      return response;
    } catch (err) {
      balancer.release(upstream, Date.now() - startMs, false);

      // Retry on network errors (not 4xx or circuit open)
      const retryable = err.code !== "CIRCUIT_OPEN" && !err.statusCode;
      const maxRetries = route.retries ?? 2;
      if (retryable && attempt < maxRetries) {
        const delay = Math.min(100 * Math.pow(2, attempt), 1000); // exponential backoff
        await new Promise(r => setTimeout(r, delay));
        return this._proxyRequest(req, route, traceId, attempt + 1);
      }
      throw err;
    }
  }

  _forwardHTTP(req, baseUrl, route, traceId) {
    return new Promise((resolve, reject) => {
      const targetUrl = new URL(baseUrl);
      const path = this._rewritePath(req.url, route);
      targetUrl.pathname = path;
      targetUrl.search = new URL(req.url, "http://x").search;

      const options = {
        hostname: targetUrl.hostname,
        port: targetUrl.port || (targetUrl.protocol === "https:" ? 443 : 80),
        path: targetUrl.pathname + targetUrl.search,
        method: req.method,
        headers: {
          ...req.headers,
          host: targetUrl.host,
          "x-forwarded-for": req.socket.remoteAddress,
          "x-forwarded-proto": "http",
          "x-trace-id": traceId,
          "x-gateway": "apexgateway/1.0",
        },
        timeout: route.timeoutMs || 30_000,
      };

      const lib = targetUrl.protocol === "https:" ? https : http;
      const proxyReq = lib.request(options, (proxyRes) => {
        proxyRes.headers["x-upstream"] = options.hostname;
        resolve(proxyRes);
      });

      proxyReq.on("timeout", () => {
        proxyReq.destroy();
        const e = new Error("Upstream timeout");
        e.code = "UPSTREAM_TIMEOUT";
        reject(e);
      });
      proxyReq.on("error", reject);

      // Stream request body
      req.pipe(proxyReq);
    });
  }

  _pipeResponse(res, proxyRes) {
    res.writeHead(proxyRes.statusCode, proxyRes.headers);
    proxyRes.pipe(res);
  }

  // ---------------------------------------------------------------- //
  //  Route matching                                                   //
  // ---------------------------------------------------------------- //

  _matchRoute(method, url) {
    const pathname = new URL(url, "http://x").pathname;
    for (const route of this._routes) {
      const methods = route.methods || ["GET", "POST", "PUT", "PATCH", "DELETE", "HEAD"];
      if (!methods.includes(method.toUpperCase())) continue;
      if (route._regex.test(pathname)) return route;
    }
    return null;
  }

  _pathToRegex(path) {
    const escaped = path
      .replace(/[.*+?^${}()|[\]\\]/g, "\\$&")  // escape special chars
      .replace(/\\\{[^}]+\\\}/g, "([^/]+)")     // {param} -> capture group
      .replace(/\\\*/g, ".*");                   // * -> wildcard
    return new RegExp(`^${escaped}(/.*)?$`);
  }

  _extractParamNames(path) {
    return (path.match(/\{([^}]+)\}/g) || []).map(p => p.slice(1, -1));
  }

  _rewritePath(url, route) {
    if (!route.rewrite) return new URL(url, "http://x").pathname;
    const match = new URL(url, "http://x").pathname.match(route._regex);
    if (!match) return url;
    let rewritten = route.rewrite;
    route._paramNames.forEach((name, i) => {
      rewritten = rewritten.replace(`{${name}}`, match[i + 1] || "");
    });
    return rewritten;
  }

  // ---------------------------------------------------------------- //
  //  Admin API                                                        //
  // ---------------------------------------------------------------- //

  async handleAdmin(req, res) {
    const url = new URL(req.url, "http://x");
    const path = url.pathname.replace(/^\/admin/, "");

    if (path === "/stats" || path === "/stats/") {
      return this._sendJSON(res, 200, {
        stats: this._stats,
        rateLimiter: this._rateLimiter.stats(),
        upstreams: Object.fromEntries(
          [...this._balancers.entries()].map(([k, v]) => [k, v.stats()])
        ),
        circuits: Object.fromEntries(
          [...this._breakers.entries()].map(([k, v]) => [k, v.stats()])
        ),
      });
    }

    if (path === "/health") {
      return this._sendJSON(res, 200, { status: "ok", uptime: process.uptime() });
    }

    return this._sendJSON(res, 404, { error: "Unknown admin endpoint" });
  }

  // ---------------------------------------------------------------- //
  //  Server                                                           //
  // ---------------------------------------------------------------- //

  listen(port = 8080) {
    const server = http.createServer((req, res) => {
      if (req.url.startsWith("/admin")) {
        return this.handleAdmin(req, res);
      }
      return this.handleRequest(req, res);
    });
    server.listen(port, () => {
      console.log(`[ApexGateway] listening on :${port}`);
    });
    return server;
  }

  // ---------------------------------------------------------------- //
  //  Utilities                                                        //
  // ---------------------------------------------------------------- //

  _sendJSON(res, status, body) {
    const data = JSON.stringify(body);
    res.writeHead(status, { "Content-Type": "application/json", "Content-Length": Buffer.byteLength(data) });
    res.end(data);
  }

  _getOrCreateTraceId(req) {
    return (
      req.headers["x-trace-id"] ||
      req.headers["x-b3-traceid"] ||
      req.headers["traceparent"]?.split("-")[1] ||
      crypto.randomUUID().replace(/-/g, "")
    );
  }

  _writeAccessLog(req, status, latencyMs, traceId, error = null) {
    if (!this._accessLog) return;
    const log = {
      ts: new Date().toISOString(),
      method: req.method,
      url: req.url,
      status,
      latencyMs,
      traceId,
      ip: req.socket?.remoteAddress,
      ua: req.headers["user-agent"],
      ...(error ? { error } : {}),
    };
    process.stdout.write(JSON.stringify(log) + "\n");
  }
}

module.exports = { Gateway };
