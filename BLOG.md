# Building a Production-Ready Real-Time Analytics Dashboard — Architecture, Decisions, and Lessons Learned

There is a particular kind of frustration that comes from staring at a dashboard whose numbers are already fifteen minutes old. You know something is happening in your system right now — orders are flowing, revenue is accumulating, a region is suddenly spiking — but your dashboard is still showing you the past. Most analytics stacks are built for *later*: ingest everything, batch process it overnight, query it in the morning. That approach is perfectly fine for a weekly business review. It is not fine when you are trying to catch an anomaly before it becomes an incident, or when your operations team needs to act on what is happening in the next sixty seconds.

This project was built to answer a straightforward question: what does a genuinely production-ready real-time analytics system look like, end to end, at a scale that a small team could actually operate? Not a toy, not a cloud-hosted SaaS wrapper, but a full-stack system with a streaming backbone, a resilient API layer, historical persistence, anomaly alerting, observability, and a browser dashboard — the whole thing running on a single machine or on a small cluster with the same code.

This post walks through every significant decision made along the way: why each technology was chosen, what alternatives were considered and rejected, where the scalability boundaries are, and what would need to change before you would be comfortable running this in production for real.

---

## The Problem Space

Order analytics is a deliberately concrete domain. It is easy to reason about, easy to simulate with a producer that generates random events, and it maps cleanly to problems that actually exist: a drop in revenue might signal a payment processor outage; a spike in order volume might mean a promotion went viral; a particular category going quiet might mean the inventory feed broke. Real-time analytics is not about making prettier charts — it is about compressing the time between something happening in your system and a human understanding that it happened.

The requirements we set for this project were:

- Event data should be queryable within seconds of being produced, not minutes or hours.
- The API should serve both poll-based clients (simple HTTP) and push-based clients (Server-Sent Events), because different consumers have different needs.
- The system should degrade gracefully when downstream services are unavailable, not crash or return silent wrong answers.
- Every request should be authenticated. Data that moves fast is still data that needs to be protected.
- The whole thing should be observable: metrics, structured logs, health endpoints.
- Historical snapshots should be available for trend analysis that goes beyond what the stream retains.

None of these requirements are exotic. They are the baseline for anything you would actually deploy. The interesting part is how they interact with each other.

---

## Architecture Overview

The data flow in this system follows a simple, linear path:

```
Producer → Kafka → ksqlDB (materialized views) → FastAPI → Browser
                                                      │
                                              PostgreSQL (snapshots)
                                              Prometheus (metrics)
```

Each layer has a single, clear responsibility:

- The **producer** generates order events and publishes them to a Kafka topic. In production this would be replaced by your actual order service publishing domain events.
- **Kafka** buffers and distributes those events. It is the only durable store of the raw event stream.
- **ksqlDB** reads from Kafka continuously and maintains materialized aggregations — global totals, per-category breakdowns, per-region breakdowns, and one-minute tumbling windows.
- **FastAPI** exposes the materialized views over HTTP and SSE, enforces authentication, collects metrics, and saves periodic snapshots to PostgreSQL.
- **PostgreSQL** stores those snapshots for historical queries that go beyond the retention window of the Kafka topic.
- The **browser dashboard** consumes the API and renders charts, toggling between polling and SSE depending on what the user selects.

The choice to separate the stream processing layer (ksqlDB) from the API layer (FastAPI) rather than doing aggregations inside FastAPI was the single most consequential architectural decision, and it is worth explaining in detail.

---

## Why Kafka + ksqlDB? The Stream-Processing Decision

The first temptation when building something like this is to skip the streaming layer entirely. You could have your producer write directly to PostgreSQL, run queries on inserts, and push results to clients with a WebSocket. This works — right up until it doesn't.

The problem is that SQL databases are not designed to continuously aggregate an append-only stream of events. Every time a new order arrives, you would need to recompute `COUNT(*)` and `SUM(amount)` across potentially millions of rows, or maintain those aggregates manually in application code and accept that they might drift out of sync. Under any meaningful load, this becomes expensive. Under high load, it becomes a bottleneck that degrades the very thing you are trying to measure.

Kafka solves a different problem than a database does. It is not a query engine — it is a durable, ordered, replayable log. Once an event is written to a Kafka topic, it is there. You can replay the entire history. You can add a new consumer next week that processes events from the beginning of time. You can have multiple consumers reading the same data at their own pace without any of them affecting the others. This decoupling is enormously valuable: the producer does not need to know who is consuming its events or what they are doing with them.

ksqlDB sits on top of Kafka and turns it into something you can query with SQL. The key concept is **materialized views**: you write a `CREATE TABLE AS SELECT` statement once, and ksqlDB continuously updates that table as new events arrive. By the time your API asks "what is the current total revenue?", the answer is already computed and waiting. The query is cheap because the work was done incrementally as each event arrived, not all at once when the question was asked.

```sql
CREATE TABLE IF NOT EXISTS order_stats AS
SELECT
    'global' AS id,
    COUNT(*) AS total_orders,
    SUM(amount) AS total_amount,
    AVG(amount) AS avg_amount,
    MAX(amount) AS max_amount,
    MIN(amount) AS min_amount
FROM order_created_stream
GROUP BY 'global'
EMIT CHANGES;
```

This single statement, executed once at startup, creates a permanently maintained aggregate that is always current. There is no scheduled job, no cache warming, no application-level aggregation logic. The streaming layer handles it.

We also create a **one-minute tumbling window** table, which gives us the time-series view — how many orders came in each minute, what the revenue per minute was. This kind of windowed aggregation is extremely difficult to do correctly in a traditional database without significant engineering effort. In ksqlDB it is a few lines of SQL.

**Alternatives considered:** Apache Flink is more powerful and more operationally complex. Spark Structured Streaming is excellent at batch-micro but has higher latency. Redis Streams with Lua aggregations is viable for simpler use cases. We chose ksqlDB because it speaks SQL (low learning curve), integrates natively with Kafka (no additional connectors), and is sufficient for the aggregation patterns we needed. For use cases requiring complex stateful joins across multiple streams, Flink would be the stronger choice.

---

## The FastAPI Backend: Async All the Way Down

FastAPI was chosen over Flask or Django for three reasons: native async support, automatic OpenAPI documentation, and Pydantic-based request/response validation. All three matter here.

Async matters because this API makes network calls — to ksqlDB, to PostgreSQL — for nearly every request. In a synchronous framework, each request would block a thread while waiting for those calls to complete. With async, the same thread can handle dozens of concurrent requests while they are all waiting on I/O. For an analytics API that might serve hundreds of SSE connections simultaneously (each streaming updates every five seconds), this is not a nice-to-have. It is fundamental.

The application lifecycle is managed through FastAPI's `lifespan` context manager, which replaced the older `@app.on_event` pattern:

```python
@asynccontextmanager
async def lifespan(app: FastAPI):
    global _http_client
    _http_client = httpx.AsyncClient()   # one shared client, not one per request
    init_db()
    await _init_ksqldb()
    persist_task = asyncio.create_task(_persist_metrics_loop())
    yield
    persist_task.cancel()
    await _http_client.aclose()
```

The shared `httpx.AsyncClient` is worth noting. Creating a new HTTP client for every request is wasteful — it means a new connection pool, new TLS handshakes, new TCP connections, every time. A single shared client maintains a connection pool that is reused across all requests, which matters a lot when you are making dozens of calls per second to ksqlDB.

The background persistence loop is another deliberate choice. Rather than saving a snapshot to PostgreSQL on every request (which would couple read latency to write latency), a background task wakes up every sixty seconds, queries ksqlDB for the current state, and writes it to PostgreSQL. Reads from the API stay fast because they never touch PostgreSQL directly — only historical queries do.

---

## Resilience: What Happens When Things Go Wrong

One of the things that distinguishes production systems from demo systems is what they do when a downstream dependency fails. A demo system returns a stack trace. A production system should degrade gracefully, communicate clearly, and recover automatically when the dependency comes back.

We implemented two layers of resilience for ksqlDB calls: **retries with exponential back-off** and a **circuit breaker**.

### Retries

The retry logic is handled by `tenacity`, a Python retry library:

```python
@retry(
    stop=stop_after_attempt(3),
    wait=wait_exponential(multiplier=1, min=2, max=10),
    retry=retry_if_exception_type((httpx.HTTPStatusError, httpx.ConnectError)),
)
async def query_ksql_with_retry(client, url, query, *, timeout=5):
    ...
```

Three attempts, with exponential back-off between them — starting at two seconds and capping at ten. This handles the transient cases: a brief network hiccup, a ksqlDB process restart, a momentary overload. We deliberately do not retry on every exception type — only on connection errors and HTTP status errors. An authentication failure or a bad query should not be retried; it would just fail three times instead of once.

### Circuit Breaker

The circuit breaker handles the sustained failure case. If ksqlDB goes down for an extended period, you do not want every incoming request to wait ten seconds for three retries to exhaust before returning an error. You want to fail fast.

The `CircuitBreaker` class has three states:

- **Closed** (normal): requests flow through. Failures are counted.
- **Open** (failing): requests are rejected immediately with a 503. No downstream calls are made.
- **Half-open** (recovering): after the timeout period, one probe request is allowed through. If it succeeds, the breaker closes. If it fails, the breaker stays open.

```python
class CircuitBreaker:
    def __init__(self, failure_threshold: int = 5, timeout_seconds: int = 60):
        self.failure_threshold = failure_threshold
        self.timeout_seconds = timeout_seconds
        self._state = "closed"
        self._lock = threading.Lock()
```

The threshold for ksqlDB is set to three failures and a thirty-second timeout. This is deliberately conservative: three failures is low, because if ksqlDB is genuinely unreachable, every additional call wastes a thread and user time. Thirty seconds is the recovery probe interval — fast enough to recover quickly when ksqlDB comes back, long enough not to hammer a struggling service with probes.

The `threading.Lock` on state transitions matters here. FastAPI runs async code on an event loop, but the circuit breaker state is shared across all requests. Without proper locking, you could have two coroutines simultaneously deciding to transition from half-open to closed.

---

## SSE vs Polling: Giving Clients a Choice

The dashboard supports two update modes: the client can either poll the REST endpoint every few seconds, or connect to a Server-Sent Events stream and receive pushes. Both endpoints expose identical data. The difference is who initiates each update.

Polling is simple and predictable. The client fires a request every N seconds and updates the UI with the response. It works everywhere, it is easy to debug, and it is easy to rate-limit. The downside is that it generates constant, regular traffic even when nothing has changed, and there is always a lag of up to N seconds between an event occurring and the client seeing it.

SSE is the browser's native mechanism for unidirectional server push over HTTP. Once a client connects, the server holds the connection open and sends data as it becomes available:

```python
@app.get("/stats/stream")
async def stream_stats(current_user: dict = Depends(get_current_user)):
    async def _generator():
        active_sse_connections.inc()
        try:
            while True:
                stats = await _get_global_stats()
                if stats:
                    yield f"data: {json.dumps(stats)}\n\n"
                await asyncio.sleep(5)
        finally:
            active_sse_connections.dec()
    return StreamingResponse(_generator(), media_type="text/event-stream")
```

The generator function is a Python async generator that yields SSE-formatted strings. FastAPI's `StreamingResponse` handles the rest. The `active_sse_connections` counter is decremented in the `finally` block — important because clients disconnect all the time, and you need to know how many connections you are actually maintaining.

One wrinkle with SSE: the browser's `EventSource` API does not support custom headers, which means you cannot send `Authorization: Bearer <token>` the way you would with a normal fetch. We handle this by accepting the token as a query parameter (`?token=<jwt>`) on SSE endpoints. This is a standard pattern, but it means tokens can appear in server logs. In production you would want to either use short-lived tokens specifically for SSE, or proxy the SSE endpoint through something that strips the token from the URL before logging.

**Why not WebSockets?** WebSockets support bidirectional communication, which is more than we need here. SSE is simpler, works over standard HTTP/1.1 (including through proxies and load balancers that do not understand WebSocket upgrades), and has built-in browser reconnection logic. For a read-only data stream, SSE is the right tool.

---

## Authentication: JWT Done Right (and Its Limits)

Every data endpoint in this API requires a valid JWT. The authentication flow is standard:

1. Client posts credentials to `/auth/login`.
2. Server verifies against a known-user store, generates a signed JWT, returns it.
3. Client includes `Authorization: Bearer <token>` on all subsequent requests.
4. The `get_current_user` FastAPI dependency verifies the token's signature and expiry on every request.

```python
SECRET_KEY = os.getenv("SECRET_KEY", "change-me-to-a-random-secret-in-production")
ALGORITHM = "HS256"
ACCESS_TOKEN_EXPIRE_MINUTES = int(os.getenv("ACCESS_TOKEN_EXPIRE_MINUTES", "60"))
```

The secret key is read from an environment variable with an obvious placeholder default. This is an important pattern: it makes the right thing (using a real secret in production) easy, and it makes the wrong thing (deploying with the default key) visible. The placeholder value is so obviously wrong that no one should be able to deploy it to production accidentally — but you should additionally fail startup loudly if the key equals the placeholder, which is a hardening step left for production.

The JWT payload includes the user's username and role. Role-based access control is not fully implemented in this version — all authenticated users can access all endpoints — but the role is in the token payload and available on every request through `current_user["role"]`, so adding role checks is a matter of a few lines per endpoint.

Token expiry is set to sixty minutes. This is a reasonable default for a dashboard that an analyst might have open in a browser tab for hours. The missing piece is token refresh: once the token expires, the user has to log in again. For a production dashboard, you would implement refresh tokens — a long-lived token stored in an HttpOnly cookie that the client uses to get new short-lived access tokens without requiring the user to re-authenticate.

The demo users (`admin/admin123`, `viewer/viewer123`) are hardcoded dictionaries. This is appropriate for a demo project. In production, this would be replaced with a database lookup against a properly hashed password store — `argon2` or `bcrypt`, never plain text or reversible encryption.

---

## Observability: Knowing What Your System Is Doing

A system you cannot observe is a system you cannot debug, capacity plan for, or trust. This project implements three layers of observability: structured logging, Prometheus metrics, and health endpoints.

### Structured JSON Logging

Every HTTP request is logged as a JSON object with consistent fields:

```json
{
  "method": "GET",
  "path": "/stats",
  "status": 200,
  "duration_ms": 12.4
}
```

This is the difference between logs you can grep and logs you can query. When something goes wrong at 3am and you need to find all requests that took longer than five seconds and returned a 503, structured logs let you write that query in your log aggregation tool (Datadog, Loki, CloudWatch Logs Insights) in seconds. Unstructured text logs require fragile regex and manual pattern matching.

The logging middleware runs on every request and records the method, path, status code, and duration:

```python
@app.middleware("http")
async def metrics_middleware(request: Request, call_next):
    start = time.perf_counter()
    response = await call_next(request)
    elapsed = time.perf_counter() - start
    logger.info("request", extra={"method": ..., "path": ..., "status": ..., "duration_ms": ...})
    return response
```

### Prometheus Metrics

Prometheus is the de facto standard for metrics in containerized environments. The `/metrics` endpoint exposes counters and histograms that a Prometheus server can scrape:

- `request_count` — total requests, labeled by method, endpoint, and status code.
- `request_duration` — histogram of request latencies by endpoint.
- `query_duration` — histogram of ksqlDB query latencies.
- `query_errors` — counter of ksqlDB errors by error type.
- `active_sse_connections` — gauge of currently connected SSE clients.

The SSE connection gauge is particularly useful. It tells you exactly how many clients are currently holding open connections, which is the primary driver of memory and file descriptor usage for the SSE endpoints. If this number is growing unboundedly, something is wrong with your client disconnect handling.

### Health Check

The `/health` endpoint does something important: it actually checks whether ksqlDB is responding, not just whether the FastAPI process is alive.

```python
@app.get("/health")
async def health_check():
    try:
        resp = await _http_client.get(f"{KSQL_URL}/info", timeout=2)
        ksql_up = resp.status_code == 200
    except Exception:
        ksql_up = False
    return {"status": "healthy" if ksql_up else "degraded", ...}
```

A health endpoint that only checks whether the process is running is not very useful. Load balancers use health endpoints to decide whether to route traffic to a given instance. If ksqlDB is down and your health endpoint returns 200, the load balancer will keep sending traffic to you, and every request will fail. Checking the actual dependency gives the load balancer accurate information to act on.

---

## Historical Persistence: The Two-Database Pattern

There is a deliberate tension in this architecture: ksqlDB is excellent at answering "what is happening right now?" but Kafka topics have a configured retention period. By default, Kafka retains messages for seven days. After that, old events are deleted. If you want to answer "what happened three months ago?", you need somewhere else to look.

This is the purpose of PostgreSQL in this system. Every sixty seconds, a background task snapshots the current state of the materialized views into three database tables: `order_metrics` (global totals), `category_metrics` (per-category breakdown), and `region_metrics` (per-region breakdown).

```python
async def _persist_metrics_loop() -> None:
    while True:
        await asyncio.sleep(60)
        stats = {
            "global": await _get_global_stats(),
            "by_category": await _get_category_stats(),
            "by_region": await _get_region_stats(),
        }
        db = SessionLocal()
        save_metrics(db, stats)
        db.close()
```

The sixty-second interval is a deliberate trade-off. Persisting every second would give you finer-grained history but would generate 86,400 rows per day per table — a significant write load that would require aggressive partitioning and archival strategies. Sixty-second snapshots generate 1,440 rows per day per table, which is entirely manageable and provides enough resolution for trend analysis.

The database schema uses **timestamp indexes** on every table:

```python
__table_args__ = (Index("idx_order_metrics_ts", "timestamp"),)
```

This is not optional. The primary access pattern for historical data is `WHERE timestamp >= cutoff`, and without an index on the timestamp column, that query scans the entire table. At one year of data (about 525,000 rows per table), an unindexed scan would be noticeably slow.

SQLAlchemy is used with `pool_pre_ping=True`, which validates connections before using them. This prevents the case where a long-idle connection in the pool has been closed by PostgreSQL's `idle_in_transaction_session_timeout`, causing the first request after a quiet period to fail with a cryptic connection error.

---

## Anomaly Alerting: Closing the Loop

Real-time data is most valuable when it triggers real-time action. The alerting system does exactly this: after every `/stats` request, the current metrics are evaluated against configurable thresholds. If a threshold is crossed, an alert is created, stored in memory, and optionally forwarded to Slack.

```python
class AlertManager:
    def check_revenue_anomaly(self, current_revenue: float, expected_revenue: float = 100.0):
        if current_revenue < expected_revenue:
            self._create_alert(severity="warning", title="Low Revenue Alert", ...)

    def check_volume_spike(self, current_volume: int, threshold: int = 100):
        if current_volume > threshold:
            self._create_alert(severity="info", title="Volume Spike Detected", ...)
```

The Slack notification uses a synchronous `httpx.post` call inside `_send_slack`. This is a deliberate simplification — in production, you would want this to be async and fire-and-forget, so that a Slack API outage or timeout does not block the alert from being stored or the request from completing. An async task queue (Celery, ARQ, or a simple `asyncio.create_task`) would be the right solution there.

The in-memory alert history is a simple list. This is appropriate for a single-instance deployment. If you scale to multiple API instances, the alert history on each instance is independent — a client connecting to instance A would not see alerts that instance B generated. Moving alert storage to PostgreSQL or Redis would solve this while also providing persistence across restarts.

---

## Scalability: Where the Boundaries Are

This system is genuinely scalable, but the path from one instance to many requires understanding where the current design makes single-instance assumptions.

### What Scales Horizontally Without Change

**Kafka** is inherently distributed. You can add brokers and partition the `order_created` topic to handle higher throughput. The producer and ksqlDB both handle partitioned topics transparently. This is the strongest part of the architecture from a scalability perspective — the streaming backbone has essentially no upper bound at reasonable scales.

**PostgreSQL** scales vertically to a meaningful ceiling before you need to worry about sharding. For the write load this system generates (one batch of inserts per minute), a modest PostgreSQL instance handles tens of years of data without difficulty. For read-heavy historical queries, a read replica is straightforward to add.

**The FastAPI API layer** can be run as multiple instances behind a load balancer. Each instance is stateless with one exception (discussed below). Container orchestrators like Kubernetes make horizontal scaling the API trivial.

### What Requires Changes to Scale

**The circuit breaker is in-memory per instance.** If you run three API instances and ksqlDB starts failing, each instance will independently count failures and trip its own breaker at slightly different times. This is generally acceptable — the worst case is slightly inconsistent failure behavior across instances — but if you want coordinated circuit breaking, you would move the breaker state to Redis.

**The alert history is in-memory per instance.** As discussed above, this means alerts are not shared across instances. Moving alert storage to PostgreSQL is the right fix and is a small change to `alerts.py`.

**The SSE connection count gauge is per-instance.** The Prometheus `active_sse_connections` metric reflects the connections on that specific instance. If you aggregate metrics from multiple instances in Prometheus (which you should), you need to sum across instances rather than looking at any single one.

**ksqlDB is a single-node deployment here.** ksqlDB can be run in a cluster for high availability, but that requires ZooKeeper or KRaft coordination and is significantly more operationally complex. For a production deployment, this is the most important thing to address: a single ksqlDB node is a single point of failure for the entire read path.

### Throughput Estimates

With a single ksqlDB node, a single FastAPI instance, and a single Kafka broker, this system comfortably handles several hundred events per second through the producer without any visible latency impact on the dashboard. The bottleneck at higher throughput is ksqlDB materialization — at very high event rates, the materialized views lag slightly behind the actual event stream. This is inherent to the streaming model and is generally acceptable: the lag is measured in seconds, not minutes.

At the API layer, async FastAPI with a shared httpx client can handle thousands of requests per second before CPU becomes a constraint. The practical limit for SSE connections is around a thousand per instance before memory and file descriptor limits require attention.

---

## Containerization and Local Development

Every service in this project runs in a Docker container, orchestrated by Docker Compose. This was a non-negotiable requirement. A system with six moving parts (Zookeeper, Kafka, Kafka UI, ksqlDB, PostgreSQL, and the FastAPI app) that required manual installation and configuration of each component would be impractical to share, reproduce, or deploy consistently.

The `Dockerfile` uses a multi-stage build with a `dev` target, which includes the source code mounted as a volume and uses `uv` for fast dependency installation. The `uv run fastapi dev` command enables hot-reloading, so code changes are reflected immediately without restarting the container.

Health checks on every service ensure that services do not start before their dependencies are ready. ksqlDB depends on Kafka's health check, and the API server depends on both ksqlDB and PostgreSQL. Without these conditions, the startup ordering would be non-deterministic and you would frequently see the API fail to initialize ksqlDB streams because ksqlDB itself had not finished starting.

---

## What Would Change Before Production

Let us be honest about the gap between this system and something you would hand to a site reliability engineer and ask them to put on call for.

**Secrets management.** The JWT secret key and PostgreSQL password are in `.env.example` in plain text. In production, these come from a secrets manager — AWS Secrets Manager, HashiCorp Vault, Kubernetes Secrets — and are injected into the container at runtime. They are never committed to version control.

**Token refresh.** The sixty-minute JWT expiry with no refresh mechanism means users get logged out. Implement refresh tokens in HttpOnly cookies.

**ksqlDB cluster.** A single ksqlDB node is a single point of failure. Running ksqlDB in cluster mode with multiple nodes and a replicated Kafka cluster gives you high availability across the entire streaming path.

**Alert deduplication.** The current alerting system will generate a new "Low Revenue Alert" every time `/stats` is called while revenue is below the threshold. In production, you want deduplication: if an alert condition is already active, do not create a new alert. Only create a new alert when the condition transitions from normal to alerting.

**Rate limiting.** The API has no rate limiting. A client that calls `/stats` in a tight loop will generate thousands of ksqlDB queries per minute. Adding a rate limiter at the API layer (or at the load balancer) is essential for production stability.

**User store.** The hardcoded demo users need to be replaced with a real user store, proper password hashing (argon2 or bcrypt), and ideally integration with an identity provider (Auth0, Okta, or self-hosted Keycloak) so that you are not in the business of managing credentials yourself.

**Kafka topic configuration.** The auto-created `order_created` topic uses default settings: one partition, one replica, seven-day retention. For production you want multiple partitions (for parallel consumption), replication factor of at least three (for fault tolerance), and a retention policy that matches your actual business requirements.

---

## Closing Thoughts

There is a version of this project that you could build in an afternoon with a managed service: put your events in Kinesis, run an AWS Lambda to aggregate them, store results in DynamoDB, and serve them with API Gateway. That is a perfectly valid approach. But you would be trading control and understanding for operational simplicity, and the operational simplicity is not free — it comes with vendor lock-in, unpredictable costs at scale, and a ceiling on what you can customize.

This project demonstrates that you can build a real-time analytics stack with open-source components that you understand completely: every config knob, every failure mode, every scaling lever. Kafka is not magic — it is an ordered log with configurable retention and a well-specified replication protocol. ksqlDB is not magic — it is SQL that executes continuously over a stream. FastAPI is not magic — it is Python with async I/O and a well-designed request lifecycle. The circuit breaker is a state machine with three states and two transitions.

When things go wrong in production — and they will — understanding what your system actually does is what lets you fix it quickly. The goal of this project was not just to build something that works when everything is fine. It was to build something where the decisions are visible, the failure modes are understood, and the path forward when something breaks is clear.

That is what makes a system production-ready.

---

*The full source code for this project is available in the repository. Every component discussed in this post — the Kafka producer, the ksqlDB stream definitions, the FastAPI application, the circuit breaker, the alerting system, and the browser dashboard — is in the codebase exactly as described.*
