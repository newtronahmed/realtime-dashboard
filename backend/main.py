"""
FastAPI application for real-time order analytics.

Provides polling and Server-Sent Events (SSE) endpoints backed by ksqlDB
materialized views, with JWT auth, structured logging, Prometheus metrics,
historical persistence to PostgreSQL, and anomaly alerting.
"""

import asyncio
import json
import logging
import os
import time
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path

import httpx
from fastapi import Depends, FastAPI, HTTPException, Query, Request, Response, status
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import StreamingResponse
from fastapi.staticfiles import StaticFiles
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from sqlalchemy.orm import Session

from backend.alerts import AlertManager
from backend.auth import (
    LoginRequest,
    TokenResponse,
    authenticate_user,
    create_access_token,
    get_current_user,
)
from backend.database import SessionLocal, get_db, init_db, save_metrics
from backend.logging_config import (
    active_sse_connections,
    query_duration,
    query_errors,
    request_count,
    request_duration,
)
from backend.models import OrderMetric
from backend.utils.resilience import ksql_breaker, query_ksql_with_retry

logger = logging.getLogger(__name__)

KSQL_URL = os.getenv("KSQL_URL", "http://ksqldb-server:8088")

alert_manager = AlertManager()

# Shared async HTTP client — created / closed via the lifespan.
_http_client: httpx.AsyncClient | None = None


# ──────────────────────────────────────────────
#  Lifespan (replaces deprecated @app.on_event)
# ──────────────────────────────────────────────

@asynccontextmanager
async def lifespan(app: FastAPI):
    """Startup / shutdown lifecycle."""
    global _http_client
    _http_client = httpx.AsyncClient()

    # Database
    try:
        init_db()
    except Exception:
        logger.exception("Database init failed – persistence disabled")

    # ksqlDB streams & tables
    await _init_ksqldb()

    # Background metric persistence (every 60 s)
    persist_task = asyncio.create_task(_persist_metrics_loop())

    yield

    # Shutdown
    persist_task.cancel()
    try:
        await persist_task
    except asyncio.CancelledError:
        pass
    await _http_client.aclose()


app = FastAPI(
    title="Real-Time Analytics API",
    version="1.0.0",
    description="Stream-processing API for order analytics",
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


# ──────────────────────────────────────────────
#  Request logging / metrics middleware
# ──────────────────────────────────────────────

@app.middleware("http")
async def metrics_middleware(request: Request, call_next):
    start = time.perf_counter()
    response = await call_next(request)
    elapsed = time.perf_counter() - start

    endpoint = request.url.path
    request_count.labels(
        method=request.method,
        endpoint=endpoint,
        status=response.status_code,
    ).inc()
    request_duration.labels(endpoint=endpoint).observe(elapsed)

    logger.info(
        "request",
        extra={
            "method": request.method,
            "path": endpoint,
            "status": response.status_code,
            "duration_ms": round(elapsed * 1000, 1),
        },
    )
    return response


# ──────────────────────────────────────────────
#  ksqlDB initialisation helpers
# ──────────────────────────────────────────────

async def _init_ksqldb() -> None:
    """Create streams and materialized views in ksqlDB."""
    statements = [
        # Raw event stream
        """
        CREATE STREAM IF NOT EXISTS order_created_stream (
            order_id VARCHAR,
            timestamp VARCHAR,
            customer_id VARCHAR,
            amount DOUBLE,
            category VARCHAR,
            region VARCHAR,
            status VARCHAR
        ) WITH (
            KAFKA_TOPIC='order_created',
            VALUE_FORMAT='JSON'
        );
        """,
        # Global aggregates
        """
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
        """,
        # Per-category
        """
        CREATE TABLE IF NOT EXISTS order_stats_by_category AS
        SELECT
            category,
            COUNT(*) AS order_count,
            SUM(amount) AS category_revenue
        FROM order_created_stream
        GROUP BY category
        EMIT CHANGES;
        """,
        # Per-region
        """
        CREATE TABLE IF NOT EXISTS order_stats_by_region AS
        SELECT
            region,
            COUNT(*) AS order_count,
            SUM(amount) AS region_revenue
        FROM order_created_stream
        GROUP BY region
        EMIT CHANGES;
        """,
        # 1-minute tumbling window
        """
        CREATE TABLE IF NOT EXISTS order_stats_1min AS
        SELECT
            'window' AS agg_key,
            WINDOWSTART AS window_start,
            WINDOWEND AS window_end,
            COUNT(*) AS orders_per_min,
            SUM(amount) AS revenue_per_min,
            AVG(amount) AS avg_order_value
        FROM order_created_stream
        WINDOW TUMBLING (SIZE 1 MINUTE)
        GROUP BY 'window'
        EMIT CHANGES;
        """,
    ]

    assert _http_client is not None
    for stmt in statements:
        try:
            await _http_client.post(
                f"{KSQL_URL}/ksql",
                json={"ksql": stmt},
                timeout=10,
            )
        except Exception:
            logger.exception("ksqlDB init statement failed")

    logger.info("ksqlDB streams initialised")


# ──────────────────────────────────────────────
#  ksqlDB query helpers (async, with resilience)
# ──────────────────────────────────────────────

async def _query_ksql(query: str, timeout: int = 5) -> list:
    """Run a pull query against ksqlDB with circuit-breaker + retries.

    The circuit breaker state check is done synchronously (fast, in-memory)
    while the actual HTTP call is fully async.
    """
    assert _http_client is not None

    # Fast synchronous gate – reject immediately if circuit is open
    if ksql_breaker.state == "open":
        from datetime import datetime as _dt

        with ksql_breaker._lock:
            if (
                ksql_breaker._last_failure_time
                and _dt.now()
                > ksql_breaker._last_failure_time
                + timedelta(seconds=ksql_breaker.timeout_seconds)
            ):
                ksql_breaker._state = "half-open"
                ksql_breaker._failure_count = 0
            else:
                query_errors.labels(error_type="circuit_open").inc()
                raise HTTPException(status_code=503, detail="Circuit breaker is open")

    start = time.perf_counter()
    try:
        data = await query_ksql_with_retry(
            _http_client,
            f"{KSQL_URL}/query",
            query,
            timeout=timeout,
        )
        query_duration.observe(time.perf_counter() - start)

        # Record success
        with ksql_breaker._lock:
            if ksql_breaker._state == "half-open":
                ksql_breaker._state = "closed"
            ksql_breaker._failure_count = 0

        return data
    except Exception as exc:
        with ksql_breaker._lock:
            ksql_breaker._failure_count += 1
            ksql_breaker._last_failure_time = datetime.now()
            if ksql_breaker._failure_count >= ksql_breaker.failure_threshold:
                ksql_breaker._state = "open"
                logger.warning("Circuit breaker opened after repeated failures")

        query_errors.labels(error_type=type(exc).__name__).inc()
        logger.exception("ksqlDB query failed")
        raise HTTPException(status_code=503, detail="Query service unavailable") from exc


# ──────────────────────────────────────────────
#  ksqlDB response normalisation helpers
#
# ksqlDB 7.5.x emits pull-query results as mixed NDJSON where:
#   line 1  → {"header": {...}}
#   line N  → the row key as a bare JSON string  e.g. "global" or "Electronics"
#   line N+1→ {"row": {"columns": [<values without the key>]}}
#   last    → {"finalMessage": "..."}
#
# _extract_rows()      — for global/single-key queries (key value not needed)
# _extract_keyed_rows()— for group-by queries (pairs each key string with its row)
# ──────────────────────────────────────────────

def _extract_rows(data: list) -> list[list]:
    """Return column arrays for every data row in a ksqlDB response.

    ksqlDB 7.5.x pull-query format:
      item 0 → header dict  {"queryId":..., "columnNames":[...], "columnTypes":[...]}
      item N → row as list  [col0, col1, ...]
    """
    return [item for item in data if isinstance(item, list)]


def _extract_keyed_rows(data: list) -> list[tuple[str, list]]:
    """Return (key, remaining_columns) for every row in a ksqlDB group-by response.

    Each row is a list where element 0 is the grouping key and elements 1..N are values.
    """
    return [
        (str(item[0]), item[1:])
        for item in data
        if isinstance(item, list) and len(item) >= 2
    ]


async def _get_global_stats() -> dict | None:
    data = await _query_ksql("SELECT * FROM order_stats WHERE id='global';")
    rows = _extract_rows(data)

    # #region agent log ddcf95
    import time as _time, json as _json
    _log_path = "/app/debug-ddcf95.log"
    with open(_log_path, "a") as _f:
        _f.write(_json.dumps({"sessionId": "ddcf95", "hypothesisId": "ABCD", "location": "main.py:_get_global_stats", "message": "extract_rows_result", "data": {"data_len": len(data), "data_types": [type(x).__name__ for x in data], "data_sample": str(data)[:1000], "rows_found": len(rows), "rows_sample": str(rows)[:500]}, "timestamp": int(_time.time() * 1000)}) + "\n")
    # #endregion agent log

    if not rows:
        return None
    # Row format: ["global", total_orders, total_amount, avg_amount, max_amount, min_amount]
    row = rows[0]
    return {
        "total_orders": int(row[1]),
        "total_amount": round(float(row[2]), 2),
        "avg_amount": round(float(row[3]), 2),
        "max_amount": round(float(row[4]), 2),
        "min_amount": round(float(row[5]), 2),
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }


async def _get_category_stats() -> list[dict]:
    data = await _query_ksql("SELECT * FROM order_stats_by_category;")
    # columns (after key): [order_count, category_revenue]
    return [
        {
            "category": key,
            "order_count": int(row[0]),
            "revenue": round(float(row[1]), 2),
        }
        for key, row in _extract_keyed_rows(data)
    ]


async def _get_region_stats() -> list[dict]:
    data = await _query_ksql("SELECT * FROM order_stats_by_region;")
    # columns (after key): [order_count, region_revenue]
    return [
        {
            "region": key,
            "order_count": int(row[0]),
            "revenue": round(float(row[1]), 2),
        }
        for key, row in _extract_keyed_rows(data)
    ]


async def _get_timeseries_stats() -> list[dict]:
    data = await _query_ksql("SELECT * FROM order_stats_1min;")
    # columns (after 'window' key): [window_start, window_end, orders_per_min, revenue_per_min, avg_order_value]
    results = [
        {
            "window_start": row[0],
            "window_end": row[1],
            "orders_per_min": int(row[2]),
            "revenue_per_min": round(float(row[3]), 2),
            "avg_order_value": round(float(row[4]), 2),
        }
        for _, row in _extract_keyed_rows(data)
    ]
    return sorted(results, key=lambda x: x["window_start"])


# ──────────────────────────────────────────────
#  Background persistence loop
# ──────────────────────────────────────────────

async def _persist_metrics_loop() -> None:
    """Snapshot current metrics to PostgreSQL every 60 seconds."""
    while True:
        await asyncio.sleep(60)
        try:
            stats = {
                "global": await _get_global_stats(),
                "by_category": await _get_category_stats(),
                "by_region": await _get_region_stats(),
            }
            db = SessionLocal()
            try:
                save_metrics(db, stats)
            finally:
                db.close()
        except Exception:
            logger.exception("Periodic metrics persistence failed")


# ──────────────────────────────────────────────
#  Public endpoints (no auth required)
# ──────────────────────────────────────────────

@app.get("/health")
async def health_check():
    """System health probe."""
    assert _http_client is not None
    try:
        resp = await _http_client.get(f"{KSQL_URL}/info", timeout=2)
        ksql_up = resp.status_code == 200
    except Exception:
        ksql_up = False

    return {
        "status": "healthy" if ksql_up else "degraded",
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "components": {"ksqldb": "up" if ksql_up else "down"},
    }


@app.get("/metrics")
async def prometheus_metrics():
    """Prometheus-compatible metrics scrape endpoint."""
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.post("/auth/login", response_model=TokenResponse)
async def login(body: LoginRequest):
    """Exchange credentials for a JWT.

    Demo accounts:
        - ``admin`` / ``admin123``
        - ``viewer`` / ``viewer123``
    """
    user = authenticate_user(body.username, body.password)
    if user is None:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid credentials",
        )
    token = create_access_token(
        data={"sub": user["username"], "role": user["role"]}
    )
    return TokenResponse(access_token=token)


# ──────────────────────────────────────────────
#  Protected REST endpoints
# ──────────────────────────────────────────────

@app.get("/stats")
async def get_stats(current_user: dict = Depends(get_current_user)):
    """Aggregated order statistics (polling)."""
    stats = await _get_global_stats()
    if stats is None:
        raise HTTPException(status_code=404, detail="No stats available yet")

    alert_manager.check_revenue_anomaly(stats["total_amount"])
    alert_manager.check_volume_spike(stats["total_orders"])

    return stats


@app.get("/stats/detailed")
async def get_detailed_stats(current_user: dict = Depends(get_current_user)):
    """Global stats plus category and region breakdowns."""
    global_stats = await _get_global_stats()
    category_stats = await _get_category_stats()
    region_stats = await _get_region_stats()
    return {
        "global": global_stats,
        "by_category": category_stats,
        "by_region": region_stats,
    }


@app.get("/stats/timeseries")
async def get_timeseries(current_user: dict = Depends(get_current_user)):
    """1-minute windowed order statistics."""
    return await _get_timeseries_stats()


@app.get("/stats/historical")
async def get_historical_stats(
    days: int = Query(7, ge=1, le=90),
    current_user: dict = Depends(get_current_user),
    db: Session = Depends(get_db),
):
    """Historical metric snapshots from PostgreSQL."""
    cutoff = datetime.now(timezone.utc) - timedelta(days=days)
    rows = (
        db.query(OrderMetric)
        .filter(OrderMetric.timestamp >= cutoff)
        .order_by(OrderMetric.timestamp.desc())
        .limit(500)
        .all()
    )
    return [
        {
            "timestamp": r.timestamp.isoformat(),
            "total_orders": r.total_orders,
            "total_amount": r.total_amount,
            "avg_amount": r.avg_amount,
        }
        for r in rows
    ]


@app.get("/alerts")
async def get_alerts(current_user: dict = Depends(get_current_user)):
    """Recent alerts from the in-memory alert manager."""
    return alert_manager.get_recent_alerts()


# ──────────────────────────────────────────────
#  SSE endpoints
# ──────────────────────────────────────────────

@app.get("/stats/stream")
async def stream_stats(current_user: dict = Depends(get_current_user)):
    """SSE stream of global order statistics (updates every 5 s)."""

    async def _generator():
        active_sse_connections.inc()
        try:
            while True:
                try:
                    stats = await _get_global_stats()
                    if stats:
                        yield f"data: {json.dumps(stats)}\n\n"
                except Exception as exc:
                    yield f"event: error\ndata: {str(exc)}\n\n"
                await asyncio.sleep(5)
        finally:
            active_sse_connections.dec()

    return StreamingResponse(_generator(), media_type="text/event-stream")


@app.get("/stats/stream/detailed")
async def stream_detailed_stats(current_user: dict = Depends(get_current_user)):
    """SSE stream of detailed stats with category/region breakdown."""

    async def _generator():
        active_sse_connections.inc()
        try:
            while True:
                try:
                    data = {
                        "global": await _get_global_stats(),
                        "by_category": await _get_category_stats(),
                        "by_region": await _get_region_stats(),
                    }
                    yield f"data: {json.dumps(data)}\n\n"
                except Exception as exc:
                    yield f"event: error\ndata: {str(exc)}\n\n"
                await asyncio.sleep(5)
        finally:
            active_sse_connections.dec()

    return StreamingResponse(_generator(), media_type="text/event-stream")


# ──────────────────────────────────────────────
#  Static files – MUST be mounted last so API
#  routes are not shadowed by the catch-all.
# ──────────────────────────────────────────────

_frontend_dir = Path(__file__).resolve().parent.parent / "frontend"
app.mount("/", StaticFiles(directory=str(_frontend_dir), html=True), name="static")
