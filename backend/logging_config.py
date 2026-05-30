"""
Structured JSON logging and Prometheus metric definitions.

Import the metric objects from this module wherever you need to
record counters, histograms, or gauges.
"""

import logging
import os

from prometheus_client import Counter, Gauge, Histogram
from pythonjsonlogger import jsonlogger

LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO").upper()

# --------------- structured logging ---------------

_root = logging.getLogger()
_root.setLevel(LOG_LEVEL)

_handler = logging.StreamHandler()
_handler.setFormatter(jsonlogger.JsonFormatter(
    fmt="%(asctime)s %(name)s %(levelname)s %(message)s",
    rename_fields={"asctime": "time", "levelname": "level"},
))
_root.addHandler(_handler)

# --------------- Prometheus metrics ---------------

request_count = Counter(
    "api_requests_total",
    "Total API requests",
    ["method", "endpoint", "status"],
)

request_duration = Histogram(
    "api_request_duration_seconds",
    "API request duration in seconds",
    ["endpoint"],
)

query_duration = Histogram(
    "ksql_query_duration_seconds",
    "ksqlDB query duration in seconds",
)

active_sse_connections = Gauge(
    "sse_active_connections",
    "Number of active SSE connections",
)

query_errors = Counter(
    "ksql_query_errors_total",
    "Total ksqlDB query errors",
    ["error_type"],
)
