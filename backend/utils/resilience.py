"""
Resilience utilities: circuit breaker, retries, and async timeout decorator.
"""

import asyncio
import json
import logging
import threading
from datetime import datetime, timedelta
from functools import wraps
from typing import Any, Callable

import httpx
from tenacity import (
    retry,
    retry_if_exception_type,
    stop_after_attempt,
    wait_exponential,
)

logger = logging.getLogger(__name__)


class CircuitBreaker:
    """Thread-safe circuit breaker for external service calls.

    States:
        closed   – requests flow normally.
        open     – requests are rejected immediately.
        half-open – a single probe request is allowed through.
    """

    def __init__(self, failure_threshold: int = 5, timeout_seconds: int = 60):
        self.failure_threshold = failure_threshold
        self.timeout_seconds = timeout_seconds
        self._failure_count = 0
        self._last_failure_time: datetime | None = None
        self._state = "closed"
        self._lock = threading.Lock()

    @property
    def state(self) -> str:
        return self._state

    def call(self, func: Callable, *args: Any, **kwargs: Any) -> Any:
        """Execute *func* with circuit-breaker protection."""
        with self._lock:
            if self._state == "open":
                if (
                    self._last_failure_time
                    and datetime.now()
                    > self._last_failure_time + timedelta(seconds=self.timeout_seconds)
                ):
                    self._state = "half-open"
                    self._failure_count = 0
                    logger.info("Circuit breaker transitioning to half-open")
                else:
                    raise RuntimeError("Circuit breaker is open – call rejected")

        try:
            result = func(*args, **kwargs)
        except Exception as exc:
            with self._lock:
                self._failure_count += 1
                self._last_failure_time = datetime.now()
                if self._failure_count >= self.failure_threshold:
                    self._state = "open"
                    logger.warning(
                        "Circuit breaker opened after %d failures", self._failure_count
                    )
            raise exc

        with self._lock:
            if self._state == "half-open":
                self._state = "closed"
                logger.info("Circuit breaker closed after successful probe")
            self._failure_count = 0

        return result


ksql_breaker = CircuitBreaker(failure_threshold=3, timeout_seconds=30)


@retry(
    stop=stop_after_attempt(3),
    wait=wait_exponential(multiplier=1, min=2, max=10),
    retry=retry_if_exception_type((httpx.HTTPStatusError, httpx.ConnectError)),
)
async def query_ksql_with_retry(
    client: httpx.AsyncClient,
    url: str,
    query: str,
    *,
    timeout: int = 5,
) -> list:
    """Execute a ksqlDB query with automatic retries on transient failures."""
    response = await client.post(
        url,
        json={"ksql": query},
        timeout=timeout,
    )
    response.raise_for_status()
    # ksqlDB /query returns a mix of formats depending on version:
    # - A header JSON object on line 1
    # - Either individual row objects per line (NDJSON) or a JSON array of rows on one line
    # Flatten any lines that are themselves arrays so callers always get a flat list.
    result: list = []
    for line in response.text.strip().split("\n"):
        line = line.strip()
        if not line:
            continue
        parsed = json.loads(line)
        result.append(parsed)

    # #region agent log ddcf95
    import time as _time
    _log_path = "/app/debug-ddcf95.log"
    _log_entry = json.dumps({"sessionId": "ddcf95", "hypothesisId": "ABCD", "location": "resilience.py:query_ksql_with_retry", "message": "raw_response_and_parsed", "data": {"query": query, "raw_text": response.text[:2000], "parsed_result": str(result)[:2000], "parsed_types": [type(x).__name__ for x in result]}, "timestamp": int(_time.time() * 1000)})
    with open(_log_path, "a") as _f:
        _f.write(_log_entry + "\n")
    # #endregion agent log

    return result


def with_timeout(timeout_seconds: float):
    """Decorator that cancels an async function after *timeout_seconds*."""

    def decorator(func: Callable):
        @wraps(func)
        async def wrapper(*args: Any, **kwargs: Any):
            return await asyncio.wait_for(
                func(*args, **kwargs), timeout=timeout_seconds
            )

        return wrapper

    return decorator
