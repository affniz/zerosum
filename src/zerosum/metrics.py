"""Prometheus metrics: HTTP latency by route template, plus ledger business counters."""

import time
from typing import Any

from prometheus_client import Counter, Histogram

REQUEST_DURATION = Histogram(
    "ledger_http_request_duration_seconds",
    "HTTP request latency",
    ["method", "route", "status"],
    buckets=(0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5),
)
TRANSACTIONS_POSTED = Counter(
    "ledger_transactions_posted_total", "Transactions committed to the ledger"
)
IDEMPOTENT_REPLAYS = Counter(
    "ledger_idempotent_replays_total",
    "Requests answered with a previously committed transaction",
)
REJECTIONS = Counter("ledger_rejections_total", "Requests rejected by a ledger rule", ["reason"])


class MetricsMiddleware:
    """Pure ASGI middleware (no BaseHTTPMiddleware overhead on the hot path)."""

    def __init__(self, app: Any) -> None:
        self.app = app

    async def __call__(self, scope: dict, receive: Any, send: Any) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        status = 500
        start = time.perf_counter()

        async def send_wrapper(message: dict) -> None:
            nonlocal status
            if message["type"] == "http.response.start":
                status = message["status"]
            await send(message)

        try:
            await self.app(scope, receive, send_wrapper)
        finally:
            # The router stores the matched route in the (shared) scope; use its template
            # ("/accounts/{account_id}") so label cardinality stays bounded.
            route = getattr(scope.get("route"), "path", "unmatched")
            REQUEST_DURATION.labels(scope["method"], route, str(status)).observe(
                time.perf_counter() - start
            )


HOLDS_EXPIRED = Counter(
    "ledger_holds_expired_total", "Pending holds released by the expiry sweeper"
)
