"""Webhooks through a transactional outbox (migrations/0006_webhooks.sql).

Write side: emit() runs inside the caller's database transaction. It inserts the event and
one delivery per subscribed endpoint, in a single statement, so they commit or roll back
with the money movement they describe.

Read side: a dispatcher in every API worker claims due deliveries with
FOR UPDATE SKIP LOCKED, sends them without holding a transaction open, and records the
outcome. Delivery is at least once. A claim is a lease (next_attempt_at pushed forward),
so a dispatcher that dies mid-send just lets its lease run out and another one retries.
Receivers dedupe on the Zerosum-Event-Id header.

Signing: Zerosum-Signature: t=<unix seconds>,v1=<hex HMAC-SHA256(secret, "<t>.<body>")>.
The timestamp is inside the MAC, so a captured request can't be replayed later than the
receiver's tolerance (verify_signature defaults to 5 minutes).
"""

import asyncio
import hashlib
import hmac
import ipaddress
import json
import logging
import random
import secrets
import socket
import time
from datetime import datetime
from typing import Any
from urllib.parse import urlsplit
from uuid import UUID

import httpx
from psycopg import AsyncConnection
from psycopg_pool import AsyncConnectionPool

from .errors import DeliveryNotRetryable, InvalidWebhookUrl, NotFound

log = logging.getLogger("zerosum.webhooks")

EVENT_TYPES = ("transaction.posted", "hold.created", "hold.posted", "hold.voided", "hold.expired")
SIGNATURE_HEADER = "Zerosum-Signature"

# Seconds to wait after failed attempt 1, 2, ... The attempt after the last delay is the
# final one: 8 attempts over about 9 hours. Each delay gets +/-20% jitter so a receiver
# that comes back up isn't hit by every retry at the same instant.
RETRY_DELAYS = (5, 30, 120, 600, 1800, 7200, 21600)
MAX_ATTEMPTS = len(RETRY_DELAYS) + 1
LEASE_S = 60  # longer than any send can take (timeout + slack)

_ENDPOINT_COLUMNS = "id, url, event_types, description, created_at, disabled_at"
_DELIVERY_COLUMNS = """
    d.id, d.endpoint_id, d.event_id, e.type AS event_type, d.status, d.attempts,
    d.next_attempt_at, d.last_attempt_at, d.last_status_code, d.last_error,
    d.delivered_at, d.created_at
"""


def _json_default(value: Any) -> Any:
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, UUID):
        return str(value)
    raise TypeError(f"not JSON serializable: {type(value).__name__}")


def dumps(value: Any) -> str:
    return json.dumps(value, default=_json_default, separators=(",", ":"))


# ---------------------------------------------------------------------------------------
# Write side (inside the caller's transaction)
# ---------------------------------------------------------------------------------------
async def emit(conn: AsyncConnection, events: list[tuple[UUID, str, dict]]) -> None:
    """Record (tenant_id, type, data) events and their deliveries, in one round trip.

    Must run inside the transaction that made the change. Reading webhook_endpoints here
    takes no locks, and deliveries have no FK to endpoints (see the migration), so this
    adds no contention to a hot tenant's transfers.
    """
    if not events:
        return
    await conn.execute(
        """
        WITH e AS (
            INSERT INTO events (tenant_id, type, data)
            SELECT t.tenant_id, t.type, t.data::jsonb
              FROM unnest(%s::uuid[], %s::text[], %s::text[]) AS t(tenant_id, type, data)
            RETURNING id, tenant_id, type
        )
        INSERT INTO webhook_deliveries (tenant_id, endpoint_id, event_id)
        SELECT e.tenant_id, w.id, e.id
          FROM e
          JOIN webhook_endpoints w
            ON w.tenant_id = e.tenant_id
           AND w.disabled_at IS NULL
           AND (cardinality(w.event_types) = 0 OR e.type = ANY (w.event_types))
        """,
        (
            [tenant_id for tenant_id, _, _ in events],
            [event_type for _, event_type, _ in events],
            [dumps(data) for _, _, data in events],
        ),
    )


# ---------------------------------------------------------------------------------------
# Endpoints, deliveries, events (tenant-facing)
# ---------------------------------------------------------------------------------------
def validate_url(url: str, *, allow_private: bool) -> None:
    """Cheap checks at registration. The real SSRF check runs before every send."""
    parts = urlsplit(url)
    if parts.scheme not in ("https", "http") or not parts.hostname:
        raise InvalidWebhookUrl("the URL must be absolute, with an http(s) scheme and a host")
    if parts.username or parts.password:
        raise InvalidWebhookUrl("the URL must not contain credentials")
    if allow_private:
        return
    if parts.scheme != "https":
        raise InvalidWebhookUrl("the URL must use https")
    try:
        address = ipaddress.ip_address(parts.hostname)
    except ValueError:
        return  # a hostname: resolved and checked at send time
    if not _is_public(address):
        raise InvalidWebhookUrl("the URL must not point at a private or reserved address")


async def create_endpoint(
    conn: AsyncConnection,
    tenant_id: UUID,
    *,
    url: str,
    event_types: list[str],
    description: str | None,
    allow_private: bool,
) -> dict:
    validate_url(url, allow_private=allow_private)
    secret = "whsec_" + secrets.token_urlsafe(32)
    cur = await conn.execute(
        f"""
        INSERT INTO webhook_endpoints (tenant_id, url, secret, event_types, description)
        VALUES (%s, %s, %s, %s, %s)
        RETURNING {_ENDPOINT_COLUMNS}
        """,
        (tenant_id, url, secret, sorted(set(event_types)), description),
    )
    return {**await cur.fetchone(), "secret": secret}  # the only time it's returned


async def list_endpoints(conn: AsyncConnection, tenant_id: UUID) -> list[dict]:
    cur = await conn.execute(
        f"SELECT {_ENDPOINT_COLUMNS} FROM webhook_endpoints WHERE tenant_id = %s ORDER BY id",
        (tenant_id,),
    )
    return await cur.fetchall()


async def get_endpoint(conn: AsyncConnection, tenant_id: UUID, endpoint_id: UUID) -> dict:
    cur = await conn.execute(
        f"SELECT {_ENDPOINT_COLUMNS} FROM webhook_endpoints WHERE id = %s AND tenant_id = %s",
        (endpoint_id, tenant_id),
    )
    endpoint = await cur.fetchone()
    if endpoint is None:
        raise NotFound(f"webhook endpoint {endpoint_id} does not exist")
    return endpoint


async def disable_endpoint(conn: AsyncConnection, tenant_id: UUID, endpoint_id: UUID) -> None:
    """Stop sending to an endpoint. Its undelivered deliveries are marked failed."""
    async with conn.transaction():
        cur = await conn.execute(
            """
            UPDATE webhook_endpoints SET disabled_at = coalesce(disabled_at, now())
             WHERE id = %s AND tenant_id = %s RETURNING id
            """,
            (endpoint_id, tenant_id),
        )
        if await cur.fetchone() is None:
            raise NotFound(f"webhook endpoint {endpoint_id} does not exist")
        await conn.execute(
            """
            UPDATE webhook_deliveries SET status = 'failed', last_error = 'endpoint disabled'
             WHERE endpoint_id = %s AND status = 'pending'
            """,
            (endpoint_id,),
        )


async def list_deliveries(
    conn: AsyncConnection,
    tenant_id: UUID,
    *,
    endpoint_id: UUID | None,
    limit: int,
    before: UUID | None,
) -> dict:
    """Newest first, keyset-paginated."""
    filters, params = ["d.tenant_id = %s"], [tenant_id]
    if endpoint_id:
        filters.append("d.endpoint_id = %s")
        params.append(endpoint_id)
    if before:
        filters.append("d.id < %s")
        params.append(before)
    cur = await conn.execute(
        f"""
        SELECT {_DELIVERY_COLUMNS}
          FROM webhook_deliveries d JOIN events e ON e.id = d.event_id
         WHERE {" AND ".join(filters)}
         ORDER BY d.id DESC
         LIMIT %s
        """,
        (*params, limit + 1),
    )
    rows = await cur.fetchall()
    has_more = len(rows) > limit
    rows = rows[:limit]
    return {"data": rows, "next_cursor": str(rows[-1]["id"]) if has_more else None}


async def retry_delivery(conn: AsyncConnection, tenant_id: UUID, delivery_id: UUID) -> dict:
    """Give a failed delivery a fresh start (e.g. after fixing the receiver)."""
    cur = await conn.execute(
        f"""
        WITH d AS (
            UPDATE webhook_deliveries d
               SET status = 'pending', attempts = 0, next_attempt_at = now()
              FROM webhook_endpoints w
             WHERE d.id = %s AND d.tenant_id = %s AND d.status = 'failed'
               AND w.id = d.endpoint_id AND w.disabled_at IS NULL
            RETURNING d.*
        )
        SELECT {_DELIVERY_COLUMNS} FROM d JOIN events e ON e.id = d.event_id
        """,
        (delivery_id, tenant_id),
    )
    row = await cur.fetchone()
    if row is None:
        current = await conn.execute(
            "SELECT status FROM webhook_deliveries WHERE id = %s AND tenant_id = %s",
            (delivery_id, tenant_id),
        )
        found = await current.fetchone()
        if found is None:
            raise NotFound(f"webhook delivery {delivery_id} does not exist")
        reason = "its endpoint is disabled" if found["status"] == "failed" else found["status"]
        raise DeliveryNotRetryable(f"delivery {delivery_id} can't be retried: {reason}")
    return row


async def list_events(
    conn: AsyncConnection, tenant_id: UUID, *, limit: int, after: UUID | None
) -> dict:
    """Oldest first, for consumers catching up by polling (see DESIGN.md on ordering)."""
    query = """
        SELECT id, type, data, created_at FROM events
         WHERE tenant_id = %s {cursor}
         ORDER BY id LIMIT %s
    """
    if after is None:
        cur = await conn.execute(query.format(cursor=""), (tenant_id, limit + 1))
    else:
        cur = await conn.execute(query.format(cursor="AND id > %s"), (tenant_id, after, limit + 1))
    rows = await cur.fetchall()
    has_more = len(rows) > limit
    rows = rows[:limit]
    return {"data": rows, "next_cursor": str(rows[-1]["id"]) if has_more else None}


async def get_event(conn: AsyncConnection, tenant_id: UUID, event_id: UUID) -> dict:
    cur = await conn.execute(
        "SELECT id, type, data, created_at FROM events WHERE id = %s AND tenant_id = %s",
        (event_id, tenant_id),
    )
    event = await cur.fetchone()
    if event is None:
        raise NotFound(f"event {event_id} does not exist")
    return event


# ---------------------------------------------------------------------------------------
# Signing
# ---------------------------------------------------------------------------------------
def sign(secret: str, body: str, timestamp: int) -> str:
    mac = hmac.new(secret.encode(), f"{timestamp}.{body}".encode(), hashlib.sha256)
    return f"t={timestamp},v1={mac.hexdigest()}"


def verify_signature(
    secret: str, header: str, body: str | bytes, *, tolerance_s: int = 300, now: float | None = None
) -> bool:
    """What a receiver runs: is this request from us, and recent?"""
    if isinstance(body, bytes):
        body = body.decode()
    try:
        fields = [part.split("=", 1) for part in header.split(",")]
        timestamp = int(next(v for k, v in fields if k == "t"))
        candidates = [v for k, v in fields if k == "v1"]
    except (ValueError, StopIteration):
        return False
    if abs((now or time.time()) - timestamp) > tolerance_s:
        return False
    expected = sign(secret, body, timestamp).split("v1=", 1)[1]
    return any(hmac.compare_digest(expected, candidate) for candidate in candidates)


# ---------------------------------------------------------------------------------------
# Dispatcher (read side)
# ---------------------------------------------------------------------------------------
class UnsafeDestination(Exception):
    pass


def _is_public(address: ipaddress.IPv4Address | ipaddress.IPv6Address) -> bool:
    if isinstance(address, ipaddress.IPv6Address) and address.ipv4_mapped:
        address = address.ipv4_mapped
    return address.is_global and not address.is_multicast


async def check_destination(url: str, *, allow_private: bool) -> None:
    """SSRF guard: never let a tenant's URL point us at our own network.

    Every address the host resolves to must be public. A hostile DNS server could still
    answer differently between this check and httpx's own lookup (DNS rebinding); see
    DESIGN.md for what closing that would take.
    """
    parts = urlsplit(url)
    if parts.scheme not in ("https", "http") or not parts.hostname:
        raise UnsafeDestination("not an http(s) URL")
    if allow_private:
        return
    if parts.scheme != "https":
        raise UnsafeDestination("only https destinations are allowed")
    try:
        infos = await asyncio.get_running_loop().getaddrinfo(
            parts.hostname, parts.port or 443, type=socket.SOCK_STREAM
        )
    except OSError as exc:
        raise UnsafeDestination(f"could not resolve {parts.hostname}: {exc}") from exc
    for info in infos:
        address = ipaddress.ip_address(info[4][0])
        if not _is_public(address):
            raise UnsafeDestination(f"{parts.hostname} resolves to non-public {address}")


async def claim_due(conn: AsyncConnection, *, limit: int) -> list[dict]:
    """Claim up to `limit` due deliveries. One statement, so no transaction stays open."""
    cur = await conn.execute(
        """
        WITH claimed AS (
            UPDATE webhook_deliveries
               SET attempts = attempts + 1,
                   last_attempt_at = now(),
                   next_attempt_at = now() + make_interval(secs => %s)
             WHERE id IN (SELECT id FROM webhook_deliveries
                           WHERE status = 'pending' AND next_attempt_at <= now()
                           ORDER BY next_attempt_at
                           LIMIT %s
                             FOR UPDATE SKIP LOCKED)
            RETURNING id, attempts, event_id, endpoint_id
        )
        SELECT c.id, c.attempts, e.id AS event_id, e.type, e.data, e.created_at,
               w.url, w.secret, w.disabled_at
          FROM claimed c
          JOIN events e ON e.id = c.event_id
          JOIN webhook_endpoints w ON w.id = c.endpoint_id
         ORDER BY c.id
        """,
        (LEASE_S, limit),
    )
    return await cur.fetchall()


def retry_delay(attempt: int) -> float:
    base = RETRY_DELAYS[min(attempt, len(RETRY_DELAYS)) - 1]
    return base * random.uniform(0.8, 1.2)


async def record_result(
    conn: AsyncConnection,
    delivery: dict,
    *,
    ok: bool,
    status_code: int | None,
    error: str | None,
    final: bool = False,
) -> None:
    """Store an attempt's outcome. `attempts = %s` makes it a no-op if this claim's lease
    expired and someone else has since made a newer attempt."""
    give_up = final or delivery["attempts"] >= MAX_ATTEMPTS
    await conn.execute(
        """
        UPDATE webhook_deliveries
           SET status = %(status)s,
               delivered_at = CASE WHEN %(ok)s THEN now() END,
               next_attempt_at = CASE WHEN %(retry)s
                                      THEN now() + make_interval(secs => %(delay)s)
                                      ELSE next_attempt_at END,
               last_status_code = %(code)s,
               last_error = %(error)s
         WHERE id = %(id)s AND attempts = %(attempts)s AND status = 'pending'
        """,
        {
            "status": "delivered" if ok else ("failed" if give_up else "pending"),
            "ok": ok,
            "retry": not ok and not give_up,
            "delay": retry_delay(delivery["attempts"]),
            "code": status_code,
            "error": error[:500] if error else None,
            "id": delivery["id"],
            "attempts": delivery["attempts"],
        },
    )


async def send(
    client: httpx.AsyncClient, delivery: dict, *, allow_private: bool, timeout_s: float
) -> tuple[bool, int | None, str | None]:
    """POST one signed delivery. Returns (delivered, HTTP status, error)."""
    try:
        await check_destination(delivery["url"], allow_private=allow_private)
    except UnsafeDestination as exc:
        return False, None, f"blocked: {exc}"
    body = dumps(
        {
            "id": delivery["event_id"],
            "type": delivery["type"],
            "created_at": delivery["created_at"],
            "data": delivery["data"],
        }
    )
    headers = {
        "Content-Type": "application/json",
        "User-Agent": "zerosum-webhooks/1",
        "Zerosum-Event-Id": str(delivery["event_id"]),
        "Zerosum-Event-Type": delivery["type"],
        "Zerosum-Delivery-Id": str(delivery["id"]),
        "Zerosum-Delivery-Attempt": str(delivery["attempts"]),
        SIGNATURE_HEADER: sign(delivery["secret"], body, int(time.time())),
    }
    try:
        # No redirects: a 3xx to an internal address would sidestep the SSRF check.
        response = await client.post(
            delivery["url"],
            content=body,
            headers=headers,
            timeout=timeout_s,
            follow_redirects=False,
        )
    except httpx.HTTPError as exc:
        return False, None, f"{type(exc).__name__}: {exc}" if str(exc) else type(exc).__name__
    ok = 200 <= response.status_code < 300
    return ok, response.status_code, None if ok else f"HTTP {response.status_code}"


async def dispatch_once(
    pool: AsyncConnectionPool,
    client: httpx.AsyncClient,
    *,
    allow_private: bool,
    timeout_s: float,
    batch_size: int = 50,
) -> int:
    """Claim, send and record one batch. Returns how many deliveries were attempted.

    The pooled connection is returned while requests are in flight, so slow receivers
    don't tie up database connections.
    """
    async with pool.connection() as conn:
        batch = await claim_due(conn, limit=batch_size)
    if not batch:
        return 0

    async def attempt(delivery: dict) -> tuple[bool, int | None, str | None, bool]:
        if delivery["disabled_at"]:
            return False, None, "endpoint disabled", True
        ok, code, error = await send(
            client, delivery, allow_private=allow_private, timeout_s=timeout_s
        )
        return ok, code, error, False

    outcomes = await asyncio.gather(*(attempt(d) for d in batch))
    async with pool.connection() as conn:
        for delivery, (ok, code, error, final) in zip(batch, outcomes, strict=True):
            await record_result(conn, delivery, ok=ok, status_code=code, error=error, final=final)
    return len(batch)


async def run_dispatcher(
    pool: AsyncConnectionPool,
    client: httpx.AsyncClient,
    *,
    interval_s: float,
    allow_private: bool,
    timeout_s: float,
) -> None:
    """Runs in every API worker. SKIP LOCKED hands each one a disjoint batch."""
    while True:
        try:
            while (
                await dispatch_once(pool, client, allow_private=allow_private, timeout_s=timeout_s)
                == 50
            ):
                pass  # a full batch means more may be due
        except Exception:
            log.exception("webhook dispatch failed; retrying next interval")
        await asyncio.sleep(interval_s)
