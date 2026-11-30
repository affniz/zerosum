"""Demo-only features behind DEMO_ENABLED: self-serve sandbox tenants and the race.

Neither adds a new way to move money. A sandbox tenant is an ordinary tenant, and the race
runs ordinary transfers through service.post_transaction. They only make the ledger's
guarantees visible from a browser.
"""

import asyncio
import hashlib
import secrets
import time
from uuid import UUID, uuid4

from psycopg import AsyncConnection
from psycopg import errors as pg_errors
from psycopg.types.json import Jsonb
from psycopg_pool import AsyncConnectionPool
from psycopg_pool import PoolTimeout as PgPoolTimeout

from . import service, tenants
from .errors import CurrencyMismatch, LedgerError, NotFound, RateLimited
from .service import EntryInput

_SIGNUP_LOCK = "zerosum.sandbox_signup"


async def create_sandbox_tenant(
    conn: AsyncConnection, *, client: str, per_client: int, total: int
) -> dict:
    """Create a tenant (and key) for an anonymous visitor, rate limited per hour.

    Signups are serialized with a transaction-scoped advisory lock, so two concurrent
    requests can't both count N-1 and both slip under the limit. They're rare enough that
    serializing them costs nothing.
    """
    client_hash = hashlib.sha256(client.encode()).hexdigest()
    async with conn.transaction():
        await conn.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", (_SIGNUP_LOCK,))
        cur = await conn.execute(
            """
            SELECT count(*) FILTER (WHERE client_hash = %(client)s) AS mine,
                   count(*) AS total,
                   -- seconds until the oldest counted signup leaves the window
                   ceil(extract(epoch FROM min(created_at) FILTER (WHERE client_hash = %(client)s)
                        + interval '1 hour' - now()))::int AS mine_retry,
                   ceil(extract(epoch FROM min(created_at) + interval '1 hour' - now()))::int
                       AS total_retry
              FROM sandbox_signups
             WHERE created_at > now() - interval '1 hour'
            """,
            {"client": client_hash},
        )
        window = await cur.fetchone()
        if window["mine"] >= per_client:
            raise RateLimited(
                f"at most {per_client} sandboxes per hour from one address",
                retry_after=max(1, window["mine_retry"]),
            )
        if window["total"] >= total:
            raise RateLimited(
                "the demo is busy; try again later", retry_after=max(1, window["total_retry"])
            )

        created = await tenants.create_tenant(conn, name=f"sandbox-{uuid4().hex[:8]}")
        await conn.execute(
            "INSERT INTO sandbox_signups (tenant_id, client_hash) VALUES (%s, %s)",
            (created["tenant"]["id"], client_hash),
        )
    return created


async def run_race(
    pool: AsyncConnectionPool,
    conn: AsyncConnection,
    tenant_id: UUID,
    *,
    debit_account_id: UUID,
    credit_account_id: UUID,
    amount: int,
    attempts: int,
    concurrency: int,
) -> dict:
    """Fire `attempts` identical transfers at once and report what each one did.

    Each attempt is a real database transaction on its own pooled connection. The first
    wave (`concurrency` attempts) checks out its connections and then waits at a starting
    gate, so they hit Postgres together instead of trickling in as they connect; the rest
    run as connections free up. `conn` is the request's own connection, used for the
    before/after reads.
    """
    before = [
        await service.get_account(conn, tenant_id, account_id)
        for account_id in (debit_account_id, credit_account_id)
    ]
    currency = before[0]["currency"]
    if before[1]["currency"] != currency:
        raise CurrencyMismatch(
            f"account {credit_account_id} is denominated in {before[1]['currency']}, not {currency}"
        )
    entries = [
        EntryInput(debit_account_id, "debit", amount, currency),
        EntryInput(credit_account_id, "credit", amount, currency),
    ]
    run_id = uuid4().hex[:12]
    request_fingerprint = service.fingerprint(
        "race", {"debit": str(debit_account_id), "credit": str(credit_account_id), "amount": amount}
    )

    slots = asyncio.Semaphore(concurrency)
    wave = min(attempts, concurrency)
    ready = 0
    all_ready = asyncio.Event()
    go = asyncio.Event()
    t0 = 0.0

    def arrive() -> None:
        nonlocal ready
        ready += 1
        if ready == wave:
            all_ready.set()

    async def attempt(i: int) -> dict:
        result: dict = {"attempt": i, "transaction_id": None, "code": None}
        async with slots:
            try:
                async with pool.connection() as attempt_conn:
                    if not go.is_set():  # first wave: line up at the gate
                        arrive()
                        await go.wait()
                    result["started_ms"] = (time.perf_counter() - t0) * 1000
                    try:
                        txn, _ = await service.post_transaction(
                            attempt_conn,
                            tenant_id,
                            idempotency_key=f"race:{run_id}:{i}",
                            request_fingerprint=request_fingerprint,
                            entries=entries,
                            description=f"Race {run_id}, attempt {i + 1}",
                            metadata={"race": run_id},
                        )
                        result["transaction_id"] = txn["id"]
                    except LedgerError as exc:
                        result["code"] = exc.code
                    except pg_errors.LockNotAvailable:
                        result["code"] = "lock_timeout"
            except PgPoolTimeout:
                if not go.is_set():
                    arrive()
                    await go.wait()
                result["started_ms"] = (time.perf_counter() - t0) * 1000
                result["code"] = "pool_timeout"
        result["finished_ms"] = (time.perf_counter() - t0) * 1000
        result["outcome"] = "posted" if result["transaction_id"] else "rejected"
        return result

    async with asyncio.TaskGroup() as group:
        tasks = [group.create_task(attempt(i)) for i in range(attempts)]
        await all_ready.wait()
        t0 = time.perf_counter()
        go.set()
    results = [task.result() for task in tasks]

    after = [await service.get_account(conn, tenant_id, a["id"]) for a in before]
    mismatches = await service.audit_accounts(conn, tenant_id, [a["id"] for a in before])

    rejected: dict[str, int] = {}
    for r in results:
        if r["code"]:
            rejected[r["code"]] = rejected.get(r["code"], 0) + 1
    return {
        "attempts": attempts,
        "posted": sum(r["outcome"] == "posted" for r in results),
        "rejected": rejected,
        "concurrency": concurrency,
        "peak_in_flight": _peak_overlap(results),
        "elapsed_ms": max(r["finished_ms"] for r in results),
        "results": results,
        "before": before,
        "after": after,
        "audit": {"ok": not mismatches, "accounts_checked": len(before), "mismatches": mismatches},
    }


def _peak_overlap(results: list[dict]) -> int:
    """Most attempts that were inside the database at the same moment."""
    events = sorted(
        [(r["started_ms"], 1) for r in results] + [(r["finished_ms"], -1) for r in results],
        key=lambda event: (event[0], event[1]),  # at a tie, count the exit first
    )
    peak = current = 0
    for _, step in events:
        current += step
        peak = max(peak, current)
    return peak


# ---------------------------------------------------------------------------------------
# Webhook sink: a built-in receiver, so the console can show deliveries arriving
# ---------------------------------------------------------------------------------------
_KEPT_HEADERS = ("content-type", "user-agent")
MAX_SINK_BODY = 65536


def _sink_url(base_url: str, token: str) -> str:
    return f"{base_url}demo/sinks/{token}/receive"


async def create_sink(conn: AsyncConnection, tenant_id: UUID, *, base_url: str) -> dict:
    token = secrets.token_urlsafe(18)
    await conn.execute(
        "INSERT INTO demo_sinks (token, tenant_id) VALUES (%s, %s)", (token, tenant_id)
    )
    return {"token": token, "url": _sink_url(base_url, token), "fail_next": 0}


async def fail_next(
    conn: AsyncConnection, tenant_id: UUID, token: str, count: int, *, base_url: str
) -> dict:
    cur = await conn.execute(
        """
        UPDATE demo_sinks SET fail_next = %s
         WHERE token = %s AND tenant_id = %s RETURNING token, fail_next
        """,
        (count, token, tenant_id),
    )
    sink = await cur.fetchone()
    if sink is None:
        raise NotFound("no such sink")
    return {**sink, "url": _sink_url(base_url, token)}


async def sink_requests(
    conn: AsyncConnection, tenant_id: UUID, token: str, *, limit: int = 50
) -> list[dict]:
    cur = await conn.execute(
        """
        SELECT r.id, r.headers, r.body, r.responded_with, r.received_at
          FROM demo_sink_requests r JOIN demo_sinks s ON s.token = r.token
         WHERE r.token = %s AND s.tenant_id = %s
         ORDER BY r.id DESC LIMIT %s
        """,
        (token, tenant_id, limit),
    )
    return await cur.fetchall()


async def receive(conn: AsyncConnection, token: str, headers: dict[str, str], body: str) -> int:
    """Record a request and pick the status to answer with: 500 while failures are queued."""
    kept = {k: v for k, v in headers.items() if k in _KEPT_HEADERS or k.startswith("zerosum-")}
    async with conn.transaction():
        cur = await conn.execute(
            """
            UPDATE demo_sinks SET fail_next = fail_next - 1
             WHERE token = %s AND fail_next > 0 RETURNING token
            """,
            (token,),
        )
        if await cur.fetchone():
            status = 500
        else:
            cur = await conn.execute("SELECT 1 FROM demo_sinks WHERE token = %s", (token,))
            if await cur.fetchone() is None:
                raise NotFound("no such sink")
            status = 200
        await conn.execute(
            """
            INSERT INTO demo_sink_requests (token, headers, body, responded_with)
            VALUES (%s, %s, %s, %s)
            """,
            (token, Jsonb(kept), body, status),
        )
    return status
