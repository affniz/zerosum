"""Pending transfers (holds): reserve now, then post (capture) or void later.

Lifecycle: pending -> posted | voided | expired, exactly once (enforced by a trigger).

- Creating a hold moves its amount into the accounts' pending totals. The debit side's
  *available* balance drops immediately, and accounts_no_overdraft is checked against
  available, so holds and transfers can't jointly spend the same money.
- Posting releases the pending amount and posts an ordinary transaction for the captured
  amount (all of it, or part, with the rest released) in the same database transaction.
- Voiding, or expiry via the sweeper, just releases the pending amount.

Lock order everywhere: idempotency key (unique index) -> hold row -> account rows by id.
Transfers lock only accounts, in the same id order, so no cycle can form.
"""

from typing import Any
from uuid import UUID

from psycopg import AsyncConnection
from psycopg.types.json import Jsonb

from . import metrics, webhooks
from .errors import ExceedsHold, HoldExpired, HoldNotPending, IdempotencyKeyReused, NotFound
from .service import (
    AccountDelta,
    EntryInput,
    apply_account_deltas,
    check_accounts,
    insert_entries,
    insert_transaction_header,
    posting_deltas,
    replay_transaction,
)

_HOLD_COLUMNS = """
    id, debit_account_id, credit_account_id, currency, amount, status, expires_at,
    posted_amount, posted_transaction_id, description, metadata, created_at, resolved_at
"""


def _release(hold: dict, deltas: dict[UUID, AccountDelta] | None = None) -> dict:
    """Deltas that take a pending hold back out of both accounts' pending totals."""
    deltas = deltas if deltas is not None else {}
    deltas.setdefault(hold["debit_account_id"], AccountDelta()).debits_pending -= hold["amount"]
    deltas.setdefault(hold["credit_account_id"], AccountDelta()).credits_pending -= hold["amount"]
    return deltas


async def create_hold(
    conn: AsyncConnection,
    tenant_id: UUID,
    *,
    idempotency_key: str,
    request_fingerprint: str,
    debit_account_id: UUID,
    credit_account_id: UUID,
    amount: int,
    currency: str,
    expires_in_seconds: int,
    description: str | None = None,
    metadata: dict[str, Any] | None = None,
) -> tuple[dict, bool]:
    async with conn.transaction():
        # Claim the key first (its account FKs are deferred, so this takes no account
        # locks yet); a duplicate waits here for the original to commit or roll back.
        cur = await conn.execute(
            f"""
            INSERT INTO holds
                (tenant_id, idempotency_key, request_fingerprint, debit_account_id,
                 credit_account_id, currency, amount, expires_at, description, metadata)
            VALUES (%s, %s, %s, %s, %s, %s, %s, now() + make_interval(secs => %s), %s, %s)
            ON CONFLICT (tenant_id, idempotency_key) DO NOTHING
            RETURNING {_HOLD_COLUMNS}
            """,
            (
                tenant_id,
                idempotency_key,
                request_fingerprint,
                debit_account_id,
                credit_account_id,
                currency,
                amount,
                expires_in_seconds,
                description,
                Jsonb(metadata or {}),
            ),
        )
        hold = await cur.fetchone()
        if hold is None:
            metrics.IDEMPOTENT_REPLAYS.inc()
            return await _replay_hold(conn, tenant_id, idempotency_key, request_fingerprint), True

        await check_accounts(
            conn, tenant_id, [(debit_account_id, currency), (credit_account_id, currency)]
        )
        await apply_account_deltas(
            conn,
            {
                debit_account_id: AccountDelta(debits_pending=amount),
                credit_account_id: AccountDelta(credits_pending=amount),
            },
        )
        await webhooks.emit(conn, [(tenant_id, "hold.created", {"hold": hold})])
    return hold, False


async def get_hold(conn: AsyncConnection, tenant_id: UUID, hold_id: UUID) -> dict:
    cur = await conn.execute(
        f"SELECT {_HOLD_COLUMNS} FROM holds WHERE id = %s AND tenant_id = %s",
        (hold_id, tenant_id),
    )
    hold = await cur.fetchone()
    if hold is None:
        raise NotFound(f"hold {hold_id} does not exist")
    return hold


async def post_hold(
    conn: AsyncConnection,
    tenant_id: UUID,
    hold_id: UUID,
    *,
    idempotency_key: str,
    request_fingerprint: str,
    amount: int | None = None,
) -> tuple[dict, bool]:
    """Capture all or part of a pending hold. Returns (hold, replayed)."""
    async with conn.transaction():
        header = await insert_transaction_header(
            conn,
            tenant_id,
            idempotency_key=idempotency_key,
            request_fingerprint=request_fingerprint,
            description=f"Posting of hold {hold_id}",
            metadata={"hold_id": str(hold_id)},
        )
        if header is None:
            txn = await replay_transaction(conn, tenant_id, idempotency_key, request_fingerprint)
            cur = await conn.execute(
                f"""
                SELECT {_HOLD_COLUMNS} FROM holds
                 WHERE posted_transaction_id = %s AND tenant_id = %s
                """,
                (txn["id"], tenant_id),
            )
            hold = await cur.fetchone()
            if hold is None:  # the key belongs to some other kind of request
                raise IdempotencyKeyReused(
                    "this Idempotency-Key was already used for a different request"
                )
            metrics.IDEMPOTENT_REPLAYS.inc()
            return hold, True

        hold = await _lock_pending_hold(conn, tenant_id, hold_id)
        capture = hold["amount"] if amount is None else amount
        if capture > hold["amount"]:
            raise ExceedsHold(
                f"cannot post {capture}: hold {hold_id} is for {hold['amount']}",
                held=hold["amount"],
            )

        entries = [
            EntryInput(hold["debit_account_id"], "debit", capture, hold["currency"]),
            EntryInput(hold["credit_account_id"], "credit", capture, hold["currency"]),
        ]
        # Release the whole hold and post the captured part, as one update per account.
        await apply_account_deltas(conn, posting_deltas(entries, into=_release(hold)))
        posted_entries = await insert_entries(conn, tenant_id, header["id"], entries)
        cur = await conn.execute(
            f"""
            UPDATE holds
               SET status = 'posted', posted_amount = %s, posted_transaction_id = %s,
                   resolved_at = now()
             WHERE id = %s
            RETURNING {_HOLD_COLUMNS}
            """,
            (capture, header["id"], hold_id),
        )
        posted = await cur.fetchone()
        txn = {**header, "entries": posted_entries}
        await webhooks.emit(
            conn,
            [
                (tenant_id, "transaction.posted", {"transaction": txn}),
                (tenant_id, "hold.posted", {"hold": posted}),
            ],
        )
    metrics.TRANSACTIONS_POSTED.inc()
    return posted, False


async def void_hold(conn: AsyncConnection, tenant_id: UUID, hold_id: UUID) -> dict:
    """Release a pending hold. Naturally idempotent: voiding a voided hold is a no-op."""
    async with conn.transaction():
        cur = await conn.execute(
            f"SELECT {_HOLD_COLUMNS} FROM holds WHERE id = %s AND tenant_id = %s FOR UPDATE",
            (hold_id, tenant_id),
        )
        hold = await cur.fetchone()
        if hold is None:
            raise NotFound(f"hold {hold_id} does not exist")
        if hold["status"] == "voided":
            return hold
        if hold["status"] != "pending":
            raise HoldNotPending(f"hold {hold_id} is {hold['status']}", status=hold["status"])

        await apply_account_deltas(conn, _release(hold))
        cur = await conn.execute(
            f"""
            UPDATE holds SET status = 'voided', resolved_at = now()
             WHERE id = %s RETURNING {_HOLD_COLUMNS}
            """,
            (hold_id,),
        )
        voided = await cur.fetchone()
        await webhooks.emit(conn, [(tenant_id, "hold.voided", {"hold": voided})])
        return voided


async def expire_due(conn: AsyncConnection, *, batch_size: int = 500) -> int:
    """Release up to batch_size expired holds (across all tenants). Returns how many.

    Safe to run from every API worker at once: FOR UPDATE SKIP LOCKED gives each sweeper a
    disjoint set of holds instead of making them queue on (or double-release) the same ones.
    """
    async with conn.transaction():
        cur = await conn.execute(
            """
            SELECT id, debit_account_id, credit_account_id, amount
              FROM holds
             WHERE status = 'pending' AND expires_at <= now()
             ORDER BY expires_at
             LIMIT %s
               FOR UPDATE SKIP LOCKED
            """,
            (batch_size,),
        )
        due = await cur.fetchall()
        if not due:
            return 0
        deltas: dict[UUID, AccountDelta] = {}
        for hold in due:
            _release(hold, deltas)
        await apply_account_deltas(conn, deltas)
        cur = await conn.execute(
            f"""
            UPDATE holds SET status = 'expired', resolved_at = now() WHERE id = ANY(%s)
            RETURNING tenant_id, {_HOLD_COLUMNS}
            """,
            ([hold["id"] for hold in due],),
        )
        expired = await cur.fetchall()
        await webhooks.emit(
            conn, [(h.pop("tenant_id"), "hold.expired", {"hold": h}) for h in expired]
        )
    metrics.HOLDS_EXPIRED.inc(len(due))
    return len(due)


async def _lock_pending_hold(conn: AsyncConnection, tenant_id: UUID, hold_id: UUID) -> dict:
    cur = await conn.execute(
        f"""
        SELECT {_HOLD_COLUMNS}, expires_at <= now() AS is_expired
          FROM holds WHERE id = %s AND tenant_id = %s
           FOR UPDATE
        """,
        (hold_id, tenant_id),
    )
    hold = await cur.fetchone()
    if hold is None:
        raise NotFound(f"hold {hold_id} does not exist")
    if hold["status"] != "pending":
        raise HoldNotPending(f"hold {hold_id} is {hold['status']}", status=hold["status"])
    if hold.pop("is_expired"):
        # The sweeper releases it; until then it can't be captured.
        raise HoldExpired(f"hold {hold_id} expired at {hold['expires_at'].isoformat()}")
    return hold


async def _replay_hold(
    conn: AsyncConnection, tenant_id: UUID, idempotency_key: str, request_fingerprint: str
) -> dict:
    cur = await conn.execute(
        f"""
        SELECT {_HOLD_COLUMNS}, request_fingerprint FROM holds
         WHERE tenant_id = %s AND idempotency_key = %s
        """,
        (tenant_id, idempotency_key),
    )
    hold = await cur.fetchone()
    if hold.pop("request_fingerprint") != request_fingerprint:
        raise IdempotencyKeyReused("this Idempotency-Key was already used for a different request")
    return hold  # current state: it may have been posted or voided since
