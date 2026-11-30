"""Core ledger operations.

Every function takes an open connection (autocommit mode, dict rows) and owns its own
database transaction boundaries. The HTTP layer only translates requests and errors.

Every tenant-facing function takes the caller's tenant_id and scopes its queries by it.
Another tenant's resources are reported as "not found", so their existence never leaks.
The schema's composite foreign keys back this up (migrations/0002_tenants.sql).
"""

import hashlib
import json
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Literal
from uuid import UUID

from psycopg import AsyncConnection
from psycopg import errors as pg_errors
from psycopg.types.json import Jsonb

from . import metrics, webhooks
from .errors import (
    AlreadyReversed,
    CurrencyMismatch,
    IdempotencyKeyReused,
    InsufficientFunds,
    NotFound,
    UnbalancedTransaction,
)

Direction = Literal["debit", "credit"]
_OPPOSITE: dict[str, Direction] = {"debit": "credit", "credit": "debit"}

_ACCOUNT_COLUMNS = """
    id, name, currency, normal_balance, allow_overdraft,
    debits_posted, credits_posted, balance,
    debits_pending, credits_pending, available, created_at
"""


@dataclass(frozen=True, slots=True)
class EntryInput:
    account_id: UUID
    direction: Direction
    amount: int
    currency: str


def fingerprint(operation: str, payload: Any) -> str:
    """Stable hash of what a request asked for, used to detect idempotency-key reuse."""
    canonical = json.dumps(
        {"op": operation, "payload": payload},
        sort_keys=True,
        separators=(",", ":"),
        default=str,
    )
    return hashlib.sha256(canonical.encode()).hexdigest()


# ---------------------------------------------------------------------------------------
# Accounts
# ---------------------------------------------------------------------------------------
async def create_account(
    conn: AsyncConnection,
    tenant_id: UUID,
    *,
    name: str,
    currency: str,
    normal_balance: Direction,
    allow_overdraft: bool,
) -> dict:
    cur = await conn.execute(
        f"""
        INSERT INTO accounts (tenant_id, name, currency, normal_balance, allow_overdraft)
        VALUES (%s, %s, %s, %s, %s)
        RETURNING {_ACCOUNT_COLUMNS}
        """,
        (tenant_id, name, currency, normal_balance, allow_overdraft),
    )
    return await cur.fetchone()


async def get_account(conn: AsyncConnection, tenant_id: UUID, account_id: UUID) -> dict:
    cur = await conn.execute(
        f"SELECT {_ACCOUNT_COLUMNS} FROM accounts WHERE id = %s AND tenant_id = %s",
        (account_id, tenant_id),
    )
    account = await cur.fetchone()
    if account is None:
        raise NotFound(f"account {account_id} does not exist")
    return account


async def list_accounts(
    conn: AsyncConnection, tenant_id: UUID, *, limit: int, after: UUID | None
) -> dict:
    """The tenant's accounts, oldest first (ids are uuidv7), with keyset pagination."""
    query = f"""
        SELECT {_ACCOUNT_COLUMNS} FROM accounts
         WHERE tenant_id = %s {{cursor}}
         ORDER BY id
         LIMIT %s
    """
    if after is None:
        cur = await conn.execute(query.format(cursor=""), (tenant_id, limit + 1))
    else:
        cur = await conn.execute(query.format(cursor="AND id > %s"), (tenant_id, after, limit + 1))
    rows = await cur.fetchall()
    has_more = len(rows) > limit
    rows = rows[:limit]
    return {"data": rows, "next_cursor": str(rows[-1]["id"]) if has_more else None}


async def balance_as_of(
    conn: AsyncConnection, tenant_id: UUID, account_id: UUID, as_of: datetime
) -> dict:
    """Balance at a point in time, recomputed from the immutable entry log."""
    account = await get_account(conn, tenant_id, account_id)
    cur = await conn.execute(
        """
        SELECT coalesce(sum(CASE WHEN direction = %s THEN amount ELSE -amount END), 0)::bigint
               AS balance
          FROM entries
         WHERE account_id = %s AND created_at <= %s
        """,
        (account["normal_balance"], account_id, as_of),
    )
    row = await cur.fetchone()
    return {
        "account_id": account_id,
        "currency": account["currency"],
        "balance": row["balance"],
        "as_of": as_of,
    }


async def list_entries(
    conn: AsyncConnection, tenant_id: UUID, account_id: UUID, *, limit: int, before: int | None
) -> dict:
    """An account's entries, newest first, with keyset (not OFFSET) pagination."""
    await get_account(conn, tenant_id, account_id)  # 404 unless it's the caller's account
    query = """
        SELECT e.id, e.transaction_id, e.direction, e.amount, e.currency, e.created_at,
               t.description
          FROM entries e
          JOIN transactions t ON t.id = e.transaction_id
         WHERE e.account_id = %s {cursor}
         ORDER BY e.id DESC
         LIMIT %s
    """
    # Two static query shapes rather than "(%s IS NULL OR e.id < %s)", which defeats the
    # index once psycopg switches to a generic prepared plan.
    if before is None:
        cur = await conn.execute(query.format(cursor=""), (account_id, limit + 1))
    else:
        cur = await conn.execute(
            query.format(cursor="AND e.id < %s"), (account_id, before, limit + 1)
        )
    rows = await cur.fetchall()
    has_more = len(rows) > limit
    rows = rows[:limit]
    return {"data": rows, "next_cursor": str(rows[-1]["id"]) if has_more else None}


# ---------------------------------------------------------------------------------------
# Transactions
# ---------------------------------------------------------------------------------------
async def get_transaction(conn: AsyncConnection, tenant_id: UUID, transaction_id: UUID) -> dict:
    cur = await conn.execute(
        """
        SELECT id, description, metadata, reverses_transaction_id, created_at
          FROM transactions WHERE id = %s AND tenant_id = %s
        """,
        (transaction_id, tenant_id),
    )
    txn = await cur.fetchone()
    if txn is None:
        raise NotFound(f"transaction {transaction_id} does not exist")
    cur = await conn.execute(
        """
        SELECT id, account_id, direction, amount, currency
          FROM entries WHERE transaction_id = %s ORDER BY id
        """,
        (transaction_id,),
    )
    return {**txn, "entries": await cur.fetchall()}


async def post_transaction(
    conn: AsyncConnection,
    tenant_id: UUID,
    *,
    idempotency_key: str,
    request_fingerprint: str,
    entries: list[EntryInput],
    description: str | None = None,
    metadata: dict[str, Any] | None = None,
    reverses_transaction_id: UUID | None = None,
) -> tuple[dict, bool]:
    """Atomically post a balanced set of entries. Returns (transaction, replayed).

    Idempotency: the header row is inserted first with ON CONFLICT DO NOTHING on
    (tenant_id, key), so keys are scoped per tenant.
    If another request with the same key is in flight, Postgres makes this INSERT wait on
    the unique index until that request commits (-> we replay its result) or rolls back
    (-> we proceed and do the work ourselves). Exactly one request ever does the work.
    Failed attempts roll back completely, so retrying a failed request re-executes it.
    """
    assert_balanced(entries)
    try:
        async with conn.transaction():
            header = await insert_transaction_header(
                conn,
                tenant_id,
                idempotency_key=idempotency_key,
                request_fingerprint=request_fingerprint,
                description=description,
                metadata=metadata,
                reverses_transaction_id=reverses_transaction_id,
            )
            if header is None:
                txn = await replay_transaction(
                    conn, tenant_id, idempotency_key, request_fingerprint
                )
                metrics.IDEMPOTENT_REPLAYS.inc()
                return txn, True

            await check_accounts(conn, tenant_id, [(e.account_id, e.currency) for e in entries])
            # Take the account row locks *before* inserting entries. The entries' foreign key
            # makes Postgres take a KEY SHARE lock on each referenced account row; if this
            # transaction already holds the row's update lock that's free, but if not it has
            # to be merged with every concurrent locker into a MultiXact. On a hot account
            # the "lock last" order created ~6 MultiXacts per transfer and cut throughput
            # ~40% (see docs/DESIGN.md).
            await apply_account_deltas(conn, posting_deltas(entries))
            posted = await insert_entries(conn, tenant_id, header["id"], entries)
            txn = {**header, "entries": posted}
            # The outbox: the event and its deliveries commit with the money, or not at all.
            await webhooks.emit(conn, [(tenant_id, "transaction.posted", {"transaction": txn})])
        # COMMIT happened here; the deferred balance trigger ran as part of it.
    except pg_errors.UniqueViolation as exc:
        if exc.diag.constraint_name == "transactions_reversed_once":
            raise AlreadyReversed(
                f"transaction {reverses_transaction_id} has already been reversed",
                transaction_id=str(reverses_transaction_id),
            ) from exc
        raise
    except pg_errors.CheckViolation as exc:
        # Backstop: only reachable if application-level validation is ever wrong.
        if exc.diag.constraint_name == "transactions_must_balance":
            raise UnbalancedTransaction(exc.diag.message_primary or str(exc)) from exc
        raise

    metrics.TRANSACTIONS_POSTED.inc()
    return txn, False


async def reverse_transaction(
    conn: AsyncConnection,
    tenant_id: UUID,
    *,
    transaction_id: UUID,
    idempotency_key: str,
    request_fingerprint: str,
    description: str | None = None,
) -> tuple[dict, bool]:
    """Undo a transaction by posting its mirror image. History is never edited."""
    original = await get_transaction(conn, tenant_id, transaction_id)
    mirrored = [
        EntryInput(
            account_id=e["account_id"],
            direction=_OPPOSITE[e["direction"]],
            amount=e["amount"],
            currency=e["currency"],
        )
        for e in original["entries"]
    ]
    return await post_transaction(
        conn,
        tenant_id,
        idempotency_key=idempotency_key,
        request_fingerprint=request_fingerprint,
        entries=mirrored,
        description=description or f"Reversal of {transaction_id}",
        metadata={"reversal_of": str(transaction_id)},
        reverses_transaction_id=transaction_id,
    )


# ---------------------------------------------------------------------------------------
# Building blocks shared by transfers and holds (each must run inside a transaction)
# ---------------------------------------------------------------------------------------
@dataclass(slots=True)
class AccountDelta:
    """Signed changes to one account's totals. Posted totals only grow; pending ones also
    shrink when a hold is released."""

    debits_posted: int = 0
    credits_posted: int = 0
    debits_pending: int = 0
    credits_pending: int = 0


def posting_deltas(
    entries: list[EntryInput], into: dict[UUID, AccountDelta] | None = None
) -> dict[UUID, AccountDelta]:
    deltas = into if into is not None else defaultdict(AccountDelta)
    for e in entries:
        if e.direction == "debit":
            deltas[e.account_id].debits_posted += e.amount
        else:
            deltas[e.account_id].credits_posted += e.amount
    return deltas


def assert_balanced(entries: list[EntryInput]) -> None:
    if len(entries) < 2:
        raise UnbalancedTransaction("a transaction needs at least two entries")
    net: dict[str, int] = defaultdict(int)
    for e in entries:
        net[e.currency] += e.amount if e.direction == "debit" else -e.amount
    off = {currency: amount for currency, amount in net.items() if amount != 0}
    if off:
        detail = ", ".join(f"{c} off by {abs(a)}" for c, a in sorted(off.items()))
        raise UnbalancedTransaction(f"debits must equal credits per currency ({detail})")


async def insert_transaction_header(
    conn: AsyncConnection,
    tenant_id: UUID,
    *,
    idempotency_key: str,
    request_fingerprint: str,
    description: str | None,
    metadata: dict[str, Any] | None,
    reverses_transaction_id: UUID | None = None,
) -> dict | None:
    """Claim the idempotency key. Returns None if the key was already used."""
    cur = await conn.execute(
        """
        INSERT INTO transactions
            (tenant_id, idempotency_key, request_fingerprint, description, metadata,
             reverses_transaction_id)
        VALUES (%s, %s, %s, %s, %s, %s)
        ON CONFLICT (tenant_id, idempotency_key) DO NOTHING
        RETURNING id, description, metadata, reverses_transaction_id, created_at
        """,
        (
            tenant_id,
            idempotency_key,
            request_fingerprint,
            description,
            Jsonb(metadata or {}),
            reverses_transaction_id,
        ),
    )
    return await cur.fetchone()


async def insert_entries(
    conn: AsyncConnection, tenant_id: UUID, transaction_id: UUID, entries: list[EntryInput]
) -> list[dict]:
    # One round-trip for all entries, and RETURNING gives us the response body without
    # re-reading what we just wrote.
    cur = await conn.execute(
        """
        INSERT INTO entries
            (tenant_id, transaction_id, account_id, currency, direction, amount)
        SELECT %s, %s, e.account_id, e.currency, e.direction, e.amount
          FROM unnest(%s::uuid[], %s::text[], %s::text[], %s::bigint[])
               AS e(account_id, currency, direction, amount)
        RETURNING id, account_id, direction, amount, currency
        """,
        (
            tenant_id,
            transaction_id,
            [e.account_id for e in entries],
            [e.currency for e in entries],
            [e.direction for e in entries],
            [e.amount for e in entries],
        ),
    )
    return sorted(await cur.fetchall(), key=lambda row: row["id"])


async def replay_transaction(
    conn: AsyncConnection, tenant_id: UUID, idempotency_key: str, request_fingerprint: str
) -> dict:
    cur = await conn.execute(
        """
        SELECT id, request_fingerprint FROM transactions
         WHERE tenant_id = %s AND idempotency_key = %s
        """,
        (tenant_id, idempotency_key),
    )
    existing = await cur.fetchone()
    if existing["request_fingerprint"] != request_fingerprint:
        raise IdempotencyKeyReused("this Idempotency-Key was already used for a different request")
    return await get_transaction(conn, tenant_id, existing["id"])


async def check_accounts(
    conn: AsyncConnection, tenant_id: UUID, accounts: list[tuple[UUID, str]]
) -> None:
    """Friendly 404/422s up front for (account_id, currency) pairs. The composite foreign
    keys would reject these anyway. Another tenant's account looks exactly like a missing
    one."""
    account_ids = list({account_id for account_id, _ in accounts})
    cur = await conn.execute(
        "SELECT id, currency FROM accounts WHERE id = ANY(%s) AND tenant_id = %s",
        (account_ids, tenant_id),
    )
    currency_of = {row["id"]: row["currency"] for row in await cur.fetchall()}
    for account_id, currency in accounts:
        if account_id not in currency_of:
            raise NotFound(f"account {account_id} does not exist")
        if currency_of[account_id] != currency:
            raise CurrencyMismatch(
                f"account {account_id} is denominated in {currency_of[account_id]}, not {currency}"
            )


async def apply_account_deltas(conn: AsyncConnection, deltas: dict[UUID, AccountDelta]) -> None:
    # Lock account rows in one global order (by id). Two operations touching the same pair
    # of accounts in opposite directions then queue on the same first row instead of each
    # holding one row and waiting for the other, so deadlocks cannot happen. Transfers,
    # holds and the expiry sweeper all come through here, so they share that order.
    for account_id in sorted(deltas):
        d = deltas[account_id]
        try:
            # The UPDATE takes the row lock and, under READ COMMITTED, re-reads the latest
            # committed totals after waiting. accounts_no_overdraft (on the *available*
            # balance) is then checked against that fresh value, so there's no
            # read-check-write race to get wrong.
            await conn.execute(
                """
                UPDATE accounts
                   SET debits_posted   = debits_posted   + %s,
                       credits_posted  = credits_posted  + %s,
                       debits_pending  = debits_pending  + %s,
                       credits_pending = credits_pending + %s
                 WHERE id = %s
                """,
                (
                    d.debits_posted,
                    d.credits_posted,
                    d.debits_pending,
                    d.credits_pending,
                    account_id,
                ),
            )
        except pg_errors.CheckViolation as exc:
            if exc.diag.constraint_name == "accounts_no_overdraft":
                raise InsufficientFunds(
                    f"account {account_id} has insufficient available funds",
                    account_id=str(account_id),
                ) from exc
            raise


# ---------------------------------------------------------------------------------------
# Reconciliation
# ---------------------------------------------------------------------------------------
async def audit_accounts(
    conn: AsyncConnection, tenant_id: UUID, account_ids: list[UUID]
) -> list[dict]:
    """A tenant-scoped slice of reconcile(): do these accounts' cached posted totals match
    their entries? Returns the mismatches (none, if the ledger is doing its job)."""
    async with conn.transaction():
        await conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        cur = await conn.execute(
            """
            SELECT a.id AS account_id, a.debits_posted, a.credits_posted,
                   coalesce(sum(e.amount) FILTER (WHERE e.direction = 'debit'), 0)::bigint
                       AS entry_debits,
                   coalesce(sum(e.amount) FILTER (WHERE e.direction = 'credit'), 0)::bigint
                       AS entry_credits
              FROM accounts a
              LEFT JOIN entries e ON e.account_id = a.id
             WHERE a.id = ANY(%s) AND a.tenant_id = %s
             GROUP BY a.id
            """,
            (account_ids, tenant_id),
        )
        rows = await cur.fetchall()
    return [
        row
        for row in rows
        if (row["debits_posted"], row["credits_posted"])
        != (row["entry_debits"], row["entry_credits"])
    ]


async def reconcile(conn: AsyncConnection) -> dict:
    """Prove the cached account totals match the entry log, every transaction balances,
    and pending totals match the open holds.

    Admin-only and cross-tenant. Runs in one REPEATABLE READ snapshot so concurrent writes
    can't cause false alarms between the individual checks. It scans every entry, so it
    lifts the per-connection statement timeout for its own transaction only.
    """
    async with conn.transaction():
        await conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        await conn.execute("SET LOCAL statement_timeout = '10min'")
        cur = await conn.execute(
            """
            WITH totals AS (
                SELECT account_id,
                       coalesce(sum(amount) FILTER (WHERE direction = 'debit'), 0)  AS debits,
                       coalesce(sum(amount) FILTER (WHERE direction = 'credit'), 0) AS credits
                  FROM entries
                 GROUP BY account_id
            )
            SELECT a.id AS account_id,
                   a.debits_posted, a.credits_posted,
                   coalesce(t.debits, 0)::bigint  AS entry_debits,
                   coalesce(t.credits, 0)::bigint AS entry_credits
              FROM accounts a
              LEFT JOIN totals t ON t.account_id = a.id
             WHERE a.debits_posted  <> coalesce(t.debits, 0)
                OR a.credits_posted <> coalesce(t.credits, 0)
            """
        )
        account_mismatches = await cur.fetchall()
        cur = await conn.execute(
            """
            SELECT transaction_id, currency,
                   coalesce(sum(amount) FILTER (WHERE direction = 'debit'), 0)::bigint  AS debits,
                   coalesce(sum(amount) FILTER (WHERE direction = 'credit'), 0)::bigint AS credits
              FROM entries
             GROUP BY transaction_id, currency
            HAVING coalesce(sum(amount) FILTER (WHERE direction = 'debit'), 0)
                <> coalesce(sum(amount) FILTER (WHERE direction = 'credit'), 0)
            """
        )
        unbalanced = await cur.fetchall()
        # Pending totals must equal the sum of each account's still-open holds.
        cur = await conn.execute(
            """
            WITH open_holds AS (
                SELECT debit_account_id AS account_id, amount AS debits, 0 AS credits
                  FROM holds WHERE status = 'pending'
                UNION ALL
                SELECT credit_account_id, 0, amount
                  FROM holds WHERE status = 'pending'
            ), totals AS (
                SELECT account_id, sum(debits) AS debits, sum(credits) AS credits
                  FROM open_holds GROUP BY account_id
            )
            SELECT a.id AS account_id,
                   a.debits_pending, a.credits_pending,
                   coalesce(t.debits, 0)::bigint  AS hold_debits,
                   coalesce(t.credits, 0)::bigint AS hold_credits
              FROM accounts a
              LEFT JOIN totals t ON t.account_id = a.id
             WHERE a.debits_pending  <> coalesce(t.debits, 0)
                OR a.credits_pending <> coalesce(t.credits, 0)
            """
        )
        pending_mismatches = await cur.fetchall()
        cur = await conn.execute(
            """
            SELECT (SELECT count(*) FROM accounts) AS accounts_checked,
                   (SELECT count(*) FROM entries)  AS entries_checked,
                   now() AS checked_at
            """
        )
        counts = await cur.fetchone()

    return {
        "ok": not account_mismatches and not unbalanced and not pending_mismatches,
        **counts,
        "account_mismatches": account_mismatches,
        "unbalanced_transactions": unbalanced,
        "pending_mismatches": pending_mismatches,
    }
