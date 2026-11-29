"""The schema defends itself: these bypass the application and write raw SQL,
the way a buggy deploy or a well-meaning engineer in psql would."""

import uuid

import psycopg
import pytest

from zerosum import service
from zerosum.api import create_app
from zerosum.config import Settings


async def _new_transaction_id(conn) -> uuid.UUID:
    cur = await conn.execute(
        """
        INSERT INTO transactions (idempotency_key, request_fingerprint)
        VALUES (%s, 'raw-sql') RETURNING id
        """,
        (str(uuid.uuid4()),),
    )
    return (await cur.fetchone())["id"]


async def _insert_entry(conn, txn_id, account_id, direction, amount, currency="USD"):
    await conn.execute(
        """
        INSERT INTO entries (transaction_id, account_id, currency, direction, amount)
        VALUES (%s, %s, %s, %s, %s)
        """,
        (txn_id, account_id, currency, direction, amount),
    )


async def test_unbalanced_entries_fail_at_commit(ledger, pool):
    a, b = await ledger.account(), await ledger.account()
    async with pool.connection() as conn:
        with pytest.raises(psycopg.errors.CheckViolation, match="unbalanced"):
            async with conn.transaction():
                txn = await _new_transaction_id(conn)
                await _insert_entry(conn, txn, a, "debit", 100)
                await _insert_entry(conn, txn, b, "credit", 99)


async def test_transaction_without_entries_fails_at_commit(pool):
    async with pool.connection() as conn:
        with pytest.raises(psycopg.errors.CheckViolation, match="at least 2"):
            async with conn.transaction():
                await _new_transaction_id(conn)


async def test_cannot_append_entries_to_a_committed_transaction(ledger, pool):
    alice = await ledger.wallet(funded=100)
    txn = (await ledger.client.get(f"/accounts/{alice}/entries")).json()["data"][0]
    async with pool.connection() as conn:
        with pytest.raises(psycopg.errors.CheckViolation, match="unbalanced"):
            async with conn.transaction():
                await _insert_entry(conn, txn["transaction_id"], alice, "credit", 1_000_000)


@pytest.mark.parametrize(
    "statement",
    [
        "UPDATE entries SET amount = amount * 100",
        "DELETE FROM entries",
        "TRUNCATE entries CASCADE",
        "UPDATE transactions SET description = 'rewritten'",
        "DELETE FROM transactions",
    ],
)
async def test_history_is_append_only(ledger, pool, statement):
    await ledger.wallet(funded=100)  # make sure there is history to tamper with
    async with pool.connection() as conn:
        with pytest.raises(psycopg.errors.RaiseException, match="append-only"):
            await conn.execute(statement)


async def test_entry_currency_must_match_account_currency(ledger, pool):
    usd, other = await ledger.account(currency="USD"), await ledger.account(currency="USD")
    async with pool.connection() as conn:
        with pytest.raises(psycopg.errors.ForeignKeyViolation):
            async with conn.transaction():
                txn = await _new_transaction_id(conn)
                await _insert_entry(conn, txn, usd, "debit", 100, currency="EUR")
                await _insert_entry(conn, txn, other, "credit", 100, currency="EUR")


async def test_database_refuses_to_overdraw_even_without_the_app(ledger, pool):
    wallet = await ledger.wallet(funded=100)
    async with pool.connection() as conn:
        with pytest.raises(psycopg.errors.CheckViolation, match="accounts_no_overdraft"):
            await conn.execute(
                "UPDATE accounts SET debits_posted = debits_posted + 101 WHERE id = %s",
                (wallet,),
            )


@pytest.mark.parametrize(
    "assignment",
    [
        "credits_posted = credits_posted - 1",
        "currency = 'EUR'",
        "normal_balance = 'debit'",
    ],
)
async def test_account_identity_and_totals_cannot_be_rewound(ledger, pool, assignment):
    wallet = await ledger.wallet(funded=100)
    async with pool.connection() as conn:
        with pytest.raises(psycopg.errors.RaiseException):
            await conn.execute(f"UPDATE accounts SET {assignment} WHERE id = %s", (wallet,))


async def test_reconciliation_detects_drift_between_totals_and_entries(make_database):
    """Uses its own database, since it deliberately corrupts state."""
    app = create_app(Settings(database_url=make_database(), pool_min_size=1, pool_max_size=2))
    async with app.router.lifespan_context(app), app.state.pool.connection() as conn:
        assert (await service.reconcile(conn))["ok"]
        account = await service.create_account(
            conn, name="victim", currency="USD", normal_balance="credit", allow_overdraft=False
        )
        await conn.execute(
            "UPDATE accounts SET credits_posted = credits_posted + 500 WHERE id = %s",
            (account["id"],),
        )

        report = await service.reconcile(conn)

    assert not report["ok"]
    assert [m["account_id"] for m in report["account_mismatches"]] == [account["id"]]
    assert report["account_mismatches"][0]["credits_posted"] == 500
    assert report["account_mismatches"][0]["entry_credits"] == 0
