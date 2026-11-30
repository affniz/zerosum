"""The schema defends itself: these bypass the application and write raw SQL,
the way a buggy deploy or a well-meaning engineer in psql would.

Most run as the API's own least-privilege role. Where that role isn't even allowed to try
(UPDATE on entries, say), they run as the schema owner instead, to show the triggers hold
for a role with full table privileges too. tests/test_privileges.py covers the grants."""

import uuid

import psycopg
import pytest
from conftest import authed_client, create_tenant, make_settings

from zerosum import service, tenants
from zerosum.api import create_app


async def _new_transaction_id(conn, tenant_id, *, reverses=None) -> uuid.UUID:
    cur = await conn.execute(
        """
        INSERT INTO transactions
            (tenant_id, idempotency_key, request_fingerprint, reverses_transaction_id)
        VALUES (%s, %s, 'raw-sql', %s) RETURNING id
        """,
        (tenant_id, str(uuid.uuid4()), reverses),
    )
    return (await cur.fetchone())["id"]


async def _insert_entry(conn, tenant_id, txn_id, account_id, direction, amount, currency="USD"):
    await conn.execute(
        """
        INSERT INTO entries (tenant_id, transaction_id, account_id, currency, direction, amount)
        VALUES (%s, %s, %s, %s, %s, %s)
        """,
        (tenant_id, txn_id, account_id, currency, direction, amount),
    )


async def test_unbalanced_entries_fail_at_commit(ledger, pool):
    a, b, t = await ledger.account(), await ledger.account(), ledger.tenant_id
    async with pool.connection() as conn:
        with pytest.raises(psycopg.errors.CheckViolation, match="unbalanced"):
            async with conn.transaction():
                txn = await _new_transaction_id(conn, t)
                await _insert_entry(conn, t, txn, a, "debit", 100)
                await _insert_entry(conn, t, txn, b, "credit", 99)


async def test_transaction_without_entries_fails_at_commit(ledger, pool):
    async with pool.connection() as conn:
        with pytest.raises(psycopg.errors.CheckViolation, match="at least 2"):
            async with conn.transaction():
                await _new_transaction_id(conn, ledger.tenant_id)


async def test_cannot_append_entries_to_a_committed_transaction(ledger, pool):
    alice = await ledger.wallet(funded=100)
    txn = (await ledger.client.get(f"/accounts/{alice}/entries")).json()["data"][0]
    async with pool.connection() as conn:
        with pytest.raises(psycopg.errors.CheckViolation, match="unbalanced"):
            async with conn.transaction():
                await _insert_entry(
                    conn, ledger.tenant_id, txn["transaction_id"], alice, "credit", 1_000_000
                )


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
async def test_history_is_append_only(ledger, owner_conn, statement):
    await ledger.wallet(funded=100)  # make sure there is history to tamper with
    with pytest.raises(psycopg.errors.RaiseException, match="append-only"):
        await owner_conn.execute(statement)


async def test_entry_currency_must_match_account_currency(ledger, pool):
    usd, other = await ledger.account(currency="USD"), await ledger.account(currency="USD")
    t = ledger.tenant_id
    async with pool.connection() as conn:
        with pytest.raises(psycopg.errors.ForeignKeyViolation):
            async with conn.transaction():
                txn = await _new_transaction_id(conn, t)
                await _insert_entry(conn, t, txn, usd, "debit", 100, currency="EUR")
                await _insert_entry(conn, t, txn, other, "credit", 100, currency="EUR")


async def test_entries_cannot_touch_another_tenants_account(app, ledger, http, pool):
    """Even hand-written SQL can't move money between tenants: the composite foreign key
    (account_id, tenant_id, currency) rejects it."""
    mine = await ledger.account()
    other = await create_tenant(http, "victim")
    async with authed_client(app, other["api_key"]["key"]) as victim_client:
        theirs = await victim_client.post(
            "/accounts", json={"name": "x", "currency": "USD", "normal_balance": "credit"}
        )
    theirs_id = theirs.json()["id"]
    t = ledger.tenant_id
    async with pool.connection() as conn:
        with pytest.raises(psycopg.errors.ForeignKeyViolation, match="account_tenant"):
            async with conn.transaction():
                txn = await _new_transaction_id(conn, t)
                await _insert_entry(conn, t, txn, theirs_id, "debit", 100)
                await _insert_entry(conn, t, txn, mine, "credit", 100)


async def test_cannot_reverse_another_tenants_transaction(ledger, http, pool):
    alice = await ledger.wallet(funded=100)
    txn_id = (await ledger.client.get(f"/accounts/{alice}/entries")).json()["data"][0][
        "transaction_id"
    ]
    other = await create_tenant(http, "intruder")
    async with pool.connection() as conn:
        with pytest.raises(psycopg.errors.ForeignKeyViolation, match="reverses_same_tenant"):
            await _new_transaction_id(conn, other["tenant"]["id"], reverses=txn_id)


async def test_api_keys_are_stored_only_as_hashes(tenant, pool):
    key = tenant["api_key"]["key"]
    async with pool.connection() as conn:
        cur = await conn.execute(
            "SELECT prefix, key_hash FROM api_keys WHERE id = %s", (tenant["api_key"]["id"],)
        )
        row = await cur.fetchone()
    assert row["key_hash"] == tenants.hash_key(key)
    assert key not in row.values()
    assert key.startswith(row["prefix"]) and len(row["prefix"]) < len(key) // 4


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
async def test_account_identity_and_totals_cannot_be_rewound(ledger, owner_conn, assignment):
    wallet = await ledger.wallet(funded=100)
    with pytest.raises(psycopg.errors.RaiseException):
        await owner_conn.execute(f"UPDATE accounts SET {assignment} WHERE id = %s", (wallet,))


async def test_reconciliation_detects_drift_between_totals_and_entries(make_database):
    """Uses its own database, since it deliberately corrupts state."""
    app = create_app(make_settings(make_database(), pool_min_size=1, pool_max_size=2))
    async with app.router.lifespan_context(app), app.state.pool.connection() as conn:
        assert (await service.reconcile(conn))["ok"]
        tenant_id = (await tenants.create_tenant(conn, name="t"))["tenant"]["id"]
        account = await service.create_account(
            conn,
            tenant_id,
            name="victim",
            currency="USD",
            normal_balance="credit",
            allow_overdraft=False,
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
