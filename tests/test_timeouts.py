"""Bounded waiting. Without timeouts, a transfer stuck behind a hot account's row lock (or a
leaked transaction) waits forever while holding a pooled connection, and enough of those
take the whole service down. Each timeout must fail fast, write nothing, and tell the
client it's safe to retry."""

import time

import pytest
from conftest import Ledger, authed_client, create_tenant, make_settings

from zerosum.api import create_app


async def test_pooled_connections_carry_the_timeouts(pool):
    async with pool.connection() as conn:
        cur = await conn.execute(
            """
            SELECT current_setting('lock_timeout') AS lock,
                   current_setting('statement_timeout') AS statement,
                   current_setting('idle_in_transaction_session_timeout') AS idle
            """
        )
        assert await cur.fetchone() == {"lock": "2s", "statement": "5s", "idle": "10s"}


@pytest.mark.parametrize(
    ("overrides", "expected_code"),
    [
        ({"lock_timeout_ms": 300}, "lock_timeout"),
        # With no lock_timeout, statement_timeout still bounds the wait.
        ({"lock_timeout_ms": 0, "statement_timeout_ms": 300}, "statement_timeout"),
    ],
)
async def test_waiting_on_a_locked_account_fails_fast_and_is_safe_to_retry(
    database_url, overrides, expected_code
):
    app = create_app(make_settings(database_url, **overrides))
    async with app.router.lifespan_context(app), authed_client(app, "unused") as http:
        tenant = await create_tenant(http)
        async with authed_client(app, tenant["api_key"]["key"]) as client:
            ledger = Ledger(client, tenant["tenant"]["id"])
            alice = await ledger.wallet(funded=100)
            bob = await ledger.wallet()

            # Another session holds alice's row lock (think: a stuck batch job).
            async with app.state.pool.connection() as blocker:
                await blocker.execute("BEGIN")
                await blocker.execute("SELECT 1 FROM accounts WHERE id = %s FOR UPDATE", (alice,))
                started = time.perf_counter()
                stuck = await ledger.transfer(alice, bob, 40, key="payout-7")
                waited = time.perf_counter() - started
                await blocker.execute("ROLLBACK")

            assert stuck.status_code == 503, stuck.text
            assert stuck.json()["code"] == expected_code
            assert stuck.headers["Retry-After"] == "1"
            assert 0.25 < waited < 2.0
            assert await ledger.balance(alice) == 100, "a timed-out transfer must write nothing"

            # Same key after the lock clears: executes for real (not a replay).
            retry = await ledger.transfer(alice, bob, 40, key="payout-7")
            assert retry.status_code == 201
            assert "Idempotent-Replayed" not in retry.headers
            assert await ledger.balance(alice) == 60
            assert await ledger.balance(bob) == 40


async def test_exhausted_connection_pool_returns_503_instead_of_hanging(database_url):
    app = create_app(
        make_settings(database_url, pool_min_size=1, pool_max_size=1, pool_timeout_s=0.3)
    )
    async with app.router.lifespan_context(app), authed_client(app, "unused") as http:
        tenant = await create_tenant(http)
        async with (
            authed_client(app, tenant["api_key"]["key"]) as client,
            app.state.pool.connection(),  # take the only connection
        ):
            started = time.perf_counter()
            r = await client.post(
                "/accounts", json={"name": "x", "currency": "USD", "normal_balance": "credit"}
            )
            waited = time.perf_counter() - started

    assert r.status_code == 503
    assert r.json()["code"] == "pool_timeout"
    assert r.headers["Retry-After"] == "1"
    assert waited < 1.0
