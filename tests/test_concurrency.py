"""The interesting failures in a ledger only show up under concurrency.

These tests fire real concurrent requests: each runs on its own pooled Postgres
connection, so the database sees genuinely interleaved transactions.
"""

import asyncio
import random
from collections import Counter

import psycopg


async def test_concurrent_withdrawals_cannot_overdraw(ledger):
    """The classic race: 50 x $10 against a $100 balance. A check-then-write
    implementation lets several through; ours must accept exactly 10."""
    wallet = await ledger.wallet(funded=100)
    sink = await ledger.wallet()

    responses = await asyncio.gather(*(ledger.transfer(wallet, sink, 10) for _ in range(50)))

    assert Counter(r.status_code for r in responses) == {201: 10, 422: 40}
    assert all(r.json()["code"] == "insufficient_funds" for r in responses if r.status_code == 422)
    assert await ledger.balance(wallet) == 0
    assert await ledger.balance(sink) == 100


async def test_opposing_transfers_do_not_deadlock(ledger):
    """A->B and B->A at the same time lock the same two rows. Without a global lock
    order, each holds one row and waits for the other."""
    a = await ledger.wallet(funded=10_000)
    b = await ledger.wallet(funded=10_000)

    responses = await asyncio.gather(
        *(ledger.transfer(a, b, 1) if i % 2 == 0 else ledger.transfer(b, a, 1) for i in range(200))
    )

    assert {r.status_code for r in responses} == {201}, [r.text for r in responses][:3]
    assert await ledger.balance(a) == 10_000
    assert await ledger.balance(b) == 10_000


async def test_unordered_row_locking_really_does_deadlock(ledger, pool):
    """Documents why service._update_account_totals sorts account ids before locking:
    the same two UPDATEs in opposite orders deadlock, deterministically."""
    a = await ledger.account(normal_balance="debit")
    b = await ledger.account(normal_balance="debit")
    bump = "UPDATE accounts SET debits_posted = debits_posted + 1 WHERE id = %s"

    async with pool.connection() as t1, pool.connection() as t2:
        await t1.execute("BEGIN")
        await t2.execute("BEGIN")
        await t1.execute(bump, (a,))  # t1 holds a
        await t2.execute(bump, (b,))  # t2 holds b
        results = await asyncio.gather(
            t1.execute(bump, (b,)),  # t1 waits for b ...
            t2.execute(bump, (a,)),  # ... t2 waits for a: cycle
            return_exceptions=True,
        )
        await t1.execute("ROLLBACK")
        await t2.execute("ROLLBACK")

    deadlocks = [r for r in results if isinstance(r, psycopg.errors.DeadlockDetected)]
    assert len(deadlocks) == 1, results


async def test_random_concurrent_traffic_conserves_money(ledger):
    """Property-style check: 400 random concurrent transfers among 8 wallets. Whatever
    interleaving the database picks, the outcome must be explainable by the responses."""
    wallets = [await ledger.wallet(funded=1_000) for _ in range(8)]
    rng = random.Random(20261129)
    plan = [(*rng.sample(wallets, 2), rng.randint(1, 400)) for _ in range(400)]

    responses = await asyncio.gather(
        *(ledger.transfer(src, dst, amount) for src, dst, amount in plan)
    )

    expected = dict.fromkeys(wallets, 1_000)
    for (src, dst, amount), r in zip(plan, responses, strict=True):
        assert r.status_code in (201, 422), r.text
        if r.status_code == 201:
            expected[src] -= amount
            expected[dst] += amount
        else:
            assert r.json()["code"] == "insufficient_funds"

    assert any(r.status_code == 201 for r in responses)
    for wallet in wallets:
        balance = await ledger.balance(wallet)
        assert balance == expected[wallet]
        assert balance >= 0
    assert sum(expected.values()) == 8 * 1_000, "money was created or destroyed"

    report = await ledger.reconcile()
    assert report["ok"], report
