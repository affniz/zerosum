"""Pending transfers (holds): reserve, then post, void, or let expire."""

import asyncio
import uuid
from collections import Counter

import psycopg
import pytest
from conftest import authed_client, create_tenant, make_settings

from zerosum import holds as hold_service
from zerosum import service, tenants
from zerosum.api import create_app


async def _created(response) -> dict:
    assert response.status_code == 201, response.text
    return response.json()


async def _drain_expired(pool) -> int:
    async with pool.connection() as conn:
        total = 0
        while n := await hold_service.expire_due(conn):
            total += n
        return total


# --- lifecycle -----------------------------------------------------------------------------
async def test_hold_reserves_available_funds_but_moves_nothing(ledger):
    wallet = await ledger.wallet(funded=1_000)
    merchant = await ledger.wallet()

    hold = await _created(await ledger.hold(wallet, merchant, 300, description="hotel"))

    assert hold["status"] == "pending"
    assert hold["posted_transaction_id"] is None
    w, m = await ledger.get_account(wallet), await ledger.get_account(merchant)
    assert (w["balance"], w["available"], w["debits_pending"]) == (1_000, 700, 300)
    assert (m["balance"], m["available"], m["credits_pending"]) == (0, 0, 300), (
        "incoming pending funds aren't spendable until posted"
    )


async def test_posting_captures_the_hold_as_a_real_transaction(ledger):
    wallet = await ledger.wallet(funded=1_000)
    merchant = await ledger.wallet()
    hold = await _created(await ledger.hold(wallet, merchant, 300))

    r = await ledger.post_hold(hold["id"])

    assert r.status_code == 200, r.text
    posted = r.json()
    assert posted["status"] == "posted"
    assert posted["posted_amount"] == 300
    assert posted["resolved_at"] is not None
    w, m = await ledger.get_account(wallet), await ledger.get_account(merchant)
    assert (w["balance"], w["available"], w["debits_pending"]) == (700, 700, 0)
    assert (m["balance"], m["available"], m["credits_pending"]) == (300, 300, 0)

    txn = (await ledger.client.get(f"/transactions/{posted['posted_transaction_id']}")).json()
    assert txn["metadata"] == {"hold_id": hold["id"]}
    assert sorted(e["amount"] for e in txn["entries"]) == [300, 300]
    assert (await ledger.reconcile())["ok"]


async def test_partial_capture_releases_the_remainder(ledger):
    """A $500 hotel pre-authorization settles for $120."""
    wallet = await ledger.wallet(funded=1_000)
    hotel = await ledger.wallet()
    hold = await _created(await ledger.hold(wallet, hotel, 500))

    r = await ledger.post_hold(hold["id"], amount=120)

    assert r.status_code == 200, r.text
    assert r.json()["posted_amount"] == 120
    w = await ledger.get_account(wallet)
    assert (w["balance"], w["available"], w["debits_pending"]) == (880, 880, 0)
    assert await ledger.balance(hotel) == 120


async def test_cannot_capture_more_than_was_held(ledger):
    wallet = await ledger.wallet(funded=1_000)
    hold = await _created(await ledger.hold(wallet, await ledger.wallet(), 100))

    r = await ledger.post_hold(hold["id"], amount=101)

    assert r.status_code == 422
    assert r.json()["code"] == "exceeds_hold"
    assert (await ledger.client.get(f"/holds/{hold['id']}")).json()["status"] == "pending"


async def test_void_releases_funds_and_is_idempotent(ledger):
    wallet = await ledger.wallet(funded=1_000)
    hold = await _created(await ledger.hold(wallet, await ledger.wallet(), 400))

    first = await ledger.void_hold(hold["id"])
    again = await ledger.void_hold(hold["id"])

    assert first.status_code == again.status_code == 200
    assert first.json()["status"] == again.json()["status"] == "voided"
    w = await ledger.get_account(wallet)
    assert (w["balance"], w["available"], w["debits_pending"]) == (1_000, 1_000, 0)

    post = await ledger.post_hold(hold["id"])
    assert post.status_code == 409
    assert post.json()["code"] == "hold_not_pending"
    assert post.json()["status"] == "voided"


async def test_cannot_void_a_posted_hold(ledger):
    wallet = await ledger.wallet(funded=1_000)
    hold = await _created(await ledger.hold(wallet, await ledger.wallet(), 100))
    assert (await ledger.post_hold(hold["id"])).status_code == 200

    r = await ledger.void_hold(hold["id"])
    assert r.status_code == 409
    assert r.json()["code"] == "hold_not_pending"
    assert await ledger.balance(wallet) == 900


async def test_held_funds_cannot_be_spent_by_transfers(ledger):
    wallet = await ledger.wallet(funded=100)
    await _created(await ledger.hold(wallet, await ledger.wallet(), 80))
    elsewhere = await ledger.wallet()

    too_much = await ledger.transfer(wallet, elsewhere, 30)
    assert too_much.status_code == 422
    assert too_much.json()["code"] == "insufficient_funds"
    assert (await ledger.transfer(wallet, elsewhere, 20)).status_code == 201


async def test_a_hold_needs_available_funds(ledger):
    wallet = await ledger.wallet(funded=100)
    r = await ledger.hold(wallet, await ledger.wallet(), 101)
    assert r.status_code == 422
    assert r.json()["code"] == "insufficient_funds"
    assert (await ledger.get_account(wallet))["debits_pending"] == 0


@pytest.mark.parametrize(
    "overrides", [{"expires_in_seconds": 0}, {"expires_in_seconds": 1.5}, {"amount": 0}]
)
async def test_hold_request_validation(ledger, overrides):
    wallet = await ledger.wallet(funded=100)
    body = {"amount": 10} | overrides
    amount = body.pop("amount")
    r = await ledger.hold(wallet, await ledger.wallet(), amount, **body)
    assert r.status_code == 422


# --- idempotency ---------------------------------------------------------------------------
async def test_creating_a_hold_is_idempotent(ledger):
    wallet = await ledger.wallet(funded=1_000)
    merchant = await ledger.wallet()

    first = await ledger.hold(wallet, merchant, 300, key="auth-42")
    retry = await ledger.hold(wallet, merchant, 300, key="auth-42")
    different = await ledger.hold(wallet, merchant, 999, key="auth-42")

    assert first.status_code == retry.status_code == 201
    assert retry.json()["id"] == first.json()["id"]
    assert retry.headers["Idempotent-Replayed"] == "true"
    assert different.status_code == 422
    assert (await ledger.get_account(wallet))["available"] == 700, "reserved only once"


async def test_posting_a_hold_is_idempotent(ledger):
    wallet = await ledger.wallet(funded=1_000)
    merchant = await ledger.wallet()
    hold = await _created(await ledger.hold(wallet, merchant, 300))

    first = await ledger.post_hold(hold["id"], key="capture-42")
    retry = await ledger.post_hold(hold["id"], key="capture-42")

    assert first.status_code == retry.status_code == 200
    assert retry.json() == first.json()
    assert retry.headers["Idempotent-Replayed"] == "true"
    assert await ledger.balance(merchant) == 300


# --- expiry --------------------------------------------------------------------------------
async def test_expired_holds_cannot_be_posted_and_the_sweeper_releases_them(ledger, pool):
    wallet = await ledger.wallet(funded=1_000)
    hold = await _created(
        await ledger.hold(wallet, await ledger.wallet(), 250, expires_in_seconds=1)
    )
    await asyncio.sleep(1.1)

    late = await ledger.post_hold(hold["id"])
    assert late.status_code == 409
    assert late.json()["code"] == "hold_expired"

    assert await _drain_expired(pool) >= 1
    swept = (await ledger.client.get(f"/holds/{hold['id']}")).json()
    assert swept["status"] == "expired"
    w = await ledger.get_account(wallet)
    assert (w["available"], w["debits_pending"]) == (1_000, 0)
    assert (await ledger.reconcile())["ok"]


async def test_concurrent_sweepers_release_each_hold_exactly_once(ledger, pool):
    """Four sweepers (think: four API workers) race over the same expired holds. SKIP
    LOCKED must hand each hold to exactly one of them. A double release would drive a
    pending total negative, which the schema rejects."""
    await _drain_expired(pool)
    wallets = [await ledger.wallet(funded=10_000) for _ in range(4)]
    merchant = await ledger.wallet()
    for i in range(60):
        await _created(await ledger.hold(wallets[i % 4], merchant, 10, expires_in_seconds=1))
    await asyncio.sleep(1.1)

    async def sweeper() -> int:
        async with pool.connection() as conn:
            released = 0
            while n := await hold_service.expire_due(conn, batch_size=7):
                released += n
            return released

    per_sweeper = await asyncio.gather(*(sweeper() for _ in range(4)))

    assert sum(per_sweeper) == 60, per_sweeper
    for wallet in wallets:
        account = await ledger.get_account(wallet)
        assert (account["available"], account["debits_pending"]) == (10_000, 0)
    assert (await ledger.get_account(merchant))["credits_pending"] == 0
    assert (await ledger.reconcile())["ok"]


# --- races ---------------------------------------------------------------------------------
async def test_concurrent_holds_cannot_over_reserve(ledger):
    wallet = await ledger.wallet(funded=100)
    merchant = await ledger.wallet()

    responses = await asyncio.gather(*(ledger.hold(wallet, merchant, 10) for _ in range(50)))

    assert Counter(r.status_code for r in responses) == {201: 10, 422: 40}
    w = await ledger.get_account(wallet)
    assert (w["balance"], w["available"], w["debits_pending"]) == (100, 0, 100)


async def test_holds_and_transfers_compete_for_one_available_balance(ledger):
    wallet = await ledger.wallet(funded=100)
    merchant = await ledger.wallet()

    responses = await asyncio.gather(
        *(
            ledger.hold(wallet, merchant, 10) if i % 2 else ledger.transfer(wallet, merchant, 10)
            for i in range(30)
        )
    )

    held = sum(1 for i, r in enumerate(responses) if i % 2 and r.status_code == 201)
    moved = sum(1 for i, r in enumerate(responses) if not i % 2 and r.status_code == 201)
    assert held + moved == 10
    w = await ledger.get_account(wallet)
    assert w["available"] == 0
    assert w["balance"] == 100 - 10 * moved
    assert w["debits_pending"] == 10 * held


async def test_concurrent_posts_capture_a_hold_exactly_once(ledger):
    """Twenty retries of a capture, each with its own key (a buggy client)."""
    wallet = await ledger.wallet(funded=1_000)
    merchant = await ledger.wallet()
    hold = await _created(await ledger.hold(wallet, merchant, 300))

    responses = await asyncio.gather(*(ledger.post_hold(hold["id"]) for _ in range(20)))

    assert Counter(r.status_code for r in responses) == {200: 1, 409: 19}
    assert await ledger.balance(merchant) == 300
    assert await ledger.balance(wallet) == 700


async def test_post_and_void_races_always_have_exactly_one_winner(ledger):
    wallet = await ledger.wallet(funded=10_000)
    merchant = await ledger.wallet()
    held = [await _created(await ledger.hold(wallet, merchant, 100)) for _ in range(10)]

    results = await asyncio.gather(
        *(asyncio.gather(ledger.post_hold(h["id"]), ledger.void_hold(h["id"])) for h in held)
    )

    posted = 0
    for post, void in results:
        assert sorted((post.status_code, void.status_code)) == [200, 409]
        posted += post.status_code == 200
    assert await ledger.balance(merchant) == 100 * posted
    w = await ledger.get_account(wallet)
    assert (w["balance"], w["debits_pending"]) == (10_000 - 100 * posted, 0)
    assert (await ledger.reconcile())["ok"]


# --- isolation -----------------------------------------------------------------------------
async def test_other_tenants_cannot_see_or_resolve_holds(app, ledger, http):
    wallet = await ledger.wallet(funded=1_000)
    hold = await _created(await ledger.hold(wallet, await ledger.wallet(), 300))

    other = await create_tenant(http, "mallory")
    async with authed_client(app, other["api_key"]["key"]) as mallory:
        assert (await mallory.get(f"/holds/{hold['id']}")).status_code == 404
        assert (await mallory.post(f"/holds/{hold['id']}/void")).status_code == 404
        r = await mallory.post(
            f"/holds/{hold['id']}/post", headers={"Idempotency-Key": str(uuid.uuid4())}
        )
        assert r.status_code == 404

    assert (await ledger.get_account(wallet))["debits_pending"] == 300


# --- the schema defends holds too ----------------------------------------------------------
@pytest.mark.parametrize(
    ("statement", "message"),
    [
        # Sneaking a change of terms in alongside a legitimate resolution:
        (
            "UPDATE holds SET status = 'voided', resolved_at = now(), amount = 1 WHERE id = %s",
            "only status",
        ),
        (
            "UPDATE holds SET status = 'voided', resolved_at = now(),"
            " expires_at = now() + interval '1 year' WHERE id = %s",
            "only status",
        ),
        # Any update that leaves the hold pending is refused outright:
        ("UPDATE holds SET description = 'x' WHERE id = %s", "must resolve"),
        ("DELETE FROM holds WHERE id = %s", "never deleted"),
    ],
)
async def test_hold_terms_are_immutable(ledger, owner_conn, statement, message):
    """As the schema owner: the API's role isn't even granted UPDATE on these columns."""
    wallet = await ledger.wallet(funded=1_000)
    hold = await _created(await ledger.hold(wallet, await ledger.wallet(), 100))
    with pytest.raises(psycopg.errors.RaiseException, match=message):
        await owner_conn.execute(statement, (hold["id"],))


async def test_a_resolved_hold_can_never_change_again(ledger, pool):
    wallet = await ledger.wallet(funded=1_000)
    hold = await _created(await ledger.hold(wallet, await ledger.wallet(), 100))
    await ledger.void_hold(hold["id"])
    async with pool.connection() as conn:
        with pytest.raises(psycopg.errors.RaiseException, match="already voided"):
            await conn.execute("UPDATE holds SET status = 'expired' WHERE id = %s", (hold["id"],))


async def test_pending_totals_cannot_go_negative(ledger, pool):
    wallet = await ledger.wallet(funded=1_000)
    async with pool.connection() as conn:
        with pytest.raises(psycopg.errors.CheckViolation, match="pending_non_negative"):
            await conn.execute(
                "UPDATE accounts SET credits_pending = credits_pending - 1 WHERE id = %s",
                (wallet,),
            )


async def test_reconciliation_detects_pending_drift(make_database):
    """Own database, since it deliberately corrupts state."""
    app = create_app(make_settings(make_database(), pool_min_size=1, pool_max_size=2))
    async with app.router.lifespan_context(app), app.state.pool.connection() as conn:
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
            "UPDATE accounts SET credits_pending = credits_pending + 50 WHERE id = %s",
            (account["id"],),
        )
        report = await service.reconcile(conn)

    assert not report["ok"]
    assert [m["account_id"] for m in report["pending_mismatches"]] == [account["id"]]
    assert report["pending_mismatches"][0]["credits_pending"] == 50
    assert report["pending_mismatches"][0]["hold_credits"] == 0
