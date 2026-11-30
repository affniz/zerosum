"""The demo console's backend: sandbox signup, account listing and the race endpoint."""

import asyncio
import uuid

import httpx
import pytest
from conftest import Ledger, authed_client, create_tenant, make_settings

from zerosum.api import create_app


@pytest.fixture
async def demo_app(make_database):
    # Its own database, so signup rate limits don't leak between tests.
    app = create_app(make_settings(make_database(), demo_enabled=True))
    async with app.router.lifespan_context(app):
        yield app


@pytest.fixture
async def demo_http(demo_app):
    transport = httpx.ASGITransport(app=demo_app)
    async with httpx.AsyncClient(transport=transport, base_url="http://zerosum.test") as c:
        yield c


async def sandbox(http: httpx.AsyncClient) -> str:
    r = await http.post("/sandbox")
    assert r.status_code == 201, r.text
    return r.json()["api_key"]["key"]


# --- the demo is opt-in ------------------------------------------------------------------
async def test_demo_routes_do_not_exist_unless_enabled(http, client):
    assert (await http.get("/")).status_code == 404
    assert (await http.post("/sandbox")).status_code == 404
    assert (await http.get("/console/console.js")).status_code == 404
    r = await client.post(
        "/demo/race",
        json={
            "debit_account_id": str(uuid.uuid4()),
            "credit_account_id": str(uuid.uuid4()),
            "amount": 1,
        },
    )
    assert r.status_code == 404


async def test_console_is_served(demo_http):
    page = await demo_http.get("/")
    assert page.status_code == 200
    assert "text/html" in page.headers["content-type"]
    assert "/console/console.js" in page.text
    for asset in ("/console/console.js", "/console/console.css"):
        assert (await demo_http.get(asset)).status_code == 200


# --- sandbox signup ----------------------------------------------------------------------
async def test_sandbox_key_works_and_is_isolated(demo_app, demo_http):
    first, second = await sandbox(demo_http), await sandbox(demo_http)
    async with authed_client(demo_app, first) as a, authed_client(demo_app, second) as b:
        ledger_a = Ledger(a, "")
        account = await ledger_a.account(name="mine")
        assert [x["id"] for x in (await a.get("/accounts")).json()["data"]] == [account]
        assert (await b.get("/accounts")).json()["data"] == []
        assert (await b.get(f"/accounts/{account}")).status_code == 404


async def test_sandbox_signups_are_rate_limited_per_client(make_database):
    app = create_app(
        make_settings(make_database(), demo_enabled=True, sandbox_signups_per_client_per_hour=2)
    )
    async with app.router.lifespan_context(app):
        home = httpx.ASGITransport(app=app, client=("203.0.113.7", 5000))
        away = httpx.ASGITransport(app=app, client=("198.51.100.9", 5000))
        async with (
            httpx.AsyncClient(transport=home, base_url="http://zerosum.test") as c1,
            httpx.AsyncClient(transport=away, base_url="http://zerosum.test") as c2,
        ):
            await sandbox(c1)
            await sandbox(c1)
            r = await c1.post("/sandbox")
            assert r.status_code == 429
            assert r.json()["code"] == "rate_limited"
            assert 3500 <= int(r.headers["Retry-After"]) <= 3600
            await sandbox(c2)  # a different address has its own allowance


async def test_concurrent_signups_cannot_exceed_the_limit(make_database):
    app = create_app(
        make_settings(make_database(), demo_enabled=True, sandbox_signups_per_client_per_hour=3)
    )
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://zerosum.test") as c:
            responses = await asyncio.gather(*(c.post("/sandbox") for _ in range(10)))
    statuses = sorted(r.status_code for r in responses)
    assert statuses == [201] * 3 + [429] * 7


async def test_global_signup_limit(make_database):
    app = create_app(make_settings(make_database(), demo_enabled=True, sandbox_signups_per_hour=1))
    async with app.router.lifespan_context(app):
        a = httpx.ASGITransport(app=app, client=("203.0.113.1", 1))
        b = httpx.ASGITransport(app=app, client=("203.0.113.2", 1))
        async with (
            httpx.AsyncClient(transport=a, base_url="http://zerosum.test") as c1,
            httpx.AsyncClient(transport=b, base_url="http://zerosum.test") as c2,
        ):
            await sandbox(c1)
            r = await c2.post("/sandbox")
            assert r.status_code == 429
            assert "busy" in r.json()["detail"]


# --- account listing (always on, not demo-only) -----------------------------------------
async def test_list_accounts_pages_in_creation_order(app, http, ledger):
    ids = [await ledger.account(name=f"a{i}") for i in range(5)]
    other = await create_tenant(http, "other")
    async with authed_client(app, other["api_key"]["key"]) as c:
        await Ledger(c, "").account(name="not yours")

    seen, cursor = [], None
    while True:
        params = {"limit": 2} | ({"cursor": cursor} if cursor else {})
        page = (await ledger.client.get("/accounts", params=params)).json()
        seen += [a["id"] for a in page["data"]]
        cursor = page["next_cursor"]
        if cursor is None:
            break
    assert seen == ids
    assert {"balance", "available", "debits_pending"} <= page["data"][0].keys()


# --- the race ----------------------------------------------------------------------------
async def race(client, debit, credit, amount, attempts=50) -> httpx.Response:
    return await client.post(
        "/demo/race",
        json={
            "debit_account_id": debit,
            "credit_account_id": credit,
            "amount": amount,
            "attempts": attempts,
        },
    )


async def test_race_lets_exactly_the_affordable_withdrawals_through(demo_app, demo_http):
    async with authed_client(demo_app, await sandbox(demo_http)) as c:
        ledger = Ledger(c, "")
        wallet = await ledger.wallet(funded=100_00)
        merchant = await ledger.wallet()

        r = await race(c, wallet, merchant, 10_00, attempts=50)
        assert r.status_code == 200, r.text
        result = r.json()

        assert result["posted"] == 10
        assert result["rejected"] == {"insufficient_funds": 40}
        assert len(result["results"]) == 50
        assert result["peak_in_flight"] >= 2  # they really did overlap
        assert result["peak_in_flight"] <= result["concurrency"]
        assert result["before"][0]["balance"] == 100_00
        assert result["after"][0]["balance"] == 0
        assert result["after"][1]["balance"] == 100_00
        assert result["audit"] == {"ok": True, "accounts_checked": 2, "mismatches": []}
        assert await ledger.balance(wallet) == 0
        posted = [a for a in result["results"] if a["outcome"] == "posted"]
        assert all(a["transaction_id"] and a["code"] is None for a in posted)
        assert all(0 <= a["started_ms"] <= a["finished_ms"] for a in result["results"])


async def test_race_respects_holds(demo_app, demo_http):
    async with authed_client(demo_app, await sandbox(demo_http)) as c:
        ledger = Ledger(c, "")
        wallet = await ledger.wallet(funded=100_00)
        merchant = await ledger.wallet()
        assert (await ledger.hold(wallet, merchant, 35_00)).status_code == 201

        result = (await race(c, wallet, merchant, 10_00, attempts=20)).json()
        assert result["posted"] == 6  # only the $65 that isn't held is available
        assert result["after"][0]["available"] == 5_00


async def test_race_validates_accounts(demo_app, demo_http):
    async with (
        authed_client(demo_app, await sandbox(demo_http)) as mine,
        authed_client(demo_app, await sandbox(demo_http)) as theirs,
    ):
        wallet = await Ledger(mine, "").wallet(funded=100)
        stranger = await Ledger(theirs, "").wallet()
        assert (await race(mine, wallet, stranger, 1)).status_code == 404

        euro = await Ledger(mine, "").account(currency="EUR")
        r = await race(mine, wallet, euro, 1)
        assert r.status_code == 422
        assert r.json()["code"] == "currency_mismatch"

        assert (await race(mine, wallet, wallet, 1)).status_code == 422
        assert (await race(mine, wallet, euro, 1, attempts=101)).status_code == 422
