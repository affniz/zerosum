"""Authentication and tenant isolation.

Isolation is checked from the outside: one tenant probing another's resources must get
exactly what it would get for resources that don't exist (404), never a 403 that would
confirm they're there.
"""

import uuid

import pytest
from conftest import ADMIN_HEADERS, Ledger, authed_client, create_tenant, make_settings

from zerosum.api import create_app

ACCOUNT = {"name": "x", "currency": "USD", "normal_balance": "credit"}


def _key(created: dict) -> str:
    return created["api_key"]["key"]


async def test_requests_without_a_key_are_rejected(http):
    r = await http.post("/accounts", json=ACCOUNT)
    assert r.status_code == 401
    assert r.headers["content-type"] == "application/problem+json"
    assert r.headers["www-authenticate"].startswith("Bearer")
    assert r.json()["code"] == "unauthorized"


@pytest.mark.parametrize(
    "authorization",
    [
        "Bearer zs_this-key-was-never-issued",
        "Bearer sk_wrong_prefix_entirely",
        "Basic dXNlcjpwYXNzd29yZA==",
        "zs_no_scheme_at_all",
    ],
)
async def test_invalid_credentials_are_rejected(http, authorization):
    r = await http.post("/accounts", json=ACCOUNT, headers={"Authorization": authorization})
    assert r.status_code == 401


async def test_health_check_needs_no_key(http):
    assert (await http.get("/healthz")).status_code == 200


async def test_tenants_cannot_see_or_spend_each_others_money(app, ledger, http):
    alice = await ledger.wallet(funded=1_000)

    mallory_tenant = await create_tenant(http, "mallory")
    async with authed_client(app, _key(mallory_tenant)) as mallory:
        for path in (
            f"/accounts/{alice}",
            f"/accounts/{alice}/balance",
            f"/accounts/{alice}/entries",
        ):
            r = await mallory.get(path)
            assert r.status_code == 404, path
            assert r.json()["code"] == "not_found"

        sink = (await mallory.post("/accounts", json=ACCOUNT)).json()["id"]
        r = await mallory.post(
            "/transfers",
            json={
                "debit_account_id": alice,
                "credit_account_id": sink,
                "amount": 500,
                "currency": "USD",
            },
            headers={"Idempotency-Key": str(uuid.uuid4())},
        )
        assert r.status_code == 404

    assert await ledger.balance(alice) == 1_000


async def test_tenants_cannot_read_or_reverse_each_others_transactions(app, ledger, http):
    alice = await ledger.wallet(funded=1_000)
    bob = await ledger.wallet()
    txn = (await ledger.transfer(alice, bob, 300)).json()

    mallory_tenant = await create_tenant(http, "mallory")
    async with authed_client(app, _key(mallory_tenant)) as mallory:
        assert (await mallory.get(f"/transactions/{txn['id']}")).status_code == 404
        r = await mallory.post(
            f"/transactions/{txn['id']}/reversal",
            headers={"Idempotency-Key": str(uuid.uuid4())},
        )
        assert r.status_code == 404

    assert await ledger.balance(alice) == 700
    assert await ledger.balance(bob) == 300


async def test_idempotency_keys_are_scoped_per_tenant(app, ledger, http):
    """Two customers can both send 'order-1001'; neither gets the other's transaction."""
    other = await create_tenant(http, "other")
    async with authed_client(app, _key(other)) as other_client:
        other_ledger = Ledger(other_client, other["tenant"]["id"])
        mine = await ledger.transfer(
            await ledger.cash(), await ledger.wallet(), 100, key="order-1001"
        )
        theirs = await other_ledger.transfer(
            await other_ledger.cash(), await other_ledger.wallet(), 999, key="order-1001"
        )

    assert mine.status_code == theirs.status_code == 201
    assert "Idempotent-Replayed" not in theirs.headers
    assert mine.json()["id"] != theirs.json()["id"]


async def test_revoked_keys_stop_working_and_other_keys_keep_working(app, http):
    created = await create_tenant(http, "rotating")
    second = await http.post(
        f"/admin/tenants/{created['tenant']['id']}/api-keys",
        json={"name": "rotation"},
        headers=ADMIN_HEADERS,
    )
    assert second.status_code == 201

    async with (
        authed_client(app, _key(created)) as old,
        authed_client(app, second.json()["key"]) as new,
    ):
        assert (await old.post("/accounts", json=ACCOUNT)).status_code == 201
        revoke = await http.delete(
            f"/admin/api-keys/{created['api_key']['id']}", headers=ADMIN_HEADERS
        )
        assert revoke.status_code == 204
        assert (await old.post("/accounts", json=ACCOUNT)).status_code == 401
        assert (await new.post("/accounts", json=ACCOUNT)).status_code == 201


async def test_admin_api_requires_the_admin_token(http, tenant):
    body = {"name": "sneaky"}
    assert (await http.post("/admin/tenants", json=body)).status_code == 401
    as_tenant = {"Authorization": f"Bearer {_key(tenant)}"}
    assert (await http.post("/admin/tenants", json=body, headers=as_tenant)).status_code == 401
    assert (await http.get("/admin/reconciliation", headers=as_tenant)).status_code == 401
    assert (await http.get("/admin/reconciliation", headers=ADMIN_HEADERS)).status_code == 200


async def test_admin_api_is_disabled_when_no_token_is_configured(database_url):
    app = create_app(make_settings(database_url, admin_token=None, pool_min_size=1))
    async with app.router.lifespan_context(app), authed_client(app, "anything") as c:
        r = await c.post("/admin/tenants", json={"name": "x"})
    assert r.status_code == 403
    assert r.json()["code"] == "forbidden"


async def test_key_cache_trades_revocation_delay_for_fewer_queries(database_url):
    """Documents the trade-off: with a TTL, a revoked key keeps working until its cache
    entry expires (per API worker). Production default is 30 s."""
    app = create_app(make_settings(database_url, api_key_cache_ttl_s=60, pool_min_size=1))
    async with app.router.lifespan_context(app), authed_client(app, "unused") as http:
        created = await create_tenant(http, "cached")
        async with authed_client(app, _key(created)) as c:
            assert (await c.post("/accounts", json=ACCOUNT)).status_code == 201
            await http.delete(f"/admin/api-keys/{created['api_key']['id']}", headers=ADMIN_HEADERS)
            still_cached = await c.post("/accounts", json=ACCOUNT)
    assert still_cached.status_code == 201
