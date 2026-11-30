"""Webhooks: transactional outbox, signed at-least-once delivery, retries, SSRF guard."""

import asyncio
import json
import time
import uuid

import httpx
import psycopg
import pytest
from conftest import Ledger, authed_client, create_tenant, make_settings

from zerosum import holds, webhooks
from zerosum.api import create_app

HOOK_URL = "https://hooks.example.test/zerosum"


class Receiver:
    """A fake webhook receiver. `script` holds the next responses: status codes, or
    exceptions to raise as transport errors. After that it answers 200."""

    def __init__(self) -> None:
        self.requests: list[httpx.Request] = []
        self.script: list[int | Exception] = []

    def handle(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        if self.script:
            outcome = self.script.pop(0)
            if isinstance(outcome, Exception):
                raise outcome
            return httpx.Response(outcome)
        return httpx.Response(200)

    def bodies(self) -> list[dict]:
        return [json.loads(r.content) for r in self.requests]


@pytest.fixture
async def receiver():
    r = Receiver()
    async with httpx.AsyncClient(transport=httpx.MockTransport(r.handle)) as client:
        r.client = client
        yield r


@pytest.fixture(autouse=True)
async def _no_leftover_deliveries(owner_conn):
    """Tests share a database, and the dispatcher serves every tenant. Retire whatever
    earlier tests left pending so each test's receiver sees only its own deliveries."""
    await owner_conn.execute(
        "UPDATE webhook_deliveries SET status = 'failed', last_error = 'test cleanup'"
        " WHERE status = 'pending'"
    )


async def dispatch(pool, receiver, **kwargs) -> int:
    """Drain everything currently due."""
    total = 0
    while n := await webhooks.dispatch_once(
        pool,
        receiver.client,
        allow_private=kwargs.pop("allow_private", True),
        timeout_s=1,
        **kwargs,
    ):
        total += n
    return total


async def make_due(owner_conn) -> None:
    """Skip the backoff wait."""
    await owner_conn.execute(
        "UPDATE webhook_deliveries SET next_attempt_at = now() WHERE status = 'pending'"
    )


async def subscribe(client, url=HOOK_URL, **body) -> dict:
    r = await client.post("/webhook-endpoints", json={"url": url, **body})
    assert r.status_code == 201, r.text
    return r.json()


async def deliveries(client, **params) -> list[dict]:
    r = await client.get("/webhook-deliveries", params=params)
    assert r.status_code == 200, r.text
    return r.json()["data"]


async def events(client) -> list[dict]:
    r = await client.get("/events", params={"limit": 200})
    assert r.status_code == 200, r.text
    return r.json()["data"]


# --- the outbox --------------------------------------------------------------------------
async def test_a_transfer_is_delivered_once_signed_and_complete(ledger, pool, receiver):
    alice, bob = await ledger.wallet(funded=1_000), await ledger.wallet()
    endpoint = await subscribe(ledger.client)
    assert endpoint["secret"].startswith("whsec_")

    txn = (await ledger.transfer(alice, bob, 250)).json()
    assert await dispatch(pool, receiver) == 1

    [request] = receiver.requests
    body = request.content.decode()
    assert webhooks.verify_signature(endpoint["secret"], request.headers["Zerosum-Signature"], body)
    event = json.loads(body)
    assert event["type"] == "transaction.posted"
    assert request.headers["Zerosum-Event-Id"] == event["id"]
    assert request.headers["Zerosum-Delivery-Attempt"] == "1"
    assert event["data"]["transaction"]["id"] == txn["id"]
    assert sorted(e["amount"] for e in event["data"]["transaction"]["entries"]) == [250, 250]

    [delivery] = await deliveries(ledger.client)
    assert delivery["status"] == "delivered"
    assert delivery["attempts"] == 1 and delivery["last_status_code"] == 200
    assert event["id"] in [e["id"] for e in await events(ledger.client)]
    # The secret is only ever shown at creation.
    listed = (await ledger.client.get("/webhook-endpoints")).json()
    assert "secret" not in listed[0]


async def test_no_event_for_rejected_or_replayed_requests(ledger):
    wallet, other = await ledger.wallet(funded=100), await ledger.wallet()
    before = len(await events(ledger.client))

    assert (await ledger.transfer(wallet, other, 1_000)).status_code == 422  # rolled back
    assert len(await events(ledger.client)) == before

    assert (await ledger.transfer(wallet, other, 10, key="k1")).status_code == 201
    r = await ledger.transfer(wallet, other, 10, key="k1")  # replay
    assert r.headers.get("Idempotent-Replayed") == "true"
    assert len(await events(ledger.client)) == before + 1


async def test_if_the_event_cannot_be_written_the_money_does_not_move(ledger, monkeypatch):
    """The point of the outbox: the event is part of the money transaction. If writing it
    fails, the transfer rolls back with it, rather than committing silently."""
    wallet, other = await ledger.wallet(funded=100), await ledger.wallet()

    async def outbox_down(conn, events):
        raise RuntimeError("outbox unavailable")

    monkeypatch.setattr(webhooks, "emit", outbox_down)
    with pytest.raises(RuntimeError, match="outbox unavailable"):
        await ledger.transfer(wallet, other, 40, key="atomic-1")
    monkeypatch.undo()

    assert await ledger.balance(wallet) == 100
    assert await ledger.balance(other) == 0
    # Nothing was committed under that key, so a retry does the work for real.
    r = await ledger.transfer(wallet, other, 40, key="atomic-1")
    assert r.status_code == 201 and "Idempotent-Replayed" not in r.headers


async def test_events_match_transactions_exactly_under_concurrency(ledger):
    """The outbox can't drift from the ledger: one transaction.posted per committed
    transaction, none for the attempts that failed, however they interleave."""
    wallet, merchant = await ledger.wallet(funded=100), await ledger.wallet()
    await subscribe(ledger.client)
    results = await asyncio.gather(*(ledger.transfer(wallet, merchant, 10) for _ in range(30)))
    posted = {r.json()["id"] for r in results if r.status_code == 201}
    assert len(posted) == 10

    posted_events = [e for e in await events(ledger.client) if e["type"] == "transaction.posted"]
    event_txns = {e["data"]["transaction"]["id"] for e in posted_events}
    assert posted <= event_txns
    assert len(event_txns) == len(posted_events)  # no duplicates
    # Every committed transaction for this tenant has exactly one event.
    funding = len(posted_events) - len(posted)
    assert funding == 1


async def test_hold_lifecycle_events(ledger, pool):
    wallet, shop = await ledger.wallet(funded=1_000), await ledger.wallet()
    start = len(await events(ledger.client))

    captured = (await ledger.hold(wallet, shop, 300)).json()
    await ledger.post_hold(captured["id"], amount=200)
    voided = (await ledger.hold(wallet, shop, 50)).json()
    await ledger.void_hold(voided["id"])
    await ledger.void_hold(voided["id"])  # idempotent no-op: no second event
    lapsed = (await ledger.hold(wallet, shop, 25, expires_in_seconds=1)).json()
    await asyncio.sleep(1.1)
    async with pool.connection() as conn:
        assert await holds.expire_due(conn) >= 1

    new = (await events(ledger.client))[start:]
    assert [e["type"] for e in new] == [
        "hold.created",
        "transaction.posted",
        "hold.posted",
        "hold.created",
        "hold.voided",
        "hold.created",
        "hold.expired",
    ]
    assert new[2]["data"]["hold"]["posted_amount"] == 200
    assert new[2]["data"]["hold"]["posted_transaction_id"] == new[1]["data"]["transaction"]["id"]
    assert new[6]["data"]["hold"]["id"] == lapsed["id"]


async def test_event_type_filter(ledger, pool, receiver):
    wallet, shop = await ledger.wallet(funded=1_000), await ledger.wallet()
    await subscribe(ledger.client, event_types=["hold.created"])
    await ledger.transfer(wallet, shop, 10)
    await ledger.hold(wallet, shop, 10)
    await dispatch(pool, receiver)
    assert [b["type"] for b in receiver.bodies()] == ["hold.created"]


async def test_events_are_immutable(ledger, owner_conn):
    await ledger.wallet(funded=100)
    with pytest.raises(psycopg.errors.RaiseException, match="immutable"):
        await owner_conn.execute("UPDATE events SET data = '{}'")
    with pytest.raises(psycopg.errors.RaiseException, match="immutable"):
        await owner_conn.execute("DELETE FROM events")


# --- retries -----------------------------------------------------------------------------
async def test_failures_are_retried_with_backoff_until_delivered(
    ledger, pool, receiver, owner_conn
):
    alice, bob = await ledger.wallet(funded=1_000), await ledger.wallet()
    await subscribe(ledger.client)
    await ledger.transfer(alice, bob, 1)
    receiver.script = [500, httpx.ConnectError("connection refused")]

    started = time.time()
    await dispatch(pool, receiver)
    [d] = await deliveries(ledger.client)
    assert (d["status"], d["attempts"], d["last_status_code"]) == ("pending", 1, 500)
    wait = time.mktime(time.strptime(d["next_attempt_at"][:19], "%Y-%m-%dT%H:%M:%S")) - time.mktime(
        time.gmtime(started)
    )
    assert 3 <= wait <= 8  # ~5 s, with jitter

    assert await dispatch(pool, receiver) == 0  # not due yet
    await make_due(owner_conn)
    await dispatch(pool, receiver)
    [d] = await deliveries(ledger.client)
    assert (d["status"], d["attempts"]) == ("pending", 2)
    assert "ConnectError" in d["last_error"]

    await make_due(owner_conn)
    await dispatch(pool, receiver)
    [d] = await deliveries(ledger.client)
    assert (d["status"], d["attempts"], d["last_error"]) == ("delivered", 3, None)
    assert [r.headers["Zerosum-Delivery-Attempt"] for r in receiver.requests] == ["1", "2", "3"]
    assert len({r.headers["Zerosum-Event-Id"] for r in receiver.requests}) == 1


async def test_gives_up_after_max_attempts_and_can_be_retried(ledger, pool, receiver, owner_conn):
    alice, bob = await ledger.wallet(funded=1_000), await ledger.wallet()
    await subscribe(ledger.client)
    await ledger.transfer(alice, bob, 1)
    receiver.script = [503] * webhooks.MAX_ATTEMPTS

    for _ in range(webhooks.MAX_ATTEMPTS):
        await make_due(owner_conn)
        await dispatch(pool, receiver)
    [d] = await deliveries(ledger.client)
    assert (d["status"], d["attempts"]) == ("failed", webhooks.MAX_ATTEMPTS)
    await make_due(owner_conn)
    assert await dispatch(pool, receiver) == 0  # given up: nothing more is sent

    r = await ledger.client.post(f"/webhook-deliveries/{d['id']}/retry")
    assert r.status_code == 200, r.text
    assert (r.json()["status"], r.json()["attempts"]) == ("pending", 0)
    await dispatch(pool, receiver)
    [d] = await deliveries(ledger.client)
    assert d["status"] == "delivered"

    r = await ledger.client.post(f"/webhook-deliveries/{d['id']}/retry")
    assert r.status_code == 409
    assert r.json()["code"] == "delivery_not_retryable"


async def test_a_stale_claim_cannot_overwrite_a_newer_attempt(ledger, pool, owner_conn):
    """If a dispatcher's lease runs out mid-send, another one re-claims the delivery. The
    first one's late result must not clobber the second's."""
    alice, bob = await ledger.wallet(funded=1_000), await ledger.wallet()
    await subscribe(ledger.client)
    await ledger.transfer(alice, bob, 1)
    async with pool.connection() as conn:
        [first] = await webhooks.claim_due(conn, limit=10)
        await make_due(owner_conn)  # the lease "expires"
        [second] = await webhooks.claim_due(conn, limit=10)
        assert (first["attempts"], second["attempts"]) == (1, 2)
        # The first attempt's late failure arrives while the second is still in flight.
        await webhooks.record_result(conn, first, ok=False, status_code=500, error="HTTP 500")
        [d] = await deliveries(ledger.client)
        assert (d["status"], d["attempts"], d["last_status_code"]) == ("pending", 2, None)
        await webhooks.record_result(conn, second, ok=True, status_code=200, error=None)
    [d] = await deliveries(ledger.client)
    assert (d["status"], d["attempts"], d["last_status_code"]) == ("delivered", 2, 200)


async def test_concurrent_dispatchers_deliver_each_event_once(ledger, pool, receiver):
    alice, bob = await ledger.wallet(funded=10_000), await ledger.wallet()
    await subscribe(ledger.client)
    for _ in range(40):
        await ledger.transfer(alice, bob, 1)

    await asyncio.gather(*(dispatch(pool, receiver, batch_size=3) for _ in range(6)))
    ids = [r.headers["Zerosum-Event-Id"] for r in receiver.requests]
    assert len(ids) == 40
    assert len(set(ids)) == 40


async def test_disabling_an_endpoint_stops_its_deliveries(ledger, pool, receiver):
    alice, bob = await ledger.wallet(funded=1_000), await ledger.wallet()
    endpoint = await subscribe(ledger.client)
    await ledger.transfer(alice, bob, 1)
    assert (await ledger.client.delete(f"/webhook-endpoints/{endpoint['id']}")).status_code == 204

    assert await dispatch(pool, receiver) == 0
    [d] = await deliveries(ledger.client)
    assert (d["status"], d["last_error"]) == ("failed", "endpoint disabled")
    await ledger.transfer(alice, bob, 1)  # new events don't create deliveries for it
    assert len(await deliveries(ledger.client)) == 1


async def test_tenants_only_see_their_own_webhooks(app, ledger, http, pool, receiver):
    mine = await subscribe(ledger.client)
    other = await create_tenant(http, "other")
    async with authed_client(app, other["api_key"]["key"]) as theirs:
        their_ledger = Ledger(theirs, other["tenant"]["id"])
        await subscribe(theirs, url="https://other.example.test/hook")
        await their_ledger.wallet(funded=100)
        their_events = await events(theirs)
        assert (await theirs.get(f"/webhook-endpoints/{mine['id']}")).status_code == 404
        assert (await theirs.delete(f"/webhook-endpoints/{mine['id']}")).status_code == 404

    my_event_ids = {e["id"] for e in await events(ledger.client)}
    assert not my_event_ids & {e["id"] for e in their_events}
    assert (await ledger.client.get(f"/events/{their_events[0]['id']}")).status_code == 404
    await dispatch(pool, receiver)
    assert {str(r.url.host) for r in receiver.requests} == {"other.example.test"}


# --- SSRF and signatures -----------------------------------------------------------------
@pytest.mark.parametrize(
    "url",
    [
        "http://hooks.example.com/x",  # https only
        "https://user:pw@hooks.example.com/x",
        "https://127.0.0.1/x",
        "https://10.0.0.8/x",
        "https://169.254.169.254/latest/meta-data/",  # cloud metadata
        "https://[::1]/x",
        "https://[::ffff:127.0.0.1]/x",
        "ftp://hooks.example.com/x",
        "/relative",
    ],
)
async def test_unsafe_urls_are_rejected_at_registration(database_url, url):
    app = create_app(make_settings(database_url, webhook_allow_private_urls=False))
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://t") as http:
            r = await http.post(
                "/admin/tenants",
                json={"name": "t"},
                headers={"Authorization": "Bearer test-admin-token"},
            )
            key = r.json()["api_key"]["key"]
            r = await http.post(
                "/webhook-endpoints",
                json={"url": url},
                headers={"Authorization": f"Bearer {key}"},
            )
    assert r.status_code == 422
    assert r.json()["code"] == "invalid_webhook_url"


async def test_hostnames_resolving_to_private_addresses_are_blocked_at_send_time(
    ledger, pool, receiver
):
    """Registration can't know what a name will resolve to, so every send checks."""
    alice, bob = await ledger.wallet(funded=1_000), await ledger.wallet()
    await subscribe(ledger.client, url="https://localhost/hook")
    await ledger.transfer(alice, bob, 1)
    await dispatch(pool, receiver, allow_private=False)
    assert receiver.requests == []
    [d] = await deliveries(ledger.client)
    assert d["status"] == "pending"
    assert d["last_error"].startswith("blocked: localhost resolves to non-public")


def test_signature_verification():
    secret, body, now = "whsec_test", '{"id":"evt"}', 1_800_000_000
    header = webhooks.sign(secret, body, now)
    assert webhooks.verify_signature(secret, header, body, now=now)
    assert webhooks.verify_signature(secret, header, body.encode(), now=now + 299)
    assert not webhooks.verify_signature(secret, header, body, now=now + 301)  # too old
    assert not webhooks.verify_signature("whsec_other", header, body, now=now)
    assert not webhooks.verify_signature(secret, header, body + " ", now=now)  # tampered
    assert not webhooks.verify_signature(secret, "garbage", body, now=now)
    rotated = f"{header},v1={'0' * 64}"  # several signatures, e.g. during secret rotation
    assert webhooks.verify_signature(secret, rotated, body, now=now)


# --- the demo console's built-in receiver ------------------------------------------------
async def test_demo_sink_end_to_end(make_database):
    app = create_app(
        make_settings(make_database(), demo_enabled=True, webhook_allow_private_urls=True)
    )
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with (
            httpx.AsyncClient(transport=transport, base_url="http://zerosum.test") as http,
            httpx.AsyncClient(transport=transport) as dispatcher_client,
        ):
            key = (await http.post("/sandbox")).json()["api_key"]["key"]
            http.headers["Authorization"] = f"Bearer {key}"
            sink = (await http.post("/demo/sinks")).json()
            assert sink["url"].startswith("http://zerosum.test/demo/sinks/")
            endpoint = await subscribe(http, url=sink["url"])
            r = await http.post(f"/demo/sinks/{sink['token']}/fail", json={"count": 1})
            assert r.json()["fail_next"] == 1

            ledger = Ledger(http, "")
            await ledger.wallet(funded=500)
            pool = app.state.pool
            for _ in range(2):
                async with pool.connection() as conn:
                    await conn.execute(
                        "UPDATE webhook_deliveries SET next_attempt_at = now()"
                        " WHERE status = 'pending'"
                    )
                await webhooks.dispatch_once(
                    pool, dispatcher_client, allow_private=True, timeout_s=2
                )

            received = (await http.get(f"/demo/sinks/{sink['token']}/requests")).json()
            assert [r["responded_with"] for r in received] == [200, 500]  # newest first
            latest = received[0]
            assert webhooks.verify_signature(
                endpoint["secret"], latest["headers"]["zerosum-signature"], latest["body"]
            )
            assert (await deliveries(http))[0]["status"] == "delivered"

            # Someone else's sink token is useless to another tenant.
            other = (await http.post("/sandbox")).json()["api_key"]["key"]
            r = await http.get(
                f"/demo/sinks/{sink['token']}/requests",
                headers={"Authorization": f"Bearer {other}"},
            )
            assert r.json() == []
            assert (await http.post(f"/demo/sinks/{uuid.uuid4()}/receive")).status_code == 404
