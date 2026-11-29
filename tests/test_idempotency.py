import asyncio
import uuid


async def test_retry_with_same_key_replays_instead_of_moving_money_twice(ledger):
    alice = await ledger.wallet(funded=1_000)
    bob = await ledger.wallet()

    first = await ledger.transfer(alice, bob, 100, key="pay-bob-1")
    retry = await ledger.transfer(alice, bob, 100, key="pay-bob-1")

    assert first.status_code == retry.status_code == 201
    assert first.json() == retry.json()
    assert "Idempotent-Replayed" not in first.headers
    assert retry.headers["Idempotent-Replayed"] == "true"
    assert await ledger.balance(alice) == 900
    assert await ledger.balance(bob) == 100


async def test_same_key_with_a_different_body_is_rejected(ledger):
    alice = await ledger.wallet(funded=1_000)
    bob = await ledger.wallet()
    key = str(uuid.uuid4())

    assert (await ledger.transfer(alice, bob, 100, key=key)).status_code == 201
    r = await ledger.transfer(alice, bob, 999, key=key)
    assert r.status_code == 422
    assert r.json()["code"] == "idempotency_key_reused"
    assert await ledger.balance(bob) == 100


async def test_same_key_on_a_different_endpoint_is_rejected(ledger, client):
    alice = await ledger.wallet(funded=1_000)
    bob = await ledger.wallet()
    key = str(uuid.uuid4())
    assert (await ledger.transfer(alice, bob, 100, key=key)).status_code == 201

    r = await client.post(
        "/transactions",
        headers={"Idempotency-Key": key},
        json={
            "currency": "USD",
            "entries": [
                {"account_id": alice, "direction": "debit", "amount": 100},
                {"account_id": bob, "direction": "credit", "amount": 100},
            ],
        },
    )
    assert r.status_code == 422
    assert r.json()["code"] == "idempotency_key_reused"


async def test_failed_attempts_are_not_cached_so_a_later_retry_can_succeed(ledger):
    alice = await ledger.wallet(funded=50)
    bob = await ledger.wallet()
    key = str(uuid.uuid4())

    assert (await ledger.transfer(alice, bob, 100, key=key)).status_code == 422
    await ledger.transfer(await ledger.cash(), alice, 50)  # alice tops up
    retry = await ledger.transfer(alice, bob, 100, key=key)

    assert retry.status_code == 201
    assert "Idempotent-Replayed" not in retry.headers
    assert await ledger.balance(bob) == 100


async def test_concurrent_duplicates_execute_exactly_once(ledger):
    """A client times out and fires 25 retries at once: one does the work, all agree."""
    alice = await ledger.wallet(funded=1_000)
    bob = await ledger.wallet()

    responses = await asyncio.gather(
        *(ledger.transfer(alice, bob, 100, key="flaky-network") for _ in range(25))
    )

    assert {r.status_code for r in responses} == {201}
    assert len({r.json()["id"] for r in responses}) == 1
    executed = [r for r in responses if "Idempotent-Replayed" not in r.headers]
    assert len(executed) == 1
    assert await ledger.balance(alice) == 900
    assert await ledger.balance(bob) == 100
