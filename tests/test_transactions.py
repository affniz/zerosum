import uuid

import pytest


async def test_transfer_moves_money_between_wallets(ledger):
    alice = await ledger.wallet(funded=1_000)
    bob = await ledger.wallet()

    r = await ledger.transfer(alice, bob, 250, description="dinner")
    assert r.status_code == 201, r.text
    txn = r.json()
    assert txn["description"] == "dinner"
    assert sorted((e["direction"], e["amount"]) for e in txn["entries"]) == [
        ("credit", 250),
        ("debit", 250),
    ]
    assert await ledger.balance(alice) == 750
    assert await ledger.balance(bob) == 250


async def test_insufficient_funds_rejects_and_leaves_no_trace(ledger, client):
    alice = await ledger.wallet(funded=100)
    bob = await ledger.wallet()

    r = await ledger.transfer(alice, bob, 101)
    assert r.status_code == 422
    assert r.json()["code"] == "insufficient_funds"
    assert r.json()["account_id"] == alice
    assert await ledger.balance(alice) == 100
    assert await ledger.balance(bob) == 0
    bob_entries = (await client.get(f"/accounts/{bob}/entries")).json()["data"]
    assert bob_entries == [], "a rejected transfer must not leave partial entries"


async def test_overdraft_allowed_accounts_can_go_negative(ledger):
    credit_line = await ledger.account(name="credit line", allow_overdraft=True)
    bob = await ledger.wallet()
    assert (await ledger.transfer(credit_line, bob, 500)).status_code == 201
    assert await ledger.balance(credit_line) == -500


async def test_currency_mismatch_is_rejected(ledger):
    usd = await ledger.wallet(funded=100, currency="USD")
    eur = await ledger.wallet(currency="EUR")
    r = await ledger.transfer(usd, eur, 50, currency="USD")
    assert r.status_code == 422
    assert r.json()["code"] == "currency_mismatch"


async def test_unknown_account_is_404(ledger):
    alice = await ledger.wallet(funded=100)
    r = await ledger.transfer(alice, str(uuid.uuid4()), 10)
    assert r.status_code == 404


@pytest.mark.parametrize("amount", [0, -5, 10.5, "10", 10.0, 10**13])
async def test_amount_must_be_a_positive_integer_of_minor_units(ledger, amount):
    alice = await ledger.wallet(funded=100)
    bob = await ledger.wallet()
    r = await ledger.transfer(alice, bob, amount)
    assert r.status_code == 422
    assert r.json()["code"] == "validation_error"


async def test_cannot_transfer_to_the_same_account(ledger):
    alice = await ledger.wallet(funded=100)
    assert (await ledger.transfer(alice, alice, 10)).status_code == 422


async def test_writes_require_an_idempotency_key(ledger, client):
    alice = await ledger.wallet(funded=100)
    bob = await ledger.wallet()
    r = await client.post(
        "/transfers",
        json={"debit_account_id": alice, "credit_account_id": bob, "amount": 1, "currency": "USD"},
    )
    assert r.status_code == 400
    assert r.json()["code"] == "idempotency_key_missing"


async def test_multi_leg_payment_with_platform_fee(ledger, client):
    customer = await ledger.wallet(funded=10_000)
    merchant = await ledger.wallet()
    fees = await ledger.account(name="fee revenue")  # revenue: credit-normal

    r = await client.post(
        "/transactions",
        headers={"Idempotency-Key": str(uuid.uuid4())},
        json={
            "currency": "USD",
            "description": "order #1001",
            "metadata": {"order_id": 1001},
            "entries": [
                {"account_id": customer, "direction": "debit", "amount": 2_000},
                {"account_id": merchant, "direction": "credit", "amount": 1_940},
                {"account_id": fees, "direction": "credit", "amount": 60},
            ],
        },
    )
    assert r.status_code == 201, r.text
    assert r.json()["metadata"] == {"order_id": 1001}
    assert await ledger.balance(customer) == 8_000
    assert await ledger.balance(merchant) == 1_940
    assert await ledger.balance(fees) == 60


async def test_unbalanced_transaction_is_rejected(ledger, client):
    customer = await ledger.wallet(funded=10_000)
    merchant = await ledger.wallet()
    r = await client.post(
        "/transactions",
        headers={"Idempotency-Key": str(uuid.uuid4())},
        json={
            "currency": "USD",
            "entries": [
                {"account_id": customer, "direction": "debit", "amount": 2_000},
                {"account_id": merchant, "direction": "credit", "amount": 1_999},
            ],
        },
    )
    assert r.status_code == 422
    assert r.json()["code"] == "unbalanced_transaction"
    assert await ledger.balance(customer) == 10_000


async def test_reversal_restores_balances_and_can_only_happen_once(ledger, client):
    alice = await ledger.wallet(funded=1_000)
    bob = await ledger.wallet()
    original = (await ledger.transfer(alice, bob, 400)).json()

    def reverse(key: str):
        return client.post(
            f"/transactions/{original['id']}/reversal", headers={"Idempotency-Key": key}
        )

    first = await reverse("reverse-1")
    assert first.status_code == 201, first.text
    assert first.json()["reverses_transaction_id"] == original["id"]
    assert await ledger.balance(alice) == 1_000
    assert await ledger.balance(bob) == 0

    retry = await reverse("reverse-1")
    assert retry.status_code == 201
    assert retry.headers.get("Idempotent-Replayed") == "true"

    second = await reverse("reverse-2")
    assert second.status_code == 409
    assert second.json()["code"] == "already_reversed"
    assert await ledger.balance(alice) == 1_000


async def test_reversal_cannot_overdraw_an_account_that_spent_the_money(ledger, client):
    alice = await ledger.wallet(funded=500)
    bob = await ledger.wallet()
    carol = await ledger.wallet()
    payment = (await ledger.transfer(alice, bob, 500)).json()
    await ledger.transfer(bob, carol, 500)  # bob spends it

    r = await client.post(
        f"/transactions/{payment['id']}/reversal", headers={"Idempotency-Key": str(uuid.uuid4())}
    )
    assert r.status_code == 422
    assert r.json()["code"] == "insufficient_funds"
