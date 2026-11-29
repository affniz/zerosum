import uuid


async def test_new_account_starts_at_zero(ledger):
    account = await ledger.get_account(await ledger.account(name="alice", currency="EUR"))
    assert account["name"] == "alice"
    assert account["currency"] == "EUR"
    assert account["balance"] == account["debits_posted"] == account["credits_posted"] == 0


async def test_unknown_account_is_a_problem_json_404(client):
    r = await client.get(f"/accounts/{uuid.uuid4()}")
    assert r.status_code == 404
    assert r.headers["content-type"] == "application/problem+json"
    assert r.json()["code"] == "not_found"


async def test_rejects_invalid_currency_and_unknown_fields(client):
    bad_currency = await client.post(
        "/accounts", json={"name": "x", "currency": "usd", "normal_balance": "credit"}
    )
    assert bad_currency.status_code == 422
    extra_field = await client.post(
        "/accounts",
        json={"name": "x", "currency": "USD", "normal_balance": "credit", "balance": 1_000},
    )
    assert extra_field.status_code == 422, "clients must not be able to set balances"


async def test_entries_paginate_newest_first_without_gaps(ledger, client):
    wallet = await ledger.wallet()
    cash = await ledger.cash()
    for amount in (1, 2, 3, 4, 5):
        assert (await ledger.transfer(cash, wallet, amount)).status_code == 201

    seen, cursor = [], None
    while True:
        params = {"limit": 2} | ({"cursor": cursor} if cursor else {})
        page = (await client.get(f"/accounts/{wallet}/entries", params=params)).json()
        seen.extend(page["data"])
        cursor = page["next_cursor"]
        if cursor is None:
            break

    assert [e["amount"] for e in seen] == [5, 4, 3, 2, 1]
    assert len({e["id"] for e in seen}) == 5


async def test_point_in_time_balance_is_rebuilt_from_entries(ledger, client):
    wallet = await ledger.wallet()
    cash = await ledger.cash()
    first = (await ledger.transfer(cash, wallet, 700)).json()
    await ledger.transfer(cash, wallet, 300)

    then = await client.get(f"/accounts/{wallet}/balance", params={"as_of": first["created_at"]})
    now = await client.get(f"/accounts/{wallet}/balance")
    assert then.json()["balance"] == 700
    assert now.json()["balance"] == 1_000
