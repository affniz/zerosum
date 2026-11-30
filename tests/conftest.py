"""Tests run against a real Postgres: the guarantees under test live in the database.

Each test session creates a throwaway database, migrates it, and drops it afterwards.
Point TEST_DATABASE_URL at any database the user is allowed to CREATE DATABASE from.
"""

import os
import uuid
from collections.abc import AsyncIterator, Callable, Iterator

import httpx
import psycopg
import pytest
from psycopg import sql
from psycopg.rows import dict_row

from zerosum.api import create_app
from zerosum.config import DEFAULT_DATABASE_URL, Settings
from zerosum.migrate import migrate

# A role allowed to CREATE DATABASE. Each test database is migrated as this role (so it
# owns the schema), while the app under test connects as a least-privilege login, exactly
# as in production. The whole suite therefore also proves the grants are sufficient.
ADMIN_URL = os.environ.get("TEST_DATABASE_URL", DEFAULT_DATABASE_URL)
APP_LOGIN = ("zerosum_test_api", "zerosum-test-api")
ADMIN_TOKEN = "test-admin-token"
ADMIN_HEADERS = {"Authorization": f"Bearer {ADMIN_TOKEN}"}
BASE_URL = "http://zerosum.test"


def make_settings(database_url: str, **overrides) -> Settings:
    defaults = {
        "pool_min_size": 10,
        "pool_max_size": 20,
        "admin_token": ADMIN_TOKEN,
        "api_key_cache_ttl_s": 0,  # so revocation is observable immediately
        "hold_sweep_interval_s": 0,  # tests call holds.expire_due() explicitly
        "webhook_dispatch_interval_s": 0,  # tests call webhooks.dispatch_once() explicitly
    }
    return Settings(database_url=database_url, **(defaults | overrides))


@pytest.fixture(scope="session")
def make_database() -> Iterator[Callable[[], str]]:
    created: list[str] = []

    def _make() -> str:
        name = f"ledger_test_{uuid.uuid4().hex[:10]}"
        with psycopg.connect(ADMIN_URL, autocommit=True) as conn:
            conn.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
        created.append(name)
        migrate(psycopg.conninfo.make_conninfo(ADMIN_URL, dbname=name), app_login=APP_LOGIN)
        user, password = APP_LOGIN
        return psycopg.conninfo.make_conninfo(ADMIN_URL, dbname=name, user=user, password=password)

    yield _make

    with psycopg.connect(ADMIN_URL, autocommit=True) as conn:
        for name in created:
            conn.execute(sql.SQL("DROP DATABASE {} WITH (FORCE)").format(sql.Identifier(name)))


@pytest.fixture(scope="session")
def database_url(make_database: Callable[[], str]) -> str:
    return make_database()


def as_owner(database_url: str) -> str:
    """The same database, connected as the role that owns the schema."""
    admin = psycopg.conninfo.conninfo_to_dict(ADMIN_URL)
    return psycopg.conninfo.make_conninfo(
        database_url, user=admin.get("user"), password=admin.get("password")
    )


@pytest.fixture
async def owner_conn(database_url: str) -> AsyncIterator[psycopg.AsyncConnection]:
    """A raw connection as the schema owner, for proving the schema holds even when
    privileges don't apply."""
    async with await psycopg.AsyncConnection.connect(
        as_owner(database_url), autocommit=True, row_factory=dict_row
    ) as conn:
        yield conn


@pytest.fixture
async def app(database_url: str):
    app = create_app(make_settings(database_url))
    async with app.router.lifespan_context(app):
        yield app


@pytest.fixture
def pool(app):
    return app.state.pool


@pytest.fixture
async def http(app) -> AsyncIterator[httpx.AsyncClient]:
    """An unauthenticated client."""
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url=BASE_URL) as c:
        yield c


async def create_tenant(http: httpx.AsyncClient, name: str = "tenant") -> dict:
    """Returns {"tenant": {...}, "api_key": {..., "key": "zs_..."}}."""
    r = await http.post("/admin/tenants", json={"name": name}, headers=ADMIN_HEADERS)
    assert r.status_code == 201, r.text
    return r.json()


def authed_client(app, api_key: str) -> httpx.AsyncClient:
    return httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app),
        base_url=BASE_URL,
        headers={"Authorization": f"Bearer {api_key}"},
    )


@pytest.fixture
async def tenant(http) -> dict:
    return await create_tenant(http)


@pytest.fixture
async def client(app, tenant) -> AsyncIterator[httpx.AsyncClient]:
    """A client authenticated as the `tenant` fixture's tenant."""
    async with authed_client(app, tenant["api_key"]["key"]) as c:
        yield c


class Ledger:
    """Thin helper over the HTTP API so tests read like scenarios."""

    def __init__(self, client: httpx.AsyncClient, tenant_id: str) -> None:
        self.client = client
        self.tenant_id = tenant_id
        self._cash: dict[str, str] = {}

    async def account(
        self,
        *,
        name: str = "account",
        currency: str = "USD",
        normal_balance: str = "credit",
        allow_overdraft: bool = False,
    ) -> str:
        r = await self.client.post(
            "/accounts",
            json={
                "name": name,
                "currency": currency,
                "normal_balance": normal_balance,
                "allow_overdraft": allow_overdraft,
            },
        )
        assert r.status_code == 201, r.text
        return r.json()["id"]

    async def cash(self, currency: str = "USD") -> str:
        """The platform's bank account: an asset, so debits increase it."""
        if currency not in self._cash:
            self._cash[currency] = await self.account(
                name=f"cash:{currency}", currency=currency, normal_balance="debit"
            )
        return self._cash[currency]

    async def wallet(self, *, funded: int = 0, currency: str = "USD") -> str:
        """A customer wallet: a liability of the platform, so credits increase it."""
        wallet = await self.account(name="wallet", currency=currency)
        if funded:
            r = await self.transfer(await self.cash(currency), wallet, funded, currency=currency)
            assert r.status_code == 201, r.text
        return wallet

    async def transfer(
        self,
        debit: str,
        credit: str,
        amount: int,
        *,
        currency: str = "USD",
        key: str | None = None,
        **extra,
    ) -> httpx.Response:
        return await self.client.post(
            "/transfers",
            json={
                "debit_account_id": debit,
                "credit_account_id": credit,
                "amount": amount,
                "currency": currency,
                **extra,
            },
            headers={"Idempotency-Key": key or str(uuid.uuid4())},
        )

    async def hold(
        self,
        debit: str,
        credit: str,
        amount: int,
        *,
        currency: str = "USD",
        key: str | None = None,
        **extra,
    ) -> httpx.Response:
        return await self.client.post(
            "/holds",
            json={
                "debit_account_id": debit,
                "credit_account_id": credit,
                "amount": amount,
                "currency": currency,
                **extra,
            },
            headers={"Idempotency-Key": key or str(uuid.uuid4())},
        )

    async def post_hold(
        self, hold_id: str, *, amount: int | None = None, key: str | None = None
    ) -> httpx.Response:
        return await self.client.post(
            f"/holds/{hold_id}/post",
            json={} if amount is None else {"amount": amount},
            headers={"Idempotency-Key": key or str(uuid.uuid4())},
        )

    async def void_hold(self, hold_id: str) -> httpx.Response:
        return await self.client.post(f"/holds/{hold_id}/void")

    async def get_account(self, account_id: str) -> dict:
        r = await self.client.get(f"/accounts/{account_id}")
        assert r.status_code == 200, r.text
        return r.json()

    async def balance(self, account_id: str) -> int:
        return (await self.get_account(account_id))["balance"]

    async def reconcile(self) -> dict:
        r = await self.client.get("/admin/reconciliation", headers=ADMIN_HEADERS)
        assert r.status_code == 200, r.text
        return r.json()


@pytest.fixture
def ledger(client: httpx.AsyncClient, tenant: dict) -> Ledger:
    return Ledger(client, tenant["tenant"]["id"])
