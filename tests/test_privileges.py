"""The API connects as a least-privilege role (migrations/0005_app_role.sql).

These tests pin exactly what that role may do, show that it can't get around the triggers
that protect history, and show why that matters: the schema owner *can*.
"""

import logging

import psycopg
import pytest
from conftest import as_owner, make_settings

from zerosum.api import create_app
from zerosum.migrate import migrate

# Every table in the schema, with the table-level privileges the API role holds and the
# columns it may UPDATE. A new table, or any change in grants, must update this on purpose.
EXPECTED_PRIVILEGES = {
    "accounts": (
        ["INSERT", "SELECT"],
        ["credits_pending", "credits_posted", "debits_pending", "debits_posted"],
    ),
    "api_keys": (["INSERT", "SELECT"], ["revoked_at"]),
    "demo_sink_requests": (["INSERT", "SELECT"], []),
    "demo_sinks": (["INSERT", "SELECT"], ["fail_next"]),
    "entries": (["INSERT", "SELECT"], []),
    "events": (["INSERT", "SELECT"], []),
    "holds": (
        ["INSERT", "SELECT"],
        ["posted_amount", "posted_transaction_id", "resolved_at", "status"],
    ),
    "sandbox_signups": (["INSERT", "SELECT"], []),
    "schema_migrations": ([], []),
    "tenants": (["INSERT", "SELECT"], []),
    "transactions": (["INSERT", "SELECT"], []),
    "webhook_deliveries": (
        ["INSERT", "SELECT"],
        [
            "attempts",
            "delivered_at",
            "last_attempt_at",
            "last_error",
            "last_status_code",
            "next_attempt_at",
            "status",
        ],
    ),
    "webhook_endpoints": (["INSERT", "SELECT"], ["disabled_at"]),
}


async def test_privilege_matrix_is_exactly_what_the_api_needs(owner_conn):
    cur = await owner_conn.execute(
        """
        SELECT c.relname AS table_name,
               array(SELECT p FROM unnest(ARRAY['SELECT', 'INSERT', 'UPDATE', 'DELETE',
                                                'TRUNCATE', 'REFERENCES', 'TRIGGER']) AS p
                      WHERE has_table_privilege('zerosum_app', c.oid, p)
                      ORDER BY p) AS table_privileges,
               array(SELECT a.attname FROM pg_attribute a
                      WHERE a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
                        AND has_column_privilege('zerosum_app', c.oid, a.attnum, 'UPDATE')
                      ORDER BY a.attname) AS update_columns
          FROM pg_class c
         WHERE c.relnamespace = 'public'::regnamespace AND c.relkind IN ('r', 'p', 'v', 'm')
        """
    )
    actual = {
        row["table_name"]: (row["table_privileges"], row["update_columns"])
        for row in await cur.fetchall()
    }
    assert actual == EXPECTED_PRIVILEGES


async def test_the_api_role_is_unprivileged(pool):
    async with pool.connection() as conn:
        cur = await conn.execute(
            """
            SELECT r.rolsuper, r.rolcreaterole, r.rolcreatedb, r.rolbypassrls,
                   pg_has_role(current_user, 'zerosum_app', 'MEMBER') AS is_app,
                   pg_has_role(current_user, c.relowner, 'MEMBER') AS owns_entries
              FROM pg_roles r, pg_class c
             WHERE r.rolname = current_user AND c.oid = 'entries'::regclass
            """
        )
        assert await cur.fetchone() == {
            "rolsuper": False,
            "rolcreaterole": False,
            "rolcreatedb": False,
            "rolbypassrls": False,
            "is_app": True,
            "owns_entries": False,
        }


@pytest.mark.parametrize(
    "statement",
    [
        # Rewriting history
        "UPDATE entries SET amount = amount * 100",
        "DELETE FROM entries",
        "TRUNCATE entries CASCADE",
        "UPDATE transactions SET description = 'rewritten'",
        "DELETE FROM holds",
        "UPDATE holds SET amount = 1",
        # Changing what an account is, or whose it is
        "UPDATE accounts SET currency = 'EUR'",
        "UPDATE accounts SET tenant_id = gen_random_uuid()",
        "UPDATE api_keys SET key_hash = 'attacker'",
        # Switching the guards off
        "ALTER TABLE entries DISABLE TRIGGER entries_append_only",
        "SET session_replication_role = replica",
        "ALTER TABLE accounts DROP CONSTRAINT accounts_no_overdraft",
        "DROP TABLE entries",
        # Anything else outside its job
        "CREATE TABLE stash (x int)",
        "SELECT * FROM schema_migrations",
        "DELETE FROM schema_migrations",
    ],
)
async def test_the_api_role_cannot_tamper(pool, statement):
    """A bug or SQL injection in the API would run as this role. Postgres refuses each of
    these on privileges alone, before any trigger or constraint gets involved."""
    async with pool.connection() as conn:
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            await conn.execute(statement)


async def test_the_owner_could_rewrite_history_which_is_why_the_api_is_not_the_owner(
    ledger, owner_conn
):
    """Triggers only bind roles that can't remove them. This is what connecting as the
    owner (or any superuser) would leave open. It's rolled back here."""
    wallet = await ledger.wallet(funded=100)
    async with owner_conn.transaction():
        await owner_conn.execute("ALTER TABLE entries DISABLE TRIGGER entries_append_only")
        cur = await owner_conn.execute(
            "UPDATE entries SET amount = amount * 100 WHERE account_id = %s", (wallet,)
        )
        assert cur.rowcount == 1  # history rewritten, no error
        raise psycopg.Rollback()
    entries = (await ledger.client.get(f"/accounts/{wallet}/entries")).json()["data"]
    assert [e["amount"] for e in entries] == [100]


# --- provisioning the login role (python -m zerosum.migrate) -----------------------------
@pytest.fixture
def owner_url(database_url: str) -> str:
    return as_owner(database_url)


@pytest.fixture
def scratch_role(owner_url):
    """A throwaway cluster-wide role, dropped afterwards."""
    name = "zerosum_test_scratch"
    with psycopg.connect(owner_url, autocommit=True) as conn:
        conn.execute(f"DROP ROLE IF EXISTS {name}")
    yield name
    with psycopg.connect(owner_url, autocommit=True) as conn:
        conn.execute(f"DROP ROLE IF EXISTS {name}")


@pytest.mark.parametrize(
    "setup",
    [
        "CREATE ROLE {role} LOGIN CREATEDB",
        "CREATE ROLE {role} LOGIN BYPASSRLS",
        "CREATE ROLE {role} LOGIN IN ROLE pg_write_all_data",
    ],
)
def test_migrate_refuses_to_provision_a_privileged_login(owner_url, scratch_role, setup):
    with psycopg.connect(owner_url, autocommit=True) as conn:
        conn.execute(setup.format(role=scratch_role))
    with pytest.raises(SystemExit, match="refusing"):
        migrate(owner_url, app_login=(scratch_role, "pw"))


def test_migrate_refuses_to_hand_the_api_the_owner_login(owner_url):
    owner = psycopg.conninfo.conninfo_to_dict(owner_url)["user"]
    with pytest.raises(SystemExit, match="must not be the migration user"):
        migrate(owner_url, app_login=(owner, "pw"))


def test_migrate_creates_a_working_login(owner_url, scratch_role):
    migrate(owner_url, app_login=(scratch_role, "first"))
    migrate(owner_url, app_login=(scratch_role, "rotated"))  # re-running rotates the password
    login = psycopg.conninfo.make_conninfo(owner_url, user=scratch_role, password="rotated")
    with psycopg.connect(login) as conn:
        assert conn.execute("SELECT count(*) FROM accounts").fetchone()[0] >= 0
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            conn.execute("DELETE FROM entries")


async def test_api_warns_when_connected_as_the_owner(database_url, caplog):
    for url, expect_warning in ((database_url, False), (as_owner(database_url), True)):
        caplog.clear()
        app = create_app(make_settings(url, pool_min_size=1))
        with caplog.at_level(logging.WARNING, logger="zerosum"):
            async with app.router.lifespan_context(app):
                pass
        warned = any("bypass" in r.getMessage() for r in caplog.records)
        assert warned is expect_warning
