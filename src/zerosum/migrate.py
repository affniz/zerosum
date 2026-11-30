"""Minimal forward-only SQL migration runner.

    python -m zerosum.migrate

Safe to run from several instances at once: a Postgres advisory lock serializes them, and
each migration is applied in its own transaction together with its bookkeeping row.

Migrations run as the schema owner (MIGRATION_DATABASE_URL, falling back to DATABASE_URL).
If APP_DB_USER and APP_DB_PASSWORD are set, it then makes sure that login role exists as a
member of zerosum_app, the least-privilege role the API should connect as (see
migrations/0005_app_role.sql). The API's own DATABASE_URL then uses that login.
"""

import os
import sys
from pathlib import Path

import psycopg
from psycopg import sql

from .config import DEFAULT_DATABASE_URL

MIGRATIONS_DIR = Path(__file__).with_name("migrations")
APP_ROLE = "zerosum_app"
_LOCK_ID = 0x1ED6E5  # arbitrary but stable


def migrate(database_url: str, *, app_login: tuple[str, str] | None = None) -> list[str]:
    """Apply pending migrations; optionally provision the API's (user, password) login."""
    applied_now: list[str] = []
    with psycopg.connect(database_url, autocommit=True) as conn:
        conn.execute("SELECT pg_advisory_lock(%s)", (_LOCK_ID,))
        try:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS schema_migrations (
                    version    text PRIMARY KEY,
                    applied_at timestamptz NOT NULL DEFAULT now()
                )
                """
            )
            done = {row[0] for row in conn.execute("SELECT version FROM schema_migrations")}
            for path in sorted(MIGRATIONS_DIR.glob("*.sql")):
                if path.stem in done:
                    continue
                with conn.transaction():
                    conn.execute(path.read_text())  # no params -> multi-statement allowed
                    conn.execute(
                        "INSERT INTO schema_migrations (version) VALUES (%s)", (path.stem,)
                    )
                applied_now.append(path.stem)
            if app_login:
                provision_app_login(conn, *app_login)
        finally:
            conn.execute("SELECT pg_advisory_unlock(%s)", (_LOCK_ID,))
    return applied_now


def provision_app_login(conn: psycopg.Connection, user: str, password: str) -> None:
    """Create (or update the password of) the API's login role, a plain member of
    zerosum_app. Refuses to hand the API a role that could get around its grants."""
    if user == conn.info.user:
        raise SystemExit(f"APP_DB_USER must not be the migration user {user!r}: it owns the schema")
    row = conn.execute(
        """
        SELECT rolsuper OR rolcreaterole OR rolcreatedb OR rolbypassrls OR rolreplication
               -- e.g. pg_write_all_data would quietly undo every grant below
               OR EXISTS (SELECT FROM pg_auth_members m JOIN pg_roles g ON g.oid = m.roleid
                           WHERE m.member = r.oid AND g.rolname <> %s)
               AS privileged,
               EXISTS (SELECT FROM pg_class c
                        WHERE c.relowner = r.oid
                          AND c.relnamespace = 'public'::regnamespace) AS owns_tables
          FROM pg_roles r WHERE rolname = %s
        """,
        (APP_ROLE, user),
    ).fetchone()
    if row and (row[0] or row[1]):
        raise SystemExit(
            f"refusing to use {user!r} as the API's login: it is privileged, belongs to"
            " other roles, or owns tables"
        )
    verb = "ALTER" if row else "CREATE"
    with conn.transaction():
        conn.execute(
            sql.SQL(verb + " ROLE {} WITH LOGIN PASSWORD {}").format(
                sql.Identifier(user), sql.Literal(password)
            )
        )
        conn.execute(
            sql.SQL("GRANT {} TO {}").format(sql.Identifier(APP_ROLE), sql.Identifier(user))
        )


def main() -> int:
    env = os.environ.get
    url = env("MIGRATION_DATABASE_URL") or env("DATABASE_URL") or DEFAULT_DATABASE_URL
    user, password = env("APP_DB_USER"), env("APP_DB_PASSWORD")
    if bool(user) != bool(password):
        raise SystemExit("set both APP_DB_USER and APP_DB_PASSWORD, or neither")
    applied = migrate(url, app_login=(user, password) if user and password else None)
    print(f"applied: {', '.join(applied)}" if applied else "schema up to date")
    if user:
        print(f"API login {user!r} is a member of {APP_ROLE}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
