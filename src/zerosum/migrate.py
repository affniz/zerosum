"""Minimal forward-only SQL migration runner.

    python -m zerosum.migrate

Safe to run from several instances at once: a Postgres advisory lock serializes them, and
each migration is applied in its own transaction together with its bookkeeping row.
"""

import sys
from pathlib import Path

import psycopg

from .config import Settings

MIGRATIONS_DIR = Path(__file__).with_name("migrations")
_LOCK_ID = 0x1ED6E5  # arbitrary but stable


def migrate(database_url: str) -> list[str]:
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
        finally:
            conn.execute("SELECT pg_advisory_unlock(%s)", (_LOCK_ID,))
    return applied_now


def main() -> int:
    applied = migrate(Settings.from_env().database_url)
    print(f"applied: {', '.join(applied)}" if applied else "schema up to date")
    return 0


if __name__ == "__main__":
    sys.exit(main())
