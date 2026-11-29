"""Tenants and API keys.

Keys look like ``zs_<43 url-safe chars>`` (256 bits of randomness). Only a SHA-256 hash is
stored; the plaintext is returned once, at creation. Because the key itself is the
high-entropy secret, a fast hash is the right tool here (bcrypt-style slowness protects
low-entropy passwords, which these are not), and authentication is one indexed lookup.
"""

import hashlib
import secrets
import time
from uuid import UUID

from psycopg import AsyncConnection

from .errors import NotFound

KEY_PREFIX = "zs_"
_DISPLAY_PREFIX_LEN = 10  # "zs_" + 7 chars: enough to recognise a key, useless to an attacker


def hash_key(key: str) -> str:
    return hashlib.sha256(key.encode()).hexdigest()


def _new_key() -> str:
    return KEY_PREFIX + secrets.token_urlsafe(32)


async def create_tenant(conn: AsyncConnection, *, name: str) -> dict:
    """Create a tenant together with its first API key, atomically."""
    async with conn.transaction():
        cur = await conn.execute(
            "INSERT INTO tenants (name) VALUES (%s) RETURNING id, name, created_at", (name,)
        )
        tenant = await cur.fetchone()
        api_key = await create_api_key(conn, tenant["id"], name="default")
    return {"tenant": tenant, "api_key": api_key}


async def create_api_key(conn: AsyncConnection, tenant_id: UUID, *, name: str | None) -> dict:
    key = _new_key()
    cur = await conn.execute(
        """
        INSERT INTO api_keys (tenant_id, name, prefix, key_hash)
        SELECT id, %s, %s, %s FROM tenants WHERE id = %s
        RETURNING id, tenant_id, name, prefix, created_at
        """,
        (name, key[:_DISPLAY_PREFIX_LEN], hash_key(key), tenant_id),
    )
    row = await cur.fetchone()
    if row is None:
        raise NotFound(f"tenant {tenant_id} does not exist")
    return {**row, "key": key}  # the only time the plaintext exists outside the client


async def revoke_api_key(conn: AsyncConnection, key_id: UUID) -> None:
    cur = await conn.execute(
        """
        UPDATE api_keys SET revoked_at = coalesce(revoked_at, now())
         WHERE id = %s RETURNING id
        """,
        (key_id,),
    )
    if await cur.fetchone() is None:
        raise NotFound(f"API key {key_id} does not exist")


class ApiKeyAuthenticator:
    """Resolves an API key to its tenant, with a small in-process cache.

    The cache saves a query on every request; the trade-off is that a revoked key keeps
    working for up to ``ttl`` seconds on each API worker. Set ttl=0 to disable caching.
    Only successful lookups are cached, so a newly created key works immediately.
    """

    def __init__(self, ttl: float) -> None:
        self.ttl = ttl
        self._cache: dict[str, tuple[UUID, float]] = {}

    async def tenant_for(self, conn: AsyncConnection, key: str) -> UUID | None:
        if not key.startswith(KEY_PREFIX):
            return None
        digest = hash_key(key)
        now = time.monotonic()
        cached = self._cache.get(digest)
        if cached and cached[1] > now:
            return cached[0]

        cur = await conn.execute(
            "SELECT tenant_id FROM api_keys WHERE key_hash = %s AND revoked_at IS NULL",
            (digest,),
        )
        row = await cur.fetchone()
        if row is None:
            self._cache.pop(digest, None)
            return None
        if self.ttl > 0:
            if len(self._cache) > 10_000:  # bound memory under key churn
                self._cache.clear()
            self._cache[digest] = (row["tenant_id"], now + self.ttl)
        return row["tenant_id"]
