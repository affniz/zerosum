import os
from dataclasses import dataclass

DEFAULT_DATABASE_URL = "postgresql://ledger:ledger@localhost:55432/ledger"


@dataclass(frozen=True, slots=True)
class Settings:
    database_url: str = DEFAULT_DATABASE_URL
    pool_min_size: int = 4
    pool_max_size: int = 20
    # How long a request may wait for a free pooled connection before getting a 503.
    pool_timeout_s: float = 5.0

    # Applied to every pooled connection. lock_timeout bounds how long a transfer queues
    # behind a hot account's row lock; statement_timeout bounds any single query;
    # idle_in_transaction kills sessions that leaked an open transaction (and its locks).
    lock_timeout_ms: int = 2_000
    statement_timeout_ms: int = 5_000
    idle_in_transaction_timeout_ms: int = 10_000

    # Bearer token for /admin/*. If unset, the admin API is disabled entirely.
    admin_token: str | None = None
    # Seconds an API-key lookup is cached per worker (= worst-case revocation delay).
    api_key_cache_ttl_s: float = 30.0
    # How often each API worker sweeps expired holds (0 disables the sweeper).
    hold_sweep_interval_s: float = 5.0

    # The demo console at /, self-serve sandbox tenants (POST /sandbox) and the race
    # endpoint. Off by default: they're for a public demo deployment, not production.
    demo_enabled: bool = False
    # Sandbox signups allowed per hour, per client address and in total.
    sandbox_signups_per_client_per_hour: int = 10
    sandbox_signups_per_hour: int = 500

    # How often each API worker looks for due webhook deliveries (0 disables dispatch).
    webhook_dispatch_interval_s: float = 1.0
    webhook_timeout_s: float = 5.0
    # Allow http:// and private/loopback destinations. Local development and tests only:
    # in production this would let a tenant aim requests at your internal network.
    webhook_allow_private_urls: bool = False

    @property
    def connection_options(self) -> str:
        return (
            f"-c lock_timeout={self.lock_timeout_ms}"
            f" -c statement_timeout={self.statement_timeout_ms}"
            f" -c idle_in_transaction_session_timeout={self.idle_in_transaction_timeout_ms}"
        )

    @classmethod
    def from_env(cls) -> "Settings":
        env = os.environ.get
        return cls(
            database_url=env("DATABASE_URL", DEFAULT_DATABASE_URL),
            pool_min_size=int(env("DB_POOL_MIN", "4")),
            pool_max_size=int(env("DB_POOL_MAX", "20")),
            pool_timeout_s=float(env("DB_POOL_TIMEOUT_S", "5")),
            lock_timeout_ms=int(env("DB_LOCK_TIMEOUT_MS", "2000")),
            statement_timeout_ms=int(env("DB_STATEMENT_TIMEOUT_MS", "5000")),
            idle_in_transaction_timeout_ms=int(env("DB_IDLE_IN_TX_TIMEOUT_MS", "10000")),
            admin_token=env("ADMIN_TOKEN") or None,
            api_key_cache_ttl_s=float(env("API_KEY_CACHE_TTL_S", "30")),
            hold_sweep_interval_s=float(env("HOLD_SWEEP_INTERVAL_S", "5")),
            demo_enabled=env("DEMO_ENABLED", "").lower() in {"1", "true", "yes"},
            sandbox_signups_per_client_per_hour=int(env("SANDBOX_SIGNUPS_PER_CLIENT", "10")),
            sandbox_signups_per_hour=int(env("SANDBOX_SIGNUPS_PER_HOUR", "500")),
            webhook_dispatch_interval_s=float(env("WEBHOOK_DISPATCH_INTERVAL_S", "1")),
            webhook_timeout_s=float(env("WEBHOOK_TIMEOUT_S", "5")),
            webhook_allow_private_urls=env("WEBHOOK_ALLOW_PRIVATE_URLS", "").lower()
            in {"1", "true", "yes"},
        )
