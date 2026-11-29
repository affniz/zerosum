import os
from dataclasses import dataclass

DEFAULT_DATABASE_URL = "postgresql://ledger:ledger@localhost:55432/ledger"


@dataclass(frozen=True, slots=True)
class Settings:
    database_url: str = DEFAULT_DATABASE_URL
    pool_min_size: int = 4
    pool_max_size: int = 20

    @classmethod
    def from_env(cls) -> "Settings":
        return cls(
            database_url=os.environ.get("DATABASE_URL", DEFAULT_DATABASE_URL),
            pool_min_size=int(os.environ.get("DB_POOL_MIN", "4")),
            pool_max_size=int(os.environ.get("DB_POOL_MAX", "20")),
        )
