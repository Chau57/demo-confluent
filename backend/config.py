"""
backend/config.py
─────────────────
Application settings loaded from environment variables.
"""

from pydantic import model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
    )

    source_db_url: str = "postgresql+asyncpg://retail_user:retail_pass@localhost:5432/retail_source"
    serving_db_url: str | None = "postgresql+asyncpg://retail_user:retail_pass@localhost:5434/retail_confluent_target"

    # Provisioned by `neon deploy` for the confluent-demo-target project (pulled into .env).
    # When present, it is the serving/CDC-target DB. The source DB is set explicitly via
    # SOURCE_DB_URL (a different Neon project). The unpooled URL is used: this is a
    # long-running server with its own SQLAlchemy pool, and DDL should bypass PgBouncer.
    database_url_unpooled: str | None = None

    db_pool_size: int = 5
    db_max_overflow: int = 10

    @model_validator(mode="after")
    def _serving_from_neon(self) -> "Settings":
        if self.database_url_unpooled:
            url = self.database_url_unpooled
            for prefix in ("postgresql://", "postgres://"):
                if url.startswith(prefix):
                    url = "postgresql+asyncpg://" + url[len(prefix):]
            self.serving_db_url = url
        return self


# Module-level singleton — imported by database.py and routers
settings = Settings()
