"""
backend/config.py
─────────────────
Application settings loaded from environment variables.
Both DB URLs are required — startup fails fast if either is missing.
"""

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
    )

    source_db_url: str
    confluent_target_db_url: str

    # Connection pool
    db_pool_size: int = 5
    db_max_overflow: int = 10

    # Kafka (Phase 4 Flink panel) — optional; the feed retries quietly if unreachable
    kafka_bootstrap: str = "kafka:29092"


# Module-level singleton — imported by database.py and routers
settings = Settings()
