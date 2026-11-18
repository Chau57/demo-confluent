"""
backend/config.py
─────────────────
Application settings loaded from environment variables.
"""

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

    db_pool_size: int = 5
    db_max_overflow: int = 10


# Module-level singleton — imported by database.py and routers
settings = Settings()
