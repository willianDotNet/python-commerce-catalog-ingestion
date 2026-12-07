from __future__ import annotations

from functools import lru_cache

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Runtime configuration for the catalog ingestion service."""

    service_name: str = "fornecedores-atlantico-catalog-ingestion"
    database_url: str = "sqlite+aiosqlite:///./catalog_ingestion.db"
    rabbitmq_url: str = "amqp://guest:guest@localhost:5672/"
    use_in_memory_broker: bool = True
    chunk_size: int = Field(default=250, ge=1, le=5000)
    max_retries: int = Field(default=3, ge=1, le=20)
    enable_otel_console_export: bool = False

    model_config = SettingsConfigDict(
        env_file=".env",
        env_prefix="CATALOG_",
        extra="ignore",
    )


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Return cached runtime settings."""
    return Settings()
