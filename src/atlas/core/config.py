"""Environment-based configuration."""

import os
from collections.abc import Mapping

from pydantic import BaseModel, ConfigDict, Field


class ConfigurationError(Exception):
    """Required configuration is missing or invalid."""


def normalise_database_url(url: str) -> str:
    """Force the psycopg 3 driver for plain postgresql:// URLs."""
    for plain in ("postgresql://", "postgres://"):
        if url.startswith(plain):
            return "postgresql+psycopg://" + url[len(plain) :]
    if not url.startswith("postgresql+psycopg://"):
        raise ConfigurationError("database URL must be a PostgreSQL URL (postgresql+psycopg://)")
    return url


class Settings(BaseModel):
    model_config = ConfigDict(frozen=True)

    database_url: str = Field(min_length=1)


def load_settings(env: Mapping[str, str] | None = None) -> Settings:
    env = os.environ if env is None else env
    url = env.get("ATLAS_DATABASE_URL")
    if not url:
        raise ConfigurationError("ATLAS_DATABASE_URL is not set")
    return Settings(database_url=normalise_database_url(url))
