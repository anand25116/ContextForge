"""Runtime configuration, read from environment variables (see .env.example)."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

DEFAULT_DATABASE_URL = "postgresql://contextforge:contextforge@localhost:5432/contextforge"
SOURCE_TIMEZONE = "America/Sao_Paulo"


@dataclass(frozen=True)
class CdcSettings:
    """How Debezium reaches Postgres. The host is resolved by the Kafka Connect container,
    so it is the compose service name, not localhost."""

    connect_url: str
    database_host: str
    database_port: int
    user: str
    password: str


@dataclass(frozen=True)
class Settings:
    database_url: str
    data_dir: Path
    cdc: CdcSettings

    @property
    def olist_dir(self) -> Path:
        return self.data_dir / "raw" / "olist"


def load_settings() -> Settings:
    env = os.environ.get
    return Settings(
        database_url=env("DATABASE_URL", DEFAULT_DATABASE_URL),
        data_dir=Path(env("CONTEXTFORGE_DATA_DIR", "data")),
        cdc=CdcSettings(
            connect_url=env("KAFKA_CONNECT_URL", "http://localhost:8083"),
            database_host=env("CDC_DATABASE_HOST", "postgres"),
            database_port=int(env("CDC_DATABASE_PORT", "5432")),
            user=env("CDC_DB_USER", "debezium"),
            password=env("CDC_DB_PASSWORD", "debezium"),
        ),
    )
