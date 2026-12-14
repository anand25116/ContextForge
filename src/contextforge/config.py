"""Runtime configuration, read from environment variables (see .env.example)."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

DEFAULT_DATABASE_URL = "postgresql://contextforge:contextforge@localhost:5432/contextforge"
SOURCE_TIMEZONE = "America/Sao_Paulo"


@dataclass(frozen=True)
class Settings:
    database_url: str
    data_dir: Path

    @property
    def olist_dir(self) -> Path:
        return self.data_dir / "raw" / "olist"


def load_settings() -> Settings:
    return Settings(
        database_url=os.environ.get("DATABASE_URL", DEFAULT_DATABASE_URL),
        data_dir=Path(os.environ.get("CONTEXTFORGE_DATA_DIR", "data")),
    )
