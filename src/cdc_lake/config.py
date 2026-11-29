"""Configuration and the folder layout of the data root."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml

DEFAULT_CONFIG = Path(__file__).resolve().parents[2] / "conf" / "pipeline.yaml"


@dataclass(frozen=True)
class Config:
    root: Path
    dsn: str
    publication: str
    slot: str
    source_schema: str
    capture: dict[str, Any]
    namespace: str
    maintenance: dict[str, Any]
    tables: dict[str, dict[str, Any]]

    @property
    def changelog_dir(self) -> Path:
        """Durable change log between capture and apply (a Kafka topic in production)."""
        return self.root / "changelog"

    @property
    def schemas_dir(self) -> Path:
        return self.changelog_dir / "_schemas"

    @property
    def warehouse(self) -> Path:
        return self.root / "warehouse"

    @property
    def catalog_uri(self) -> str:
        return f"sqlite:///{self.warehouse / 'catalog.db'}"

    @property
    def reports_dir(self) -> Path:
        return self.root / "reports"

    def qualified(self, table: str) -> str:
        return f"{self.source_schema}.{table}"


def load_config(path: str | Path | None = None, root: str | Path | None = None) -> Config:
    raw = yaml.safe_load(Path(path or os.environ.get("CDC_CONFIG") or DEFAULT_CONFIG).read_text())
    data_root = Path(root or os.environ.get("CDC_DATA_ROOT") or raw["data_root"]).resolve()
    src = raw["source"]
    return Config(
        root=data_root,
        dsn=os.environ.get("PG_DSN", src["dsn"]),
        publication=src["publication"],
        slot=src["slot"],
        source_schema=src["schema"],
        capture=raw["capture"],
        namespace=raw["lake"]["namespace"],
        maintenance=raw["lake"]["maintenance"],
        tables=raw["tables"],
    )
