"""Iceberg table maintenance: small-file compaction and snapshot expiry.

Frequent CDC commits leave many small files and a long snapshot history. Compaction rewrites
a table's live rows into fewer files; expiry drops old snapshots (and with them, time travel
to those points) so metadata and storage don't grow forever. Both keep the CDC watermark.
"""

from __future__ import annotations

from typing import Any

from pyiceberg.table import Table

from cdc_lake.apply import WATERMARK, get_catalog, watermark
from cdc_lake.config import Config


def data_file_count(tbl: Table) -> int:
    return tbl.inspect.files().num_rows if tbl.current_snapshot() else 0


def compact(tbl: Table, threshold: int) -> dict[str, Any]:
    before = data_file_count(tbl)
    if before <= threshold:
        return {"files_before": before, "compacted": False}
    rows = tbl.scan().to_arrow()
    tbl.overwrite(rows, snapshot_properties={WATERMARK: str(watermark(tbl)), "cdc.maintenance": "compaction"})
    return {"files_before": before, "files_after": data_file_count(tbl), "compacted": True}


def expire(tbl: Table, keep_last: int) -> int:
    snaps = sorted(tbl.snapshots(), key=lambda s: s.timestamp_ms)
    old = [s.snapshot_id for s in snaps[:-keep_last]] if len(snaps) > keep_last else []
    current = tbl.current_snapshot()
    old = [sid for sid in old if current is None or sid != current.snapshot_id]
    if old:
        tbl.maintenance.expire_snapshots().by_ids(old).commit()
    return len(old)


def maintain(cfg: Config, keep_last: int | None = None, threshold: int | None = None) -> dict[str, Any]:
    keep_last = keep_last or cfg.maintenance["keep_last_snapshots"]
    threshold = threshold if threshold is not None else cfg.maintenance["compact_when_files_exceed"]
    cat = get_catalog(cfg)
    out = {}
    for _, name in cat.list_tables(cfg.namespace):
        tbl = cat.load_table(f"{cfg.namespace}.{name}")
        result = compact(tbl, threshold)
        tbl = cat.load_table(f"{cfg.namespace}.{name}")
        result["snapshots_expired"] = expire(tbl, keep_last)
        result["watermark_kept"] = watermark(cat.load_table(f"{cfg.namespace}.{name}"))
        out[name] = result
    return out
