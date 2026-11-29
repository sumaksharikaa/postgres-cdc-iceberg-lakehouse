"""Row-level reconciliation between the Postgres source and the Iceberg lake.

Both sides are normalized to the same Python values (via the Iceberg column types), then
compared key by key. Fingerprints (a hash over all normalized rows) let a later check prove
that time travel to an old snapshot returns exactly what the source held at that moment.
"""

from __future__ import annotations

import hashlib
import json
from datetime import UTC, datetime
from typing import Any

from pyiceberg.table import Table

from cdc_lake.apply import META_COLUMNS, get_catalog
from cdc_lake.capture import connect, table_columns
from cdc_lake.config import Config
from cdc_lake.pgtypes import from_json_value, to_json_value

META = {n for n, _ in META_COLUMNS}


def source_rows(cfg: Config, table: str, tbl: Table) -> dict[Any, dict[str, Any]]:
    pk = cfg.tables[table]["primary_key"]
    types = {f.name: f.field_type for f in tbl.schema().fields}
    conn = connect(cfg)
    with conn.cursor() as cur:
        cols = table_columns(cur, cfg.source_schema, table)
        cur.execute(
            f"SELECT {', '.join(chr(34) + c['name'] + chr(34) + '::text' for c in cols)} FROM {cfg.qualified(table)}"
        )
        rows = {}
        for raw in cur.fetchall():
            r = {
                c["name"]: from_json_value(to_json_value(v, c["type_oid"]), types[c["name"]])
                for c, v in zip(cols, raw, strict=True)
                if c["name"] in types
            }
            rows[r[pk]] = r
    conn.close()
    return rows


def lake_rows(
    cfg: Config, table: str, tbl: Table, snapshot_id: int | None = None, columns: list[str] | None = None
) -> dict[Any, dict[str, Any]]:
    pk = cfg.tables[table]["primary_key"]
    data = tbl.scan(snapshot_id=snapshot_id).to_arrow().to_pylist()
    keep = columns or [f.name for f in tbl.schema().fields if f.name not in META]
    return {r[pk]: {k: r.get(k) for k in keep} for r in data}


def fingerprint(rows: dict[Any, dict[str, Any]], columns: list[str] | None = None) -> str:
    h = hashlib.sha256()
    for key in sorted(rows):
        r = rows[key]
        cols = columns or sorted(r)
        h.update(json.dumps([str(r.get(c)) for c in cols]).encode())
    return h.hexdigest()


def compare(src: dict[Any, dict[str, Any]], lake: dict[Any, dict[str, Any]]) -> dict[str, Any]:
    missing = sorted(set(src) - set(lake))
    extra = sorted(set(lake) - set(src))
    mismatched = sorted(k for k in set(src) & set(lake) if src[k] != {c: lake[k].get(c) for c in src[k]})
    return {
        "source_rows": len(src),
        "lake_rows": len(lake),
        "missing_in_lake": len(missing),
        "extra_in_lake": len(extra),
        "mismatched": len(mismatched),
        "sample": {"missing": missing[:5], "extra": extra[:5], "mismatched": mismatched[:5]},
        "ok": not (missing or extra or mismatched),
    }


def reconcile(cfg: Config) -> dict[str, Any]:
    cat = get_catalog(cfg)
    tables = {}
    for table in cfg.tables:
        tbl = cat.load_table(f"{cfg.namespace}.{table}")
        src = source_rows(cfg, table, tbl)
        result = compare(src, lake_rows(cfg, table, tbl))
        result["source_fingerprint"] = fingerprint(src)
        result["snapshot_id"] = tbl.current_snapshot().snapshot_id if tbl.current_snapshot() else None
        result["columns"] = sorted(next(iter(src.values())).keys()) if src else []
        tables[table] = result
    report = {
        "checked_at": datetime.now(UTC).isoformat(),
        "passed": all(t["ok"] for t in tables.values()),
        "tables": tables,
    }
    cfg.reports_dir.mkdir(parents=True, exist_ok=True)
    path = cfg.reports_dir / f"reconciliation_{datetime.now(UTC):%Y%m%dT%H%M%S%f}.json"
    path.write_text(json.dumps(report, indent=2, default=str))
    report["path"] = str(path)
    return report
