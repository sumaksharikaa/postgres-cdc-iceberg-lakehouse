"""Apply change-log events to Iceberg tables.

For each table, one micro-batch becomes ONE Iceberg transaction:
  1. take events committed after the table's watermark (the source commit LSN stored in the
     table's own snapshot metadata, so data and position commit together, atomically),
  2. collapse them to the final state per primary key (last change wins, in commit order),
  3. delete every touched key and append the surviving rows (copy-on-write MERGE).
Re-running a batch is a no-op, so a crash anywhere is safe to retry.

Each table also gets an append-only <table>_changes history (every event, before and after),
which is what point-in-time and SCD2 queries are built on.
"""

from __future__ import annotations

import json
import logging
from collections.abc import Iterator
from datetime import datetime
from pathlib import Path
from typing import Any

import pyarrow as pa
from pyiceberg.catalog import Catalog
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.exceptions import NoSuchTableError
from pyiceberg.expressions import AlwaysTrue, In
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.table import Table
from pyiceberg.transforms import DayTransform, IdentityTransform, MonthTransform
from pyiceberg.types import (
    BooleanType,
    IntegerType,
    LongType,
    NestedField,
    StringType,
    TimestamptzType,
)

from cdc_lake.config import Config
from cdc_lake.pgtypes import from_json_value, iceberg_type

log = logging.getLogger("cdc_lake.apply")

WATERMARK = "cdc.commit_lsn"
META_COLUMNS = [("_cdc_op", StringType()), ("_cdc_commit_lsn", LongType()), ("_cdc_commit_ts", TimestamptzType())]
CHANGES_SCHEMA = Schema(
    NestedField(1, "op", StringType(), required=True),
    NestedField(2, "commit_lsn", LongType(), required=True),
    NestedField(3, "seq", IntegerType(), required=True),
    NestedField(4, "txid", LongType()),
    NestedField(5, "commit_ts", TimestamptzType()),
    NestedField(6, "is_snapshot", BooleanType()),
    NestedField(7, "pk", StringType()),
    NestedField(8, "before_json", StringType()),
    NestedField(9, "after_json", StringType()),
)
TRANSFORMS = {"day": DayTransform, "month": MonthTransform, "identity": IdentityTransform}


def get_catalog(cfg: Config) -> Catalog:
    cfg.warehouse.mkdir(parents=True, exist_ok=True)
    cat = SqlCatalog("lake", uri=cfg.catalog_uri, warehouse=f"file://{cfg.warehouse}")
    if (cfg.namespace,) not in cat.list_namespaces():
        cat.create_namespace(cfg.namespace)
    return cat


def load_columns(cfg: Config, sid: str) -> list[dict[str, Any]]:
    return json.loads((cfg.schemas_dir / f"{sid}.json").read_text())


# ------------------------------------------------------------------ tables
def _create(cat: Catalog, cfg: Config, table: str, cols: list[dict[str, Any]]) -> Table:
    pk = cfg.tables[table]["primary_key"]
    fields = [
        NestedField(i, c["name"], iceberg_type(c["type_oid"], c["typmod"]), required=c["name"] == pk)
        for i, c in enumerate(cols, start=1)
    ]
    fields += [NestedField(len(fields) + j, n, t) for j, (n, t) in enumerate(META_COLUMNS, start=1)]
    pk_id = next(f.field_id for f in fields if f.name == pk)
    schema = Schema(*fields, identifier_field_ids=[pk_id])
    spec = PartitionSpec()
    part = cfg.tables[table].get("partition")
    if part:
        src = next(f.field_id for f in fields if f.name == part["column"])
        spec = PartitionSpec(
            PartitionField(src, 1000, TRANSFORMS[part["transform"]](), f"{part['column']}_{part['transform']}")
        )
    return cat.create_table(
        f"{cfg.namespace}.{table}",
        schema=schema,
        partition_spec=spec,
        properties={"format-version": "2", "write.parquet.compression-codec": "zstd"},
    )


def ensure_table(cat: Catalog, cfg: Config, table: str, cols: list[dict[str, Any]]) -> Table:
    """Create the table, or evolve it when the source added columns. Dropped source columns
    stay in Iceberg (history keeps them) and are simply null from then on."""
    try:
        tbl = cat.load_table(f"{cfg.namespace}.{table}")
    except NoSuchTableError:
        return _create(cat, cfg, table, cols)
    existing = {f.name for f in tbl.schema().fields}
    new = [c for c in cols if c["name"] not in existing]
    if new:
        with tbl.update_schema() as upd:
            for c in new:
                upd.add_column(c["name"], iceberg_type(c["type_oid"], c["typmod"]))
        log.info("%s: added columns %s", table, [c["name"] for c in new])
        tbl = cat.load_table(f"{cfg.namespace}.{table}")
    return tbl


def ensure_changes_table(cat: Catalog, cfg: Config, table: str) -> Table:
    name = f"{cfg.namespace}.{table}_changes"
    try:
        return cat.load_table(name)
    except NoSuchTableError:
        return cat.create_table(name, schema=CHANGES_SCHEMA, properties={"format-version": "2"})


def watermark(tbl: Table) -> int:
    """Source commit LSN of the last applied batch, from the newest snapshot that recorded one."""
    snap = tbl.current_snapshot()
    while snap is not None:
        props = snap.summary.additional_properties if snap.summary else {}
        if WATERMARK in props:
            return int(props[WATERMARK])
        snap = tbl.snapshot_by_id(snap.parent_snapshot_id) if snap.parent_snapshot_id else None
    return -1


# ------------------------------------------------------------------ change log
def changelog_files(cfg: Config, after_lsn: int = -1) -> list[Path]:
    if not cfg.changelog_dir.exists():
        return []
    files = []
    for p in sorted(cfg.changelog_dir.glob("*.jsonl")):
        last = int(p.name.split("-")[1].split(".")[0], 16)
        if last > after_lsn:
            files.append(p)
    return files


def read_events(files: list[Path]) -> Iterator[dict[str, Any]]:
    for p in files:
        with open(p) as fh:
            for line in fh:
                yield json.loads(line)


# ------------------------------------------------------------------ merge
def collapse(events: list[dict[str, Any]], pk: str) -> tuple[bool, dict[Any, dict[str, Any] | None]]:
    """Final state per key, in commit order. None = deleted. Returns (truncated, state)."""
    truncated = False
    state: dict[Any, dict[str, Any] | None] = {}
    for e in events:
        src = e["source"]
        if e["op"] == "t":
            truncated, state = True, {}
            continue
        if "old_key" in e:  # primary key changed: the old key is gone
            state[e["old_key"][pk]] = None
        key = e["key"][pk]
        if e["op"] == "d":
            state[key] = None
            continue
        row = dict(e["after"])
        missing = list(e.get("unchanged", []))
        prior = state.get(key)
        if missing and prior:  # an earlier change in this batch may already hold the value
            prior_missing = set(prior.get("__unchanged", []))
            for col in list(missing):
                if col not in prior_missing:
                    row[col] = prior[col]
                    missing.remove(col)
        if missing:
            row["__unchanged"] = missing
        row["_cdc_op"] = e["op"]
        row["_cdc_commit_lsn"] = src["commit_lsn"]
        row["_cdc_commit_ts"] = src["ts"]
        state[key] = row
    return truncated, state


def _fill_unchanged(tbl: Table, pk: str, rows: list[dict[str, Any]]) -> None:
    """TOAST columns that didn't change aren't re-sent; take them from the current lake row."""
    need = [r for r in rows if r.get("__unchanged")]
    if need:
        current = {r[pk]: r for r in tbl.scan(row_filter=In(pk, [r[pk] for r in need])).to_arrow().to_pylist()}
        for r in need:
            for col in r.pop("__unchanged"):
                r[col] = current.get(r[pk], {}).get(col)


def to_arrow(tbl: Table, rows: list[dict[str, Any]]) -> pa.Table:
    schema = tbl.schema()
    converted = []
    for r in rows:
        converted.append({f.name: from_json_value(r.get(f.name), f.field_type) for f in schema.fields})
    return pa.Table.from_pylist(converted, schema=schema.as_arrow())


def apply_table(cat: Catalog, cfg: Config, table: str, events: list[dict[str, Any]]) -> dict[str, Any]:
    pk = cfg.tables[table]["primary_key"]
    for sid in dict.fromkeys(e["schema"] for e in events):
        tbl = ensure_table(cat, cfg, table, load_columns(cfg, sid))
    wm = watermark(tbl)
    todo = [e for e in events if e["source"]["commit_lsn"] > wm]
    if not todo:
        return {"events": 0, "watermark": wm}
    truncated, state = collapse(todo, pk)
    upserts = [r for r in state.values() if r is not None]
    _fill_unchanged(tbl, pk, upserts)
    new_wm = todo[-1]["source"]["commit_lsn"]
    props = {WATERMARK: str(new_wm), "cdc.events": str(len(todo))}
    with tbl.transaction() as tx:
        if truncated:
            tx.delete(AlwaysTrue(), snapshot_properties=props if not upserts else {})
        elif state and tbl.current_snapshot() is not None:
            tx.delete(In(pk, list(state)), snapshot_properties=props if not upserts else {})
        if upserts:
            tx.append(to_arrow(tbl, upserts), snapshot_properties=props)
    _append_changes(cat, cfg, table, todo)
    deletes = sum(1 for r in state.values() if r is None)
    return {
        "events": len(todo),
        "upserts": len(upserts),
        "deletes": deletes,
        "truncated": truncated,
        "watermark": new_wm,
    }


def _append_changes(cat: Catalog, cfg: Config, table: str, events: list[dict[str, Any]]) -> None:
    ch = ensure_changes_table(cat, cfg, table)
    wm = watermark(ch)
    rows = [
        {
            "op": e["op"],
            "commit_lsn": e["source"]["commit_lsn"],
            "seq": e["source"]["seq"],
            "txid": e["source"]["txid"],
            "commit_ts": datetime.fromisoformat(e["source"]["ts"]) if e["source"]["ts"] else None,
            "is_snapshot": e["source"]["snapshot"],
            "pk": json.dumps(e["key"]) if e["key"] else None,
            "before_json": json.dumps(e["before"]) if e["before"] is not None else None,
            "after_json": json.dumps(e["after"]) if e["after"] is not None else None,
        }
        for e in events
        if e["source"]["commit_lsn"] > wm
    ]
    if rows:
        ch.append(
            pa.Table.from_pylist(rows, schema=CHANGES_SCHEMA.as_arrow()),
            snapshot_properties={WATERMARK: str(events[-1]["source"]["commit_lsn"])},
        )


def apply_all(cfg: Config) -> dict[str, Any]:
    cat = get_catalog(cfg)
    by_table: dict[str, list[dict[str, Any]]] = {t: [] for t in cfg.tables}
    low = min((_safe_wm(cat, cfg, t) for t in cfg.tables), default=-1)
    for e in read_events(changelog_files(cfg, low)):
        if e["table"] in by_table:
            by_table[e["table"]].append(e)
    return {t: apply_table(cat, cfg, t, evs) for t, evs in by_table.items() if evs}


def _safe_wm(cat: Catalog, cfg: Config, table: str) -> int:
    try:
        return min(
            watermark(cat.load_table(f"{cfg.namespace}.{table}")),
            watermark(cat.load_table(f"{cfg.namespace}.{table}_changes")),
        )
    except NoSuchTableError:
        return -1
