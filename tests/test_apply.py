"""Apply logic against a real (local, file-based) Iceberg catalog. No Postgres needed."""

from __future__ import annotations

import json
from decimal import Decimal

import pytest

from cdc_lake.apply import apply_all, collapse, get_catalog, watermark
from cdc_lake.capture import schema_id, write_batch, write_schema
from cdc_lake.config import load_config
from cdc_lake.pgtypes import (
    BOOL,
    INT4,
    INT8,
    NUMERIC,
    TEXT,
    TIMESTAMPTZ,
    iceberg_type,
    numeric_precision,
    to_json_value,
)

COLS = [
    {"name": "id", "type_oid": INT8, "typmod": -1},
    {"name": "name", "type_oid": TEXT, "typmod": -1},
    {"name": "price", "type_oid": NUMERIC, "typmod": ((10 << 16) | 2) + 4},
    {"name": "active", "type_oid": BOOL, "typmod": -1},
    {"name": "updated_at", "type_oid": TIMESTAMPTZ, "typmod": -1},
]


@pytest.fixture
def cfg(tmp_path, monkeypatch):
    monkeypatch.delenv("PG_DSN", raising=False)
    c = load_config(root=tmp_path)
    object.__setattr__(c, "tables", {"products": {"primary_key": "id"}})
    return c


def ev(op, key, after=None, lsn=1, seq=0, before=None, sid=None, **extra):
    e = {
        "table": "products",
        "op": op,
        "key": {"id": key},
        "before": before,
        "after": after,
        "schema": sid,
        "source": {
            "commit_lsn": lsn,
            "lsn": "0/0",
            "seq": seq,
            "txid": lsn,
            "ts": "2025-06-01T10:00:00+00:00",
            "snapshot": False,
        },
    }
    e.update(extra)
    return e


def row(i, name="p", price="9.99", active=True):
    return {"id": i, "name": name, "price": price, "active": active, "updated_at": "2025-06-01T10:00:00+00:00"}


def publish(cfg, events, cols=COLS):
    sid = schema_id("products", cols)
    write_schema(cfg, sid, cols)
    for e in events:
        e["schema"] = sid
    write_batch(cfg, events)


def lake(cfg):
    tbl = get_catalog(cfg).load_table(f"{cfg.namespace}.products")
    return {r["id"]: r for r in tbl.scan().to_arrow().to_pylist()}, tbl


# ------------------------------------------------------------------ collapse
def test_collapse_last_change_wins_and_deletes():
    _, state = collapse(
        [
            ev("c", 1, row(1, "a")),
            ev("u", 1, row(1, "b"), seq=1),
            ev("c", 2, row(2)),
            ev("d", 2, before={"id": 2}, seq=2),
        ],
        "id",
    )
    assert state[1]["name"] == "b" and state[2] is None


def test_collapse_primary_key_change_deletes_old_key():
    _, state = collapse([ev("u", 2, row(2), before={"id": 1}, old_key={"id": 1})], "id")
    assert state[1] is None and state[2]["id"] == 2


def test_collapse_carries_unchanged_toast_forward():
    events = [
        ev("u", 1, {**row(1), "name": None}, unchanged=["name"]),
        ev("u", 1, {**row(1, price="5.00"), "name": None}, seq=1, unchanged=["name"]),
    ]
    _, state = collapse(events, "id")
    assert state[1]["__unchanged"] == ["name"]  # still to be filled from the lake, never None
    full = [ev("c", 1, row(1, "full")), ev("u", 1, {**row(1), "name": None}, seq=1, unchanged=["name"])]
    assert collapse(full, "id")[1][1]["name"] == "full"


def test_collapse_truncate_resets_state():
    truncated, state = collapse([ev("c", 1, row(1)), ev("t", None, seq=1), ev("c", 2, row(2), seq=2)], "id")
    assert truncated and list(state) == [2]


# ------------------------------------------------------------------ apply
def test_apply_merges_and_records_watermark(cfg):
    publish(cfg, [ev("r", i, row(i), lsn=10) for i in range(1, 6)])
    apply_all(cfg)
    publish(
        cfg,
        [
            ev("u", 1, row(1, "renamed", "12.50"), lsn=20),
            ev("d", 2, before={"id": 2}, lsn=20, seq=1),
            ev("c", 9, row(9, active=False), lsn=21),
        ],
    )
    out = apply_all(cfg)
    rows, tbl = lake(cfg)
    assert out["products"]["events"] == 3
    assert sorted(rows) == [1, 3, 4, 5, 9]
    assert rows[1]["name"] == "renamed" and rows[1]["price"] == Decimal("12.50")
    assert rows[9]["active"] is False and rows[9]["_cdc_op"] == "c"
    assert watermark(tbl) == 21


def test_apply_is_idempotent_and_ignores_replayed_batches(cfg):
    publish(cfg, [ev("r", 1, row(1), lsn=10), ev("u", 1, row(1, "v2"), lsn=11)])
    apply_all(cfg)
    first, _ = lake(cfg)
    assert sum(r["events"] for r in apply_all(cfg).values()) == 0
    publish(cfg, [ev("u", 1, row(1, "v2"), lsn=11)])  # replay of an already-applied transaction
    assert sum(r["events"] for r in apply_all(cfg).values()) == 0
    assert lake(cfg)[0] == first


def test_unchanged_toast_value_filled_from_lake(cfg):
    publish(cfg, [ev("r", 1, row(1, "long description"), lsn=10)])
    apply_all(cfg)
    publish(cfg, [ev("u", 1, {**row(1, price="1.00"), "name": None}, lsn=11, unchanged=["name"])])
    apply_all(cfg)
    rows, _ = lake(cfg)
    assert rows[1]["name"] == "long description" and rows[1]["price"] == Decimal("1.00")


def test_schema_evolution_adds_column(cfg):
    publish(cfg, [ev("r", 1, row(1), lsn=10)])
    apply_all(cfg)
    cols2 = COLS + [{"name": "tier", "type_oid": TEXT, "typmod": -1}]
    publish(cfg, [ev("u", 1, {**row(1), "tier": "GOLD"}, lsn=11)], cols=cols2)
    apply_all(cfg)
    rows, tbl = lake(cfg)
    assert "tier" in tbl.schema().column_names and rows[1]["tier"] == "GOLD"


def test_changes_table_keeps_full_history(cfg):
    publish(cfg, [ev("r", 1, row(1), lsn=10), ev("u", 1, row(1, "b"), lsn=11), ev("d", 1, before=row(1, "b"), lsn=12)])
    apply_all(cfg)
    ch = get_catalog(cfg).load_table(f"{cfg.namespace}.products_changes").scan().to_arrow().to_pylist()
    assert [c["op"] for c in sorted(ch, key=lambda c: c["commit_lsn"])] == ["r", "u", "d"]
    assert json.loads(ch[0]["pk"]) == {"id": 1}
    assert lake(cfg)[0] == {}


# ------------------------------------------------------------------ types
def test_type_mapping_and_values():
    assert numeric_precision(((12 << 16) | 2) + 4) == (12, 2)
    assert str(iceberg_type(NUMERIC, ((12 << 16) | 2) + 4)) == "decimal(12, 2)"
    assert str(iceberg_type(INT4)) == "int"
    assert to_json_value("t", BOOL) is True and to_json_value("true", BOOL) is True  # stream vs ::text
    assert to_json_value("12.50", NUMERIC) == "12.50"  # exact, as a string
    assert to_json_value("2025-06-01 10:00:00+00", TIMESTAMPTZ) == "2025-06-01T10:00:00+00:00"
