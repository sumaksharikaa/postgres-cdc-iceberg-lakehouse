"""Capture against a real Postgres. Skipped unless PG_DSN points at one with wal_level=logical."""

from __future__ import annotations

import json
import os

import psycopg2
import pytest

from cdc_lake.capture import capture
from cdc_lake.config import load_config

pytestmark = pytest.mark.skipif(not os.environ.get("PG_DSN"), reason="needs PG_DSN (Postgres, wal_level=logical)")


@pytest.fixture
def cfg(tmp_path, monkeypatch):
    base = os.environ["PG_DSN"]
    monkeypatch.setenv("PG_DSN", " ".join(p for p in base.split() if not p.startswith("dbname=")) + " dbname=cdc_test")
    c = load_config(root=tmp_path)
    object.__setattr__(c, "tables", {"items": {"primary_key": "id"}})
    object.__setattr__(c, "slot", "test_slot")
    object.__setattr__(c, "publication", "test_pub")
    admin = psycopg2.connect(base)
    admin.autocommit = True
    with admin.cursor() as cur:
        cur.execute(
            "SELECT pg_drop_replication_slot('test_slot') FROM pg_replication_slots WHERE slot_name='test_slot'"
        )
        cur.execute("DROP DATABASE IF EXISTS cdc_test WITH (FORCE)")
        cur.execute("CREATE DATABASE cdc_test")
    admin.close()
    conn = psycopg2.connect(c.dsn)
    with conn, conn.cursor() as cur:
        cur.execute("CREATE TABLE items (id int PRIMARY KEY, name text, qty int)")
        cur.execute("INSERT INTO items VALUES (1, 'a', 1), (2, 'b', 2)")
    conn.close()
    yield c
    admin = psycopg2.connect(base)
    admin.autocommit = True
    with admin.cursor() as cur:
        cur.execute(
            "SELECT pg_drop_replication_slot('test_slot') FROM pg_replication_slots WHERE slot_name='test_slot'"
        )
        cur.execute("DROP DATABASE IF EXISTS cdc_test WITH (FORCE)")
    admin.close()


def events(cfg):
    return [json.loads(line) for p in sorted(cfg.changelog_dir.glob("*.jsonl")) for line in p.read_text().splitlines()]


def test_snapshot_then_stream_in_commit_order(cfg):
    first = capture(cfg, idle_seconds=1)
    assert first["snapshot"]["rows"] == {"items": 2}

    conn = psycopg2.connect(cfg.dsn)
    with conn, conn.cursor() as cur:
        cur.execute("INSERT INTO items VALUES (3, 'c', 3)")
        cur.execute("UPDATE items SET qty = 10 WHERE id = 1")
    with conn, conn.cursor() as cur:
        cur.execute("DELETE FROM items WHERE id = 2")
    cur = conn.cursor()
    cur.execute("INSERT INTO items VALUES (99, 'never', 0)")
    conn.rollback()
    conn.close()

    second = capture(cfg, idle_seconds=1)
    assert "snapshot" not in second  # the slot exists: resume, don't re-snapshot
    evs = events(cfg)
    streamed = [e for e in evs if not e["source"]["snapshot"]]
    assert [(e["op"], e["key"]["id"]) for e in streamed] == [("c", 3), ("u", 1), ("d", 2)]
    assert streamed[1]["after"]["qty"] == 10
    assert all(e["key"]["id"] != 99 for e in evs)  # rolled back
    lsns = [e["source"]["commit_lsn"] for e in streamed]
    assert lsns == sorted(lsns) and lsns[0] == lsns[1] < lsns[2]  # one transaction, then the next

    third = capture(cfg, idle_seconds=1)  # nothing new: the slot doesn't re-send confirmed changes
    assert third["stream"]["events"] == 0
