"""Change data capture from Postgres into a durable change log.

1. Snapshot: create a logical replication slot with EXPORT_SNAPSHOT, then copy every table
   inside that exact snapshot (REPEATABLE READ + SET TRANSACTION SNAPSHOT). The copy and the
   stream meet at the slot's consistent point, so no change is missed or seen twice.
2. Stream: read pgoutput from the slot, group messages into transactions, and write whole
   transactions to change-log files. Only after a file is safely on disk is the slot told it
   may discard that WAL (flush feedback). A crash replays from the last flushed position, and
   the apply side ignores anything it has already committed.

Events use a Debezium-style envelope (op / before / after / source), so the apply side would
work unchanged on events from Debezium + Kafka.
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import select
import time
from dataclasses import dataclass, field
from typing import Any

import psycopg2
import psycopg2.extras

from cdc_lake.config import Config
from cdc_lake.pgoutput import UNCHANGED_TOAST, Begin, Change, Commit, Relation, Truncate, decode, format_lsn
from cdc_lake.pgtypes import to_json_value

log = logging.getLogger("cdc_lake.capture")


def connect(cfg: Config, replication: bool = False):
    kwargs: dict[str, Any] = {"options": "-c TimeZone=UTC"}
    if replication:
        kwargs["connection_factory"] = psycopg2.extras.LogicalReplicationConnection
    return psycopg2.connect(cfg.dsn, **kwargs)


# ------------------------------------------------------------------ change log
def schema_id(table: str, columns: list[dict[str, Any]]) -> str:
    body = json.dumps([[c["name"], c["type_oid"], c["typmod"]] for c in columns])
    return f"{table}-{hashlib.sha1(body.encode()).hexdigest()[:12]}"


def write_schema(cfg: Config, sid: str, columns: list[dict[str, Any]]) -> None:
    cfg.schemas_dir.mkdir(parents=True, exist_ok=True)
    path = cfg.schemas_dir / f"{sid}.json"
    if not path.exists():
        path.write_text(json.dumps(columns, indent=1))


def write_batch(cfg: Config, events: list[dict[str, Any]], suffix: str = "") -> str:
    """Atomically publish a batch file. Named by its first and last commit LSN, so a plain
    sort gives commit order."""
    cfg.changelog_dir.mkdir(parents=True, exist_ok=True)
    first, last = events[0]["source"]["commit_lsn"], events[-1]["source"]["commit_lsn"]
    name = f"{first:016X}-{last:016X}{suffix}.jsonl"
    tmp = cfg.changelog_dir / f".{name}.tmp"
    with open(tmp, "w") as fh:
        for e in events:
            fh.write(json.dumps(e, separators=(",", ":")) + "\n")
        fh.flush()
        os.fsync(fh.fileno())
    tmp.rename(cfg.changelog_dir / name)
    return name


# ------------------------------------------------------------------ source setup
def ensure_publication(cfg: Config) -> None:
    conn = connect(cfg)
    conn.autocommit = True
    with conn.cursor() as cur:
        cur.execute("SELECT 1 FROM pg_publication WHERE pubname = %s", (cfg.publication,))
        tables = ", ".join(cfg.qualified(t) for t in cfg.tables)
        if cur.fetchone():
            cur.execute(f"ALTER PUBLICATION {cfg.publication} SET TABLE {tables}")
        else:
            cur.execute(f"CREATE PUBLICATION {cfg.publication} FOR TABLE {tables}")
    conn.close()


def slot_exists(cfg: Config) -> bool:
    conn = connect(cfg)
    with conn.cursor() as cur:
        cur.execute("SELECT 1 FROM pg_replication_slots WHERE slot_name = %s", (cfg.slot,))
        found = cur.fetchone() is not None
    conn.close()
    return found


def table_columns(cur, schema: str, table: str) -> list[dict[str, Any]]:
    cur.execute(
        """
        SELECT a.attname, a.atttypid::int, a.atttypmod
        FROM pg_attribute a
        JOIN pg_class c ON c.oid = a.attrelid
        JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = %s AND c.relname = %s AND a.attnum > 0 AND NOT a.attisdropped
        ORDER BY a.attnum
        """,
        (schema, table),
    )
    return [{"name": n, "type_oid": t, "typmod": m} for n, t, m in cur.fetchall()]


# ------------------------------------------------------------------ snapshot
def initial_snapshot(cfg: Config) -> dict[str, Any]:
    """Create the slot and copy all tables at its consistent point."""
    ensure_publication(cfg)
    repl = connect(cfg, replication=True)
    rcur = repl.cursor()
    rcur.execute(f"CREATE_REPLICATION_SLOT {cfg.slot} LOGICAL pgoutput EXPORT_SNAPSHOT")
    _, consistent_point, snapshot_name, _ = rcur.fetchone()
    lsn = int(consistent_point.split("/")[0], 16) << 32 | int(consistent_point.split("/")[1], 16)

    conn = connect(cfg)
    events: list[dict[str, Any]] = []
    counts = {}
    with conn.cursor() as cur:
        cur.execute("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
        cur.execute("SET TRANSACTION SNAPSHOT %s", (snapshot_name,))
        for table, tcfg in cfg.tables.items():
            cols = table_columns(cur, cfg.source_schema, table)
            sid = schema_id(table, cols)
            write_schema(cfg, sid, cols)
            # Read everything as text, exactly as pgoutput sends it, so snapshot rows and
            # streamed rows go through one conversion path.
            select_list = ", ".join(f'"{c["name"]}"::text' for c in cols)
            cur.execute(f"SELECT {select_list} FROM {cfg.qualified(table)} ORDER BY {tcfg['primary_key']}")
            n = 0
            for row in cur:
                after = {c["name"]: to_json_value(v, c["type_oid"]) for c, v in zip(cols, row, strict=True)}
                events.append(_event(table, "r", tcfg, None, after, sid, lsn, len(events), 0, None, snapshot=True))
                n += 1
            counts[table] = n
        cur.execute("COMMIT")
    conn.close()
    repl.close()  # the exported snapshot is only valid while this session is idle and open
    if events:
        write_batch(cfg, events, suffix="-snapshot")
    return {"slot": cfg.slot, "consistent_point": consistent_point, "rows": counts}


def _event(table, op, tcfg, before, after, sid, commit_lsn, seq, txid, ts, snapshot=False, unchanged=None):
    pk = tcfg["primary_key"]
    image = after if after is not None else before
    e = {
        "table": table,
        "op": op,
        "key": {pk: image[pk]},
        "before": before,
        "after": after,
        "schema": sid,
        "source": {
            "commit_lsn": commit_lsn,
            "lsn": format_lsn(commit_lsn),
            "seq": seq,
            "txid": txid,
            "ts": ts,
            "snapshot": snapshot,
        },
    }
    if unchanged:
        e["unchanged"] = unchanged
    if before is not None and after is not None and before.get(pk) is not None and before[pk] != after[pk]:
        e["old_key"] = {pk: before[pk]}
    return e


# ------------------------------------------------------------------ stream
@dataclass
class _Txn:
    xid: int = 0
    events: list[dict[str, Any]] = field(default_factory=list)


class Streamer:
    def __init__(self, cfg: Config):
        self.cfg = cfg
        self.relations: dict[int, tuple[str, list[dict[str, Any]], str]] = {}
        self.txn: _Txn | None = None
        self.pending: list[dict[str, Any]] = []
        self.pending_end_lsn = 0
        self.stats = {"transactions": 0, "events": 0, "files": 0}

    def _relation(self, rel: Relation) -> None:
        cols = [{"name": c.name, "type_oid": c.type_oid, "typmod": c.typmod} for c in rel.columns]
        sid = schema_id(rel.name, cols)
        write_schema(self.cfg, sid, cols)
        self.relations[rel.oid] = (rel.name, cols, sid)

    def _image(self, values, cols) -> tuple[dict[str, Any], list[str]]:
        image, unchanged = {}, []
        for c, v in zip(cols, values, strict=True):
            if v is UNCHANGED_TOAST:
                unchanged.append(c["name"])
                image[c["name"]] = None
            else:
                image[c["name"]] = to_json_value(v, c["type_oid"])
        return image, unchanged

    def handle(self, msg) -> None:
        if isinstance(msg, Relation):
            self._relation(msg)
        elif isinstance(msg, Begin):
            self.txn = _Txn(xid=msg.xid)
        elif isinstance(msg, Change) and self.txn is not None:
            table, cols, sid = self.relations[msg.relation_oid]
            if table not in self.cfg.tables:
                return
            tcfg = self.cfg.tables[table]
            before = after = None
            unchanged: list[str] = []
            if msg.old is not None:
                before, _ = self._image(msg.old, cols)
            if msg.new is not None:
                after, unchanged = self._image(msg.new, cols)
                # With REPLICA IDENTITY FULL the old row has the value an unchanged TOAST
                # column didn't re-send; otherwise apply fills it from the lake.
                if before is not None and not msg.old_is_key_only:
                    for name in list(unchanged):
                        after[name] = before[name]
                        unchanged.remove(name)
            self.txn.events.append(
                (table, msg.op, tcfg, before, after, sid, unchanged)  # finalized at commit
            )
        elif isinstance(msg, Truncate) and self.txn is not None:
            for oid in msg.relation_oids:
                table, _, sid = self.relations[oid]
                if table in self.cfg.tables:
                    self.txn.events.append((table, "t", None, None, None, sid, []))
        elif isinstance(msg, Commit) and self.txn is not None:
            for seq, (table, op, tcfg, before, after, sid, unchanged) in enumerate(self.txn.events):
                if op == "t":
                    self.pending.append(
                        {
                            "table": table,
                            "op": "t",
                            "key": None,
                            "before": None,
                            "after": None,
                            "schema": sid,
                            "source": {
                                "commit_lsn": msg.commit_lsn,
                                "lsn": format_lsn(msg.commit_lsn),
                                "seq": seq,
                                "txid": self.txn.xid,
                                "ts": msg.commit_ts.isoformat(),
                                "snapshot": False,
                            },
                        }
                    )
                else:
                    self.pending.append(
                        _event(
                            table,
                            op,
                            tcfg,
                            before,
                            after,
                            sid,
                            msg.commit_lsn,
                            seq,
                            self.txn.xid,
                            msg.commit_ts.isoformat(),
                            unchanged=unchanged,
                        )
                    )
            if self.txn.events:
                self.stats["transactions"] += 1
                self.stats["events"] += len(self.txn.events)
            self.pending_end_lsn = msg.end_lsn
            self.txn = None

    def flush(self) -> int | None:
        """Write pending whole transactions; return the LSN the slot may confirm."""
        if self.pending:
            write_batch(self.cfg, self.pending)
            self.stats["files"] += 1
            self.pending = []
        return self.pending_end_lsn or None


def stream_changes(cfg: Config, idle_seconds: float | None = None, max_seconds: float | None = None) -> dict:
    """Stream from the slot until it has been idle for idle_seconds (None = run forever)."""
    idle_seconds = cfg.capture["idle_seconds"] if idle_seconds is None else idle_seconds
    max_events = cfg.capture["max_batch_events"]
    repl = connect(cfg, replication=True)
    cur = repl.cursor()
    cur.start_replication(
        slot_name=cfg.slot, decode=False, options={"proto_version": "1", "publication_names": cfg.publication}
    )
    s = Streamer(cfg)
    started = last_msg = time.monotonic()
    while True:
        msg = cur.read_message()
        if msg is not None:
            last_msg = time.monotonic()
            s.handle(decode(msg.payload))
            if len(s.pending) >= max_events and s.txn is None:
                lsn = s.flush()
                cur.send_feedback(flush_lsn=lsn)
            continue
        if s.txn is None and s.pending:
            cur.send_feedback(flush_lsn=s.flush())
        now = time.monotonic()
        if idle_seconds and now - last_msg >= idle_seconds and s.txn is None:
            break
        if max_seconds and now - started >= max_seconds and s.txn is None:
            break
        select.select([cur], [], [], 0.5)
        if s.pending_end_lsn and not s.pending:
            cur.send_feedback(flush_lsn=s.pending_end_lsn)  # keepalive: everything up to here is on disk
    lsn = s.flush()
    if lsn:
        cur.send_feedback(flush_lsn=lsn, force=True)
    repl.close()
    return s.stats


def capture(cfg: Config, idle_seconds: float | None = None) -> dict:
    """Snapshot on first run, then stream."""
    out: dict[str, Any] = {}
    if not slot_exists(cfg):
        out["snapshot"] = initial_snapshot(cfg)
    else:
        ensure_publication(cfg)
    out["stream"] = stream_changes(cfg, idle_seconds)
    return out
