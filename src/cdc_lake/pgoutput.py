"""Decoder for PostgreSQL's built-in logical replication output plugin, pgoutput (protocol v1).

Each replication message is one of:
  B  Begin      final_lsn, commit_ts, xid
  R  Relation   table oid, schema, name, replica identity, columns (name, type oid, key flag)
  I  Insert     oid, new tuple
  U  Update     oid, [old key or full old tuple], new tuple
  D  Delete     oid, old key or full old tuple
  T  Truncate   oids
  C  Commit     commit_lsn, end_lsn, commit_ts
Tuples carry each column as text, null, or "unchanged TOAST" (not sent because it didn't change).

Reference: https://www.postgresql.org/docs/16/protocol-logicalrep-message-formats.html
"""

from __future__ import annotations

import struct
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any

PG_EPOCH = datetime(2000, 1, 1, tzinfo=UTC)
UNCHANGED_TOAST = object()  # sentinel: the value exists but wasn't re-sent


@dataclass
class Column:
    name: str
    type_oid: int
    is_key: bool
    typmod: int = -1


@dataclass
class Relation:
    oid: int
    schema: str
    name: str
    replica_identity: str  # d = primary key, f = full row, n = nothing, i = index
    columns: list[Column]

    @property
    def key_columns(self) -> list[str]:
        return [c.name for c in self.columns if c.is_key]


@dataclass
class Begin:
    final_lsn: int
    commit_ts: datetime
    xid: int


@dataclass
class Commit:
    commit_lsn: int
    end_lsn: int
    commit_ts: datetime


@dataclass
class Change:
    op: str  # c (insert), u (update), d (delete)
    relation_oid: int
    new: list[Any] | None = None
    old: list[Any] | None = None
    old_is_key_only: bool = False


@dataclass
class Truncate:
    relation_oids: list[int] = field(default_factory=list)


class Reader:
    def __init__(self, buf: bytes):
        self.buf = buf
        self.pos = 0

    def take(self, n: int) -> bytes:
        out = self.buf[self.pos : self.pos + n]
        if len(out) != n:
            raise ValueError("truncated pgoutput message")
        self.pos += n
        return out

    def u8(self) -> int:
        return self.take(1)[0]

    def i16(self) -> int:
        return struct.unpack(">h", self.take(2))[0]

    def i32(self) -> int:
        return struct.unpack(">i", self.take(4))[0]

    def u32(self) -> int:
        return struct.unpack(">I", self.take(4))[0]

    def i64(self) -> int:
        return struct.unpack(">q", self.take(8))[0]

    def cstr(self) -> str:
        end = self.buf.index(b"\x00", self.pos)
        s = self.buf[self.pos : end].decode()
        self.pos = end + 1
        return s

    def ts(self) -> datetime:
        return PG_EPOCH + timedelta(microseconds=self.i64())

    def tuple(self) -> list[Any]:
        values: list[Any] = []
        for _ in range(self.i16()):
            kind = chr(self.u8())
            if kind == "n":
                values.append(None)
            elif kind == "u":
                values.append(UNCHANGED_TOAST)
            elif kind in ("t", "b"):
                data = self.take(self.i32())
                values.append(data.decode() if kind == "t" else data)
            else:
                raise ValueError(f"unknown tuple column kind {kind!r}")
        return values


def decode(payload: bytes) -> Begin | Commit | Relation | Change | Truncate | None:
    """Decode one pgoutput message. Returns None for message types the pipeline ignores
    (Origin, Type, logical decoding messages)."""
    r = Reader(bytes(payload))
    tag = chr(r.u8())
    if tag == "B":
        return Begin(final_lsn=r.i64(), commit_ts=r.ts(), xid=r.u32())
    if tag == "C":
        r.u8()  # flags, unused
        return Commit(commit_lsn=r.i64(), end_lsn=r.i64(), commit_ts=r.ts())
    if tag == "R":
        oid, schema, name, ident = r.u32(), r.cstr(), r.cstr(), chr(r.u8())
        cols = []
        for _ in range(r.i16()):
            flags = r.u8()
            cname = r.cstr()
            type_oid = r.u32()
            typmod = r.i32()
            cols.append(Column(cname, type_oid, bool(flags & 1), typmod))
        return Relation(oid, schema, name, ident, cols)
    if tag == "I":
        oid = r.u32()
        if chr(r.u8()) != "N":
            raise ValueError("insert without new tuple")
        return Change("c", oid, new=r.tuple())
    if tag == "U":
        oid = r.u32()
        old, key_only = None, False
        marker = chr(r.u8())
        if marker in ("K", "O"):
            key_only = marker == "K"
            old = r.tuple()
            marker = chr(r.u8())
        if marker != "N":
            raise ValueError("update without new tuple")
        return Change("u", oid, new=r.tuple(), old=old, old_is_key_only=key_only)
    if tag == "D":
        oid = r.u32()
        marker = chr(r.u8())
        return Change("d", oid, old=r.tuple(), old_is_key_only=marker == "K")
    if tag == "T":
        n = r.i32()
        r.u8()  # options
        return Truncate([r.u32() for _ in range(n)])
    return None


def format_lsn(lsn: int) -> str:
    return f"{lsn >> 32:X}/{lsn & 0xFFFFFFFF:X}"


def parse_lsn(text: str) -> int:
    hi, lo = text.split("/")
    return (int(hi, 16) << 32) | int(lo, 16)
