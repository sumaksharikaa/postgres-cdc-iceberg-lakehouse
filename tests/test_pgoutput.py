from __future__ import annotations

import struct
from datetime import UTC, datetime

from cdc_lake.pgoutput import (
    UNCHANGED_TOAST,
    Begin,
    Change,
    Commit,
    Relation,
    Truncate,
    decode,
    format_lsn,
    parse_lsn,
)


def cstr(s: str) -> bytes:
    return s.encode() + b"\x00"


def tuple_data(*values) -> bytes:
    out = struct.pack(">h", len(values))
    for v in values:
        if v is None:
            out += b"n"
        elif v is UNCHANGED_TOAST:
            out += b"u"
        else:
            data = v.encode()
            out += b"t" + struct.pack(">i", len(data)) + data
    return out


def test_begin_and_commit():
    ts = 1_000_000  # microseconds after 2000-01-01
    b = decode(b"B" + struct.pack(">qqI", 0x1A2B3C, ts, 42))
    assert isinstance(b, Begin) and b.final_lsn == 0x1A2B3C and b.xid == 42
    assert b.commit_ts == datetime(2000, 1, 1, 0, 0, 1, tzinfo=UTC)
    c = decode(b"C" + b"\x00" + struct.pack(">qqq", 100, 120, ts))
    assert isinstance(c, Commit) and (c.commit_lsn, c.end_lsn) == (100, 120)


def test_relation_with_numeric_typmod():
    numeric_10_2 = ((10 << 16) | 2) + 4
    body = struct.pack(">I", 16384) + cstr("public") + cstr("products") + b"d" + struct.pack(">h", 2)
    body += b"\x01" + cstr("id") + struct.pack(">Ii", 23, -1)
    body += b"\x00" + cstr("price") + struct.pack(">Ii", 1700, numeric_10_2)
    rel = decode(b"R" + body)
    assert isinstance(rel, Relation)
    assert (rel.schema, rel.name, rel.replica_identity) == ("public", "products", "d")
    assert rel.key_columns == ["id"]
    assert rel.columns[1].typmod == numeric_10_2


def test_insert_update_delete_tuples():
    ins = decode(b"I" + struct.pack(">I", 7) + b"N" + tuple_data("1", None, "x"))
    assert isinstance(ins, Change) and ins.op == "c" and ins.new == ["1", None, "x"]

    upd = decode(b"U" + struct.pack(">I", 7) + b"N" + tuple_data("1", UNCHANGED_TOAST, "y"))
    assert upd.op == "u" and upd.old is None and upd.new[1] is UNCHANGED_TOAST

    pk_change = decode(
        b"U" + struct.pack(">I", 7) + b"K" + tuple_data("1", None, None) + b"N" + tuple_data("2", "b", "y")
    )
    assert pk_change.old == ["1", None, None] and pk_change.old_is_key_only

    full = decode(b"U" + struct.pack(">I", 7) + b"O" + tuple_data("1", "a", "x") + b"N" + tuple_data("1", "a", "y"))
    assert full.old == ["1", "a", "x"] and not full.old_is_key_only

    dele = decode(b"D" + struct.pack(">I", 7) + b"K" + tuple_data("1", None, None))
    assert dele.op == "d" and dele.old[0] == "1" and dele.new is None


def test_truncate_and_ignored_messages():
    t = decode(b"T" + struct.pack(">i", 2) + b"\x00" + struct.pack(">II", 10, 11))
    assert isinstance(t, Truncate) and t.relation_oids == [10, 11]
    assert decode(b"O" + struct.pack(">q", 1) + cstr("origin")) is None  # replication origin: ignored


def test_lsn_round_trip():
    assert format_lsn(0x1_00000AB0) == "1/AB0"
    assert parse_lsn("1/AB0") == 0x1_00000AB0
