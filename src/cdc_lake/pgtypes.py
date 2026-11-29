"""Postgres -> JSON -> Iceberg type handling.

Change events carry values in a JSON-safe form (numerics as strings so no precision is lost,
timestamps as ISO-8601). The apply side converts them to the Iceberg column types.
"""

from __future__ import annotations

from datetime import date, datetime
from decimal import Decimal
from typing import Any

import pyarrow as pa
from pyiceberg.types import (
    BooleanType,
    DateType,
    DecimalType,
    DoubleType,
    IcebergType,
    IntegerType,
    LongType,
    StringType,
    TimestampType,
    TimestamptzType,
)

BOOL, INT8, INT2, INT4, TEXT, JSON = 16, 20, 21, 23, 25, 114
FLOAT4, FLOAT8, BPCHAR, VARCHAR, DATE, TIMESTAMP, TIMESTAMPTZ = 700, 701, 1042, 1043, 1082, 1114, 1184
NUMERIC, UUID, JSONB = 1700, 2950, 3802

DEFAULT_DECIMAL = (18, 4)


def numeric_precision(typmod: int) -> tuple[int, int]:
    """numeric(p, s) is encoded in atttypmod as ((p << 16) | s) + 4; -1 means unconstrained."""
    if typmod < 4:
        return DEFAULT_DECIMAL
    t = typmod - 4
    return (t >> 16) & 0xFFFF, t & 0xFFFF


def iceberg_type(type_oid: int, typmod: int = -1) -> IcebergType:
    if type_oid == BOOL:
        return BooleanType()
    if type_oid in (INT2, INT4):
        return IntegerType()
    if type_oid == INT8:
        return LongType()
    if type_oid in (FLOAT4, FLOAT8):
        return DoubleType()
    if type_oid == NUMERIC:
        return DecimalType(*numeric_precision(typmod))
    if type_oid == DATE:
        return DateType()
    if type_oid == TIMESTAMP:
        return TimestampType()
    if type_oid == TIMESTAMPTZ:
        return TimestamptzType()
    return StringType()  # text, varchar, uuid, json/jsonb, enums and anything else


def to_json_value(text: str | None, type_oid: int) -> Any:
    """pgoutput sends every value as text; turn it into a JSON-safe value."""
    if text is None:
        return None
    if type_oid == BOOL:
        return text in ("t", "true")  # pgoutput sends t/f; a ::text cast gives true/false
    if type_oid in (INT2, INT4, INT8):
        return int(text)
    if type_oid in (FLOAT4, FLOAT8):
        return float(text)
    if type_oid == TIMESTAMPTZ:
        return datetime.fromisoformat(text).isoformat()
    if type_oid == TIMESTAMP:
        return datetime.fromisoformat(text).isoformat()
    return text  # numeric stays a string: exact


def from_json_value(value: Any, typ: IcebergType) -> Any:
    """JSON-safe value -> the Python value pyarrow expects for the Iceberg type."""
    if value is None:
        return None
    if isinstance(typ, DecimalType):
        return Decimal(str(value)).quantize(Decimal(1).scaleb(-typ.scale))
    if isinstance(typ, (TimestampType, TimestamptzType)):
        return datetime.fromisoformat(value) if isinstance(value, str) else value
    if isinstance(typ, DateType):
        return date.fromisoformat(value) if isinstance(value, str) else value
    if isinstance(typ, (IntegerType, LongType)):
        return int(value)
    if isinstance(typ, DoubleType):
        return float(value)
    if isinstance(typ, BooleanType):
        return bool(value)
    return str(value) if not isinstance(value, str) else value


def python_value(value: Any) -> Any:
    """A value read from Postgres by psycopg2 (snapshot copy) -> the same JSON-safe form."""
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, (dict, list)):
        import json

        return json.dumps(value, separators=(",", ":"))
    return value


ARROW_TS_TZ = pa.timestamp("us", tz="UTC")
