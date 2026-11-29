"""Analytics on the lake with DuckDB over Iceberg scans: current state, time travel and
history rebuilt from the change tables."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import Any

import duckdb

from cdc_lake.apply import get_catalog
from cdc_lake.config import Config

DAILY_REVENUE = """
SELECT CAST(created_at AS DATE) AS order_date,
       count(*) FILTER (WHERE status <> 'CANCELLED')                 AS orders,
       count(*) FILTER (WHERE status = 'CANCELLED')                  AS cancelled,
       sum(total) FILTER (WHERE status <> 'CANCELLED')               AS revenue
FROM orders GROUP BY 1 ORDER BY 1
"""

# SCD Type 2 view of customers, rebuilt from every change the source ever made.
CUSTOMER_HISTORY = """
WITH versions AS (
    SELECT CAST(json_extract_string(coalesce(after_json, before_json), '$.id') AS BIGINT) AS customer_id,
           op,
           json_extract_string(after_json, '$.city')         AS city,
           json_extract_string(after_json, '$.state')        AS state,
           json_extract_string(after_json, '$.loyalty_tier') AS loyalty_tier,
           coalesce(commit_ts, TIMESTAMPTZ '1970-01-01')       AS valid_from,
           commit_lsn, seq
    FROM customers_changes
)
SELECT customer_id, city, state, loyalty_tier, valid_from,
       lead(valid_from) OVER (PARTITION BY customer_id ORDER BY commit_lsn, seq) AS valid_to,
       op = 'd' AS is_deleted
FROM versions
"""

STATUS_FUNNEL = """
SELECT json_extract_string(after_json, '$.status') AS status, count(*) AS transitions
FROM orders_changes WHERE op IN ('c', 'u', 'r') GROUP BY 1 ORDER BY 2 DESC
"""


def _connect(cfg: Config, snapshots: dict[str, int] | None = None) -> duckdb.DuckDBPyConnection:
    cat = get_catalog(cfg)
    con = duckdb.connect()
    for table in list(cfg.tables) + [f"{t}_changes" for t in cfg.tables]:
        tbl = cat.load_table(f"{cfg.namespace}.{table}")
        sid = (snapshots or {}).get(table)
        con.register(table, tbl.scan(snapshot_id=sid).to_arrow())
    return con


def report(cfg: Config, as_of: dict[str, int] | None = None) -> dict[str, Any]:
    con = _connect(cfg)

    def rows(sql: str) -> list[dict[str, Any]]:
        cur = con.execute(sql)
        cols = [d[0] for d in cur.description]
        return [dict(zip(cols, r, strict=True)) for r in cur.fetchall()]

    history = rows(f"SELECT * FROM ({CUSTOMER_HISTORY}) h")
    out: dict[str, Any] = {
        "daily_revenue": rows(DAILY_REVENUE),
        "order_status_transitions": rows(STATUS_FUNNEL),
        "customer_versions": len(history),
        "customers_with_history": len({h["customer_id"] for h in history}),
        "customers_erased": sum(1 for h in history if h["is_deleted"]),
    }
    if as_of:
        old = _connect(cfg, as_of)
        cur = old.execute(DAILY_REVENUE)
        cols = [d[0] for d in cur.description]
        out["daily_revenue_as_of"] = [dict(zip(cols, r, strict=True)) for r in cur.fetchall()]
    cfg.reports_dir.mkdir(parents=True, exist_ok=True)
    (cfg.reports_dir / f"analytics_{datetime.now(UTC):%Y%m%dT%H%M%S}.json").write_text(
        json.dumps(out, indent=2, default=str)
    )
    return out
