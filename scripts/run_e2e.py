"""End-to-end scenario against a real Postgres (PG_DSN, with wal_level=logical).

    PG_DSN="host=localhost port=5432 user=postgres password=postgres dbname=shop" python scripts/run_e2e.py

Phase 1 is captured by the initial snapshot; phase 2 arrives through the replication stream.
After each phase the lake must match Postgres row for row; after phase 2, time travel to the
phase-1 snapshot must return exactly what Postgres held at the end of phase 1.
"""

from __future__ import annotations

import json
import os
import shutil
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

FAILURES: list[str] = []


def expect(name: str, actual, expected) -> None:
    ok = actual == expected
    print(f"  [{'ok' if ok else 'FAIL'}] {name}: {actual!r}" + ("" if ok else f" (expected {expected!r})"))
    if not ok:
        FAILURES.append(name)


def main() -> None:
    root = Path(os.environ.get("CDC_DATA_ROOT") or tempfile.mkdtemp(prefix="cdc-e2e-"))
    shutil.rmtree(root, ignore_errors=True)
    os.environ["CDC_DATA_ROOT"] = str(root)

    from cdc_lake.analytics import report
    from cdc_lake.apply import apply_all, get_catalog, watermark
    from cdc_lake.capture import capture
    from cdc_lake.config import load_config
    from cdc_lake.maintenance import maintain
    from cdc_lake.reconcile import fingerprint, lake_rows, reconcile
    from cdc_lake.workload import Workload, setup_source

    cfg = load_config()
    print(f"data root: {root}\nsource: {cfg.dsn}")
    setup_source(cfg)
    wl = Workload(cfg)

    # ------------------------------------------------------------ phase 1: initial snapshot
    stats1 = dict(wl.phase1())
    cap1 = capture(cfg, idle_seconds=2)
    app1 = apply_all(cfg)
    rec1 = reconcile(cfg)
    print("\nphase 1 (initial snapshot)")
    expect(
        "snapshot rows = source rows",
        sum(cap1["snapshot"]["rows"].values()),
        sum(t["source_rows"] for t in rec1["tables"].values()),
    )
    expect("lake matches source", rec1["passed"], True)
    phase1 = {t: (r["source_fingerprint"], r["columns"], r["snapshot_id"]) for t, r in rec1["tables"].items()}
    phase1_customers = set(lake_rows(cfg, "customers", get_catalog(cfg).load_table(f"{cfg.namespace}.customers")))
    print(f"  workload: {stats1}")

    # ------------------------------------------------------------ phase 2: streamed changes
    stats2 = wl.phase2()
    wl.close()
    cap2 = capture(cfg, idle_seconds=2)
    app2 = apply_all(cfg)
    rec2 = reconcile(cfg)
    print("\nphase 2 (replication stream)")
    expect("lake matches source", rec2["passed"], True)
    for t, r in rec2["tables"].items():
        print(
            f"    {t}: {r['source_rows']} rows, {r['mismatched']} mismatched, "
            f"{r['missing_in_lake']} missing, {r['extra_in_lake']} extra"
        )
    expect("no second snapshot", "snapshot" in cap2, False)
    print(f"  streamed: {cap2['stream']}")

    cat = get_catalog(cfg)
    customers = cat.load_table(f"{cfg.namespace}.customers")
    rows = customers.scan().to_arrow().to_pylist()
    expect("schema change reached the lake", "loyalty_tier" in customers.schema().column_names, True)
    expect(
        "backfill gave every existing customer a tier",
        sum(r["loyalty_tier"] is None for r in rows if r["id"] in phase1_customers),
        0,
    )
    expect("rolled-back insert never landed", any(r["email"] == "rollback@example.com" for r in rows), False)
    changes = cat.load_table(f"{cfg.namespace}.customers_changes").scan().to_arrow().to_pylist()
    expect("GDPR erasures captured", sum(c["op"] == "d" for c in changes), stats2["customers_erased"])
    erased = {json.loads(c["pk"])["id"] for c in changes if c["op"] == "d"}
    orders = cat.load_table(f"{cfg.namespace}.orders").scan().to_arrow().to_pylist()
    expect("cascaded order deletes applied", sum(o["customer_id"] in erased for o in orders), 0)
    items = cat.load_table(f"{cfg.namespace}.order_items").scan().to_arrow().to_pylist()
    expect("primary-key change applied", sum(i["id"] > 1_000_000 for i in items), 1)
    toast = sum(
        1
        for p in sorted(cfg.changelog_dir.glob("*.jsonl"))
        for line in p.read_text().splitlines()
        if '"unchanged"' in line
    )
    expect("unchanged-TOAST updates exercised and filled", toast > 0 and rec2["tables"]["products"]["ok"], True)

    # ------------------------------------------------------------ time travel
    print("\ntime travel")
    for t, (fp, cols, sid) in phase1.items():
        tbl = cat.load_table(f"{cfg.namespace}.{t}")
        as_of = lake_rows(cfg, t, tbl, snapshot_id=sid, columns=cols)
        expect(f"{t} as of phase 1 == source at phase 1", fingerprint(as_of) == fp, True)

    # ------------------------------------------------------------ failure handling
    print("\nfailure handling")
    expect("re-running apply changes nothing", sum(r["events"] for r in apply_all(cfg).values()), 0)
    last = sorted(cfg.changelog_dir.glob("*.jsonl"))[-1]  # WAL re-sent after a capture crash
    shutil.copy(last, last.with_name(last.name.replace(".jsonl", "-replayed.jsonl")))
    expect("replayed change-log batch is ignored", sum(r["events"] for r in apply_all(cfg).values()), 0)
    expect("lake still matches after replay", reconcile(cfg)["passed"], True)

    # ------------------------------------------------------------ maintenance
    print("\nmaintenance")
    wm_before = {t: watermark(cat.load_table(f"{cfg.namespace}.{t}")) for t in cfg.tables}
    m = maintain(cfg, keep_last=2, threshold=1)
    print(f"  data files before -> after: { {t: (r['files_before'], r.get('files_after')) for t, r in m.items()} }")
    expect(
        "every table over the threshold ended with fewer files",
        all(r["compacted"] and r["files_after"] < r["files_before"] for r in m.values() if r["files_before"] > 1),
        True,
    )
    cat = get_catalog(cfg)
    expect(
        "watermarks kept through compaction",
        {t: watermark(cat.load_table(f"{cfg.namespace}.{t}")) for t in cfg.tables},
        wm_before,
    )
    expect("old snapshots expired", sum(r["snapshots_expired"] for r in m.values()) > 0, True)
    expect("lake still matches after maintenance", reconcile(cfg)["passed"], True)
    expect("apply after maintenance changes nothing", sum(r["events"] for r in apply_all(cfg).values()), 0)

    # ------------------------------------------------------------ analytics
    a = report(cfg)
    print("\nanalytics")
    expect("erased customers visible in history", a["customers_erased"], stats2["customers_erased"])
    print(f"  daily revenue: {[(str(r['order_date']), r['orders'], str(r['revenue'])) for r in a['daily_revenue']]}")
    print(f"  customer versions (SCD2 from CDC): {a['customer_versions']}")

    if FAILURES:
        raise SystemExit(f"\nE2E FAILED: {FAILURES}")
    print("\nALL EXPECTATIONS MET")
    _ = app1, app2


if __name__ == "__main__":
    main()
