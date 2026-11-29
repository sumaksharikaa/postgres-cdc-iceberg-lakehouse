"""Command line.

python -m cdc_lake setup-source            # (re)create the source database
python -m cdc_lake workload --phase 1      # run OLTP traffic against it
python -m cdc_lake capture [--idle 3]      # snapshot on first run, then stream until idle
python -m cdc_lake capture --follow        # stream forever
python -m cdc_lake apply                   # change log -> Iceberg
python -m cdc_lake maintain                # compaction + snapshot expiry
python -m cdc_lake reconcile               # source vs lake, row by row (exit 1 on mismatch)
python -m cdc_lake analytics               # DuckDB queries on the lake
"""

from __future__ import annotations

import argparse
import json
import logging
import sys

from cdc_lake.config import load_config


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    p = argparse.ArgumentParser(
        prog="cdc_lake", description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    sub = p.add_subparsers(dest="cmd", required=True)
    sub.add_parser("setup-source")
    w = sub.add_parser("workload")
    w.add_argument("--phase", type=int, choices=[1, 2], required=True)
    c = sub.add_parser("capture")
    c.add_argument("--idle", type=float, default=None, help="stop after this many idle seconds")
    c.add_argument("--follow", action="store_true", help="never stop")
    sub.add_parser("apply")
    sub.add_parser("maintain")
    sub.add_parser("reconcile")
    sub.add_parser("analytics")
    args = p.parse_args()
    cfg = load_config()

    if args.cmd == "setup-source":
        from cdc_lake.workload import setup_source

        setup_source(cfg)
        result = {"source": "created"}
    elif args.cmd == "workload":
        from cdc_lake.workload import Workload

        wl = Workload(cfg)
        result = wl.phase1() if args.phase == 1 else wl.phase2()
        wl.close()
    elif args.cmd == "capture":
        from cdc_lake.capture import capture

        result = capture(cfg, idle_seconds=0 if args.follow else args.idle)
    elif args.cmd == "apply":
        from cdc_lake.apply import apply_all

        result = apply_all(cfg)
    elif args.cmd == "maintain":
        from cdc_lake.maintenance import maintain

        result = maintain(cfg)
    elif args.cmd == "reconcile":
        from cdc_lake.reconcile import reconcile

        result = reconcile(cfg)
    else:
        from cdc_lake.analytics import report

        result = report(cfg)
    print(json.dumps(result, indent=2, default=str))
    if args.cmd == "reconcile" and not result["passed"]:
        sys.exit(1)


if __name__ == "__main__":
    main()
