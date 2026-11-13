"""``lakehouse generate | run | check | sql``."""

from __future__ import annotations

import argparse
import sys
from datetime import date
from pathlib import Path

from lakehouse.generate import generate
from lakehouse.pipeline import Lakehouse
from lakehouse.quality import default_checks, run_checks


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="lakehouse", description=__doc__)
    p.add_argument("--root", default="data/lake", help="lakehouse directory (default: data/lake)")
    sub = p.add_subparsers(dest="cmd", required=True)

    g = sub.add_parser("generate", help="write synthetic daily order files to a landing directory")
    g.add_argument("--landing", default="data/landing")
    g.add_argument("--start", default="2026-01-01", type=date.fromisoformat)
    g.add_argument("--days", type=int, default=7)
    g.add_argument("--orders-per-day", type=int, default=500)
    g.add_argument("--seed", type=int, default=0)

    r = sub.add_parser("run", help="ingest new landing files and rebuild silver and gold")
    r.add_argument("--landing", default="data/landing")

    c = sub.add_parser("check", help="run data-quality checks")
    c.add_argument("--max-quarantine-pct", type=float, default=5.0)

    q = sub.add_parser("sql", help="query silver/gold tables (orders, quarantine, daily_revenue, ...)")
    q.add_argument("query")

    args = p.parse_args(argv)
    if args.cmd == "generate":
        files = generate(Path(args.landing), args.start, args.days, args.orders_per_day, args.seed)
        print(f"wrote {len(files)} files to {args.landing}")
        return 0

    lh = Lakehouse(Path(args.root))
    if args.cmd == "run":
        s = lh.run(Path(args.landing))
        print(f"ingested {s.files_ingested} files ({s.files_skipped} unchanged), {s.bronze_rows} bronze rows, "
              f"{s.silver_upserts} silver upserts, {s.quarantined} quarantined")
        return 0
    if args.cmd == "check":
        failed = 0
        for res in run_checks(lh, default_checks(args.max_quarantine_pct)):
            mark = "PASS" if res.passed else ("WARN" if res.check.severity == "warn" else "FAIL")
            failed += mark == "FAIL"
            print(f"{mark}  {res.check.name}" + ("" if res.passed else f"  ({res.failures})"))
        return 1 if failed else 0
    for row in lh.query(args.query):
        print("\t".join("" if v is None else str(v) for v in row))
    return 0


if __name__ == "__main__":
    sys.exit(main())
