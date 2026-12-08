#!/usr/bin/env python3
"""Acceptance driver: inject interruptions at every rename protocol position.

Runs the real on-disk namespace engine in two layers:

1. Deterministic matrix: every crash point of the file-rename and
   directory-rename protocols, executed in a real worker process that is killed
   with SIGKILL at the injection point.  Recovery runs twice and the oracle
   checks the exact committed namespace plus zero aliases / zero orphan inodes
   / zero tree divergence / identical repeated recovery.
2. Randomized mixed histories with crashes at rotating points.

Usage::

    python scripts/accept_crash_injection.py [--seeds 2] [--random 40] [--out report.json]

Exit code 0 means every injected interruption recovered to the required
invariants.  Standard library only.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from namespace_replayer.crashlab import matrix, random_matrix  # noqa: E402


def main(argv=None) -> int:
    import argparse

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--seeds", type=int, default=2)
    parser.add_argument("--random", type=int, default=40)
    parser.add_argument("--out", default="")
    args = parser.parse_args(argv)

    report = matrix(modes=("subprocess",), seeds=args.seeds)
    random_report = random_matrix(count=args.random) if args.random else None

    total = report["total_cases"] + (random_report["total_cases"] if random_report else 0)
    passed = report["passed"] + (random_report["passed"] if random_report else 0)
    failed = report["failed"] + (random_report["failed"] if random_report else 0)

    summary = {
        "deterministic_subprocess": {
            key: report[key] for key in ("total_cases", "passed", "failed", "base_dir")
        },
        "random_inproc": (
            {
                key: random_report[key]
                for key in ("total_cases", "passed", "failed", "base_dir")
            }
            if random_report
            else None
        ),
        "total_cases": total,
        "passed": passed,
        "failed": failed,
        "invariants": [
            "every committed rename recovered at its destination",
            "uncommitted rename effects rolled back",
            "alias count == 0 after recovery",
            "orphan inode count == 0 after recovery",
            "repeated recovery yields the identical namespace",
        ],
    }

    if args.out:
        out_path = Path(args.out)
        payload = {"summary": summary, "deterministic": report, "random": random_report}
        out_path.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")

    print(json.dumps(summary, ensure_ascii=False, indent=2))
    if report["failures"]:
        for failure in report["failures"][:10]:
            print("FAIL deterministic", failure["case_id"], failure["problems"])
    if random_report and random_report["failures"]:
        for failure in random_report["failures"][:10]:
            print("FAIL random", failure["case_id"], failure["problems"])
    return 0 if failed == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
