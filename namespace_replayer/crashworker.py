"""Subprocess worker for real SIGKILL crash injection.

Run by the crash matrix (and usable directly) to execute a scenario in a real
Python process that is killed with SIGKILL at the requested protocol point.
The parent then runs :func:`namespace_replayer.diskns.recover_root`.
"""

from __future__ import annotations

import argparse
import sys
from typing import List, Optional

from .crashlab import SCENARIO_RUNNERS, run_mixed_sequence
from .diskns import DiskNamespace


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m namespace_replayer.crashworker")
    parser.add_argument("--root", required=True)
    parser.add_argument("--scenario", required=True, choices=sorted(SCENARIO_RUNNERS))
    parser.add_argument("--point", required=True)
    parser.add_argument("--seed", type=int, default=0)
    args = parser.parse_args(argv)

    ns = DiskNamespace(str(args.root), kill_on_crash=True).initialize()
    runner = SCENARIO_RUNNERS[args.scenario]
    if args.scenario == "mixed":
        run_mixed_sequence(ns, args.point, args.seed)
    else:
        runner(ns, args.point)
    # Reaching here means the injected point did not kill the process (the
    # point name was unknown); exit nonzero so the matrix reports it.
    print("crash worker reached end without injection at %s" % args.point, file=sys.stderr)
    return 3


if __name__ == "__main__":
    raise SystemExit(main())
