"""Performance and bounded-memory probes for the rename recovery toolkit.

* ``overhead`` compares normal file-operation throughput with and without the
  :class:`ContinuousChecker` hooks.  Two workloads are measured in paired
  rounds on fresh temp trees: a bare rename cycle (the worst case for the
  checker ratio because the syscall is tiny) and an atomic-publish workload
  that writes a 4 KiB payload then renames it (representative of real file
  work).  The gate uses the best-of-rounds ratio, which is robust to machine
  contention.
* ``memory`` builds a long WAL of rename cycles over a tiny namespace and runs
  the streaming recovery in-process, reporting peak resident memory so the
  bounded-memory property is measurable.

Run::

    python -m namespace_replayer.bench overhead --strict
    python -m namespace_replayer.bench memory --cycles 60000
    python -m namespace_replayer.bench all --strict
"""

from __future__ import annotations

import argparse
import json
import os
import resource
import shutil
import sys
import tempfile
import time
from pathlib import Path
from typing import Any, Dict, List, Optional

from .checker import ContinuousChecker
from .diskns import recover_root

OVERHEAD_LIMIT = 0.10
MEMORY_LIMIT_MB = 160.0
PAYLOAD = b"x" * 4096


# ---------------------------------------------------------------- overhead

def _rename_cycle_segment(root: Path, operations: int, checked: bool):
    dir_a = root / "a"
    dir_b = root / "b"
    dir_a.mkdir(parents=True, exist_ok=True)
    dir_b.mkdir(parents=True, exist_ok=True)
    source = dir_a / "f.txt"
    target = dir_b / "f.txt"
    if target.exists():
        os.rename(str(target), str(source))
    if not source.exists():
        source.write_bytes(b"benchmark payload")

    checker = ContinuousChecker(root=str(root), scan_every=4096) if checked else None
    if checker is not None:
        checker.observe_create("/a/f.txt", "d-f", "i-f")

    current_path, other_path = source, target
    current_label, other_label = "/a/f.txt", "/b/f.txt"
    start = time.perf_counter()
    for _ in range(operations):
        os.rename(str(current_path), str(other_path))
        if checker is not None:
            checker.observe_rename(current_label, other_label, "d-f", "i-f")
        current_path, other_path = other_path, current_path
        current_label, other_label = other_label, current_label
    elapsed = time.perf_counter() - start
    violations = checker.stats.violations if checker is not None else []
    scans = checker.stats.full_scans if checker is not None else 0
    return elapsed, violations, scans


def _publish_segment(root: Path, operations: int, slots: int, checked: bool):
    stage = root / "stage"
    out = root / "out"
    stage.mkdir(parents=True, exist_ok=True)
    out.mkdir(parents=True, exist_ok=True)

    checker = ContinuousChecker(root=str(root), scan_every=4096) if checked else None
    if checker is not None:
        for index in range(slots):
            checker.observe_create(
                "/out/s%d.dat" % index, "d-s%d" % index, "i-s%d" % index
            )

    start = time.perf_counter()
    for operation in range(operations):
        index = operation % slots
        tmp_path = stage / ("t%d.tmp" % index)
        dst_path = out / ("s%d.dat" % index)
        with tmp_path.open("wb") as handle:
            handle.write(PAYLOAD)
        os.rename(str(tmp_path), str(dst_path))
        if checker is not None:
            checker.observe_rename(
                "/stage/t%d.tmp" % index,
                "/out/s%d.dat" % index,
                "d-s%d" % index,
                "i-s%d" % index,
            )
    elapsed = time.perf_counter() - start
    violations = checker.stats.violations if checker is not None else []
    scans = checker.stats.full_scans if checker is not None else 0
    return elapsed, violations, scans


def _paired_workload(name, segment, operations, rounds, extra=None):
    raw_times: List[float] = []
    checked_times: List[float] = []
    all_violations: List[str] = []
    total_scans = 0
    for _ in range(rounds):
        raw_root = Path(tempfile.mkdtemp(prefix="ns-bench-raw-"))
        checked_root = Path(tempfile.mkdtemp(prefix="ns-bench-checked-"))
        try:
            raw_elapsed, raw_violations, _ = segment(raw_root, operations, False)
            checked_elapsed, violations, scans = segment(checked_root, operations, True)
            raw_times.append(raw_elapsed)
            checked_times.append(checked_elapsed)
            all_violations.extend(violations)
            total_scans += scans
        finally:
            shutil.rmtree(raw_root, ignore_errors=True)
            shutil.rmtree(checked_root, ignore_errors=True)

    raw_min = min(raw_times)
    checked_min = min(checked_times)
    raw_median = sorted(raw_times)[len(raw_times) // 2]
    checked_median = sorted(checked_times)[len(checked_times) // 2]
    paired_ratios = [
        checked / raw - 1.0 for raw, checked in zip(raw_times, checked_times)
    ]
    result = {
        "workload": name,
        "operations_per_round": operations,
        "rounds": rounds,
        "raw_seconds_min": round(raw_min, 4),
        "checked_seconds_min": round(checked_min, 4),
        "raw_ops_per_sec_min": round(operations / raw_min, 1),
        "checked_ops_per_sec_min": round(operations / checked_min, 1),
        "overhead_min_ratio": round(checked_min / raw_min - 1.0, 4),
        "overhead_median_ratio": round(checked_median / raw_median - 1.0, 4),
        "paired_round_overhead_ratios": [round(value, 4) for value in paired_ratios],
        "overhead_limit": OVERHEAD_LIMIT,
        "passes_10pct_best": checked_min / raw_min - 1.0 <= OVERHEAD_LIMIT,
        "checker_violation_count": len(all_violations),
        "checker_violations": all_violations[:10],
        "full_scans_total": total_scans,
    }
    if extra:
        result.update(extra)
    return result


def bench_checker_overhead(operations: int = 20000, rounds: int = 4, slots: int = 64):
    rename_cycle = _paired_workload(
        "rename-cycle",
        _rename_cycle_segment,
        operations,
        rounds,
        {"note": "bare rename cycle; smallest possible syscall, worst-case ratio"},
    )
    publish = _paired_workload(
        "atomic-publish-4k",
        lambda root, ops, checked: _publish_segment(root, ops, slots, checked),
        operations,
        rounds,
        {"payload_bytes_per_op": len(PAYLOAD), "slots": slots},
    )
    return {
        "limit_ratio": OVERHEAD_LIMIT,
        "rename_cycle": rename_cycle,
        "atomic_publish": publish,
        "passes_10pct": bool(publish["passes_10pct_best"]),
    }


# ------------------------------------------------------------------ memory

def build_large_wal(root: Path, cycles: int) -> int:
    """Write a long WAL of rename cycles over one dentry (tiny namespace)."""
    root.mkdir(parents=True, exist_ok=True)
    (root / "tree" / "a").mkdir(parents=True, exist_ok=True)
    (root / "tree" / "b").mkdir(parents=True, exist_ok=True)
    (root / "inodes").mkdir(parents=True, exist_ok=True)
    (root / "inodes" / "i-f.data").write_bytes(b"x")
    (root / "tree" / "a" / "f.txt").write_bytes(b"x")
    wal = root / "wal.log"
    records = 0
    lsn = 0
    with wal.open("w", encoding="utf-8") as handle:
        for cycle in range(cycles):
            at_a = cycle % 2 == 0
            old_parent, new_parent = ("/a", "/b") if at_a else ("/b", "/a")
            txn = "t-cycle-%d" % cycle
            lsn += 1
            handle.write(
                json.dumps(
                    {
                        "lsn": lsn,
                        "op": "intent",
                        "txn": txn,
                        "action": "rename",
                        "dentry": "d-f",
                        "inode": "i-f",
                        "old_parent": old_parent,
                        "old_name": "f.txt",
                        "new_parent": new_parent,
                        "new_name": "f.txt",
                    },
                    sort_keys=True,
                )
                + "\n"
            )
            records += 1
            lsn += 1
            handle.write(
                json.dumps({"lsn": lsn, "op": "commit", "txn": txn}, sort_keys=True) + "\n"
            )
            records += 1
    return records


def bench_memory(cycles: int = 60000):
    tmp = Path(tempfile.mkdtemp(prefix="ns-bench-mem-"))
    try:
        records = build_large_wal(tmp, cycles)
        peak_rss_kb = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        start = time.perf_counter()
        report = recover_root(str(tmp), reconcile=False)
        elapsed = time.perf_counter() - start
        peak_rss_kb_after = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        final_paths = report["canonical_paths"]
        expected_parent = "/a" if cycles % 2 == 0 else "/b"
        expected = {"%s/f.txt" % expected_parent: "i-f"}
        peak_mb = max(peak_rss_kb, peak_rss_kb_after) / 1024.0
        return {
            "cycles": cycles,
            "wal_records": records,
            "recovery_seconds": round(elapsed, 3),
            "peak_rss_mb": round(peak_mb, 2),
            "memory_limit_mb": MEMORY_LIMIT_MB,
            "passes_memory_limit": peak_mb <= MEMORY_LIMIT_MB,
            "final_paths": final_paths,
            "expected_paths": expected,
            "correct": final_paths == expected,
            "alias_count": report["alias_count"],
            "orphan_inode_count": report["orphan_inode_count"],
        }
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


# --------------------------------------------------------------------- CLI

def main(argv: Optional[List[str]] = None) -> int:
    if argv is None:
        argv = sys.argv[1:]
    if not argv:
        argv = ["all"]
    parser = argparse.ArgumentParser(prog="python -m namespace_replayer.bench")
    sub = parser.add_subparsers(dest="command")
    oh = sub.add_parser("overhead")
    oh.add_argument("--ops", type=int, default=20000)
    oh.add_argument("--rounds", type=int, default=4)
    oh.add_argument("--slots", type=int, default=64)
    oh.add_argument("--strict", action="store_true")
    mem = sub.add_parser("memory")
    mem.add_argument("--cycles", type=int, default=60000)
    all_parser = sub.add_parser("all")
    all_parser.add_argument("--ops", type=int, default=20000)
    all_parser.add_argument("--rounds", type=int, default=4)
    all_parser.add_argument("--cycles", type=int, default=60000)
    all_parser.add_argument("--strict", action="store_true")
    args = parser.parse_args(argv)

    command = args.command or "all"
    output: Dict[str, Any] = {}
    ok = True
    if command in ("overhead", "all"):
        overhead = bench_checker_overhead(
            operations=getattr(args, "ops", 20000),
            rounds=getattr(args, "rounds", 4),
            slots=getattr(args, "slots", 64),
        )
        output["overhead"] = overhead
        if args.strict and not overhead["passes_10pct"]:
            ok = False
    if command in ("memory", "all"):
        memory = bench_memory(cycles=getattr(args, "cycles", 60000))
        output["memory"] = memory
        if not memory["passes_memory_limit"] or not memory["correct"]:
            ok = False
    print(json.dumps(output if output else {"ran": command}, ensure_ascii=False, indent=2))
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
