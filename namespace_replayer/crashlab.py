"""Crash-injection matrix over real file operations.

Every rename protocol position (see :class:`CrashPoint`) is injected in both
modes:

* ``inproc``: the engine raises :class:`CrashInjected` at the point and the
  engine object is abandoned (all state already lives on disk);
* ``subprocess``: a worker process performs the real operations and is killed
  with SIGKILL at the point -- a genuine interruption of real file I/O.

After each crash the same recovery entry point used in production runs,
followed by a second recovery to prove determinism/idempotence.  The oracle
checks the exact committed namespace per crash point plus the four required
invariants: zero aliases, zero orphan inodes, zero tree/canonical divergence,
and identical repeated-recovery namespaces.
"""

from __future__ import annotations

import json
import subprocess
import sys
import tempfile
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from .diskns import (
    CrashInjected,
    CrashPoint,
    DiskNamespace,
    recover_root,
    scan_tree,
    verify_root,
)

REPO_ROOT = Path(__file__).resolve().parent.parent


def build_baseline(ns: DiskNamespace) -> None:
    """A committed baseline namespace with the two symptom files present."""
    ns.create_file(
        "/old/report.txt",
        b"quarterly report payload\n" * 16,
        inode_id="i-report",
        dentry="d-report",
        txn="t-base-report",
    )
    ns.create_file(
        "/old/notes.txt",
        b"meeting notes",
        inode_id="i-notes",
        dentry="d-notes",
        txn="t-base-notes",
    )
    ns.create_file(
        "/keep/data.bin",
        bytes(range(32)),
        inode_id="i-data",
        dentry="d-data",
        txn="t-base-data",
    )
    ns.link(
        "/old/notes.txt",
        "/keep/notes-link.txt",
        dentry="d-notes-link",
        txn="t-base-link",
    )


def run_single_file_rename(ns: DiskNamespace, point: str) -> None:
    build_baseline(ns)
    ns.rename(
        "/old/report.txt",
        "/new/report.txt",
        dentry="d-report",
        txn="t-crash-rename",
        crash_at=point,
    )


def run_mixed_sequence(ns: DiskNamespace, point: str, seed: int = 0) -> None:
    build_baseline(ns)
    # Earlier transactions are fully committed before the crashed target.
    ns.rename(
        "/keep/data.bin",
        "/keep/archive.bin",
        dentry="d-data",
        txn="t-mix-archive",
    )
    ns.link(
        "/old/notes.txt",
        "/old/notes-copy-%d.txt" % seed,
        dentry="d-notes-copy-%d" % seed,
        txn="t-mix-link-%d" % seed,
    )
    ns.rename(
        "/old/report.txt",
        "/new/report.txt",
        dentry="d-report",
        txn="t-crash-rename",
        crash_at=point,
    )


def run_directory_rename(ns: DiskNamespace, point: str) -> None:
    ns.mkdir("/proj", dentry="d-proj", txn="t-proj-mkdir")
    ns.create_file(
        "/proj/a.txt",
        b"alpha",
        inode_id="i-proj-a",
        dentry="d-proj-a",
        txn="t-proj-a",
    )
    ns.create_file(
        "/proj/sub/b.txt",
        b"beta-beta",
        inode_id="i-proj-b",
        dentry="d-proj-b",
        txn="t-proj-b",
    )
    ns.rename_directory(
        "/proj",
        "/project-v2",
        dentry="d-proj",
        txn="t-dir-rename",
        crash_at=point,
    )


SCENARIO_RUNNERS = {
    "single-file": run_single_file_rename,
    "mixed": run_mixed_sequence,
    "directory": run_directory_rename,
}


def expected_namespace(scenario: str, point: str, seed: int = 0) -> Dict[str, str]:
    committed = point == CrashPoint.AFTER_COMMIT
    if scenario == "directory":
        if committed:
            return {
                "/project-v2/a.txt": "i-proj-a",
                "/project-v2/sub/b.txt": "i-proj-b",
            }
        return {
            "/proj/a.txt": "i-proj-a",
            "/proj/sub/b.txt": "i-proj-b",
        }
    expected = {
        "/old/notes.txt": "i-notes",
        "/keep/notes-link.txt": "i-notes",
    }
    if scenario == "mixed":
        expected["/keep/archive.bin"] = "i-data"
        expected["/old/notes-copy-%d.txt" % seed] = "i-notes"
    else:
        expected["/keep/data.bin"] = "i-data"
    if committed:
        expected["/new/report.txt"] = "i-report"
    else:
        expected["/old/report.txt"] = "i-report"
    return dict(sorted(expected.items()))


@dataclass
class CaseReport:
    case_id: str
    scenario: str
    point: str
    mode: str
    seed: int
    crash_observed: str
    ok: bool = False
    checks: Dict[str, Any] = field(default_factory=dict)
    problems: List[str] = field(default_factory=list)
    recovery: Dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "case_id": self.case_id,
            "scenario": self.scenario,
            "point": self.point,
            "mode": self.mode,
            "seed": self.seed,
            "crash_observed": self.crash_observed,
            "ok": self.ok,
            "checks": self.checks,
            "problems": self.problems,
        }


def _tree_signature(root: Path) -> List[str]:
    files, dirs = scan_tree(root)
    return sorted(files.keys()) + ["DIR:" + d for d in sorted(dirs)]


def run_inproc_case(
    root: Path, scenario: str, point: str, seed: int = 0
) -> CaseReport:
    case_id = "%s/%s/seed%d/inproc" % (scenario, point, seed)
    report = CaseReport(case_id, scenario, point, "inproc", seed, "no-crash")
    ns = DiskNamespace(str(root)).initialize()
    try:
        runner = SCENARIO_RUNNERS[scenario]
        if scenario == "mixed":
            runner(ns, point, seed)
        else:
            runner(ns, point)
    except CrashInjected as exc:
        report.crash_observed = exc.point
    except Exception as exc:  # noqa: BLE001 - report harness failure as a case failure
        report.problems.append("worker raised %s: %s" % (type(exc).__name__, exc))
        return report
    return _finish_case(report, root, scenario, point, seed)


def run_subprocess_case(
    root: Path, scenario: str, point: str, seed: int = 0, timeout: float = 60.0
) -> CaseReport:
    case_id = "%s/%s/seed%d/subprocess" % (scenario, point, seed)
    report = CaseReport(case_id, scenario, point, "subprocess", seed, "no-crash")
    command = [
        sys.executable,
        "-m",
        "namespace_replayer.crashworker",
        "--root",
        str(root),
        "--scenario",
        scenario,
        "--point",
        point,
        "--seed",
        str(seed),
    ]
    try:
        proc = subprocess.run(
            command,
            cwd=str(REPO_ROOT),
            capture_output=True,
            text=True,
            timeout=timeout,
            check=False,
        )
    except subprocess.TimeoutExpired:
        report.problems.append("crash worker timed out")
        return report
    if proc.returncode == -9 or proc.returncode == 137:
        report.crash_observed = "SIGKILL@" + point
    else:
        report.problems.append(
            "worker exit %s; stderr tail: %s"
            % (proc.returncode, (proc.stderr or "")[-800:])
        )
        return report
    return _finish_case(report, root, scenario, point, seed)


def _finish_case(
    report: CaseReport, root: Path, scenario: str, point: str, seed: int
) -> CaseReport:
    try:
        first = recover_root(str(root), reconcile=True)
        tree_after_first = _tree_signature(root)
        second = recover_root(str(root), reconcile=True)
        tree_after_second = _tree_signature(root)
        verified = verify_root(str(root))
    except Exception as exc:  # noqa: BLE001
        report.problems.append("recovery raised %s: %s" % (type(exc).__name__, exc))
        return report

    expected = expected_namespace(scenario, point, seed)
    actual = first["canonical_paths"]
    checks = {
        "expected_namespace": expected == actual,
        "alias_count_zero": first["alias_count"] == 0,
        "orphan_inode_count_zero": first["orphan_inode_count"] == 0,
        "missing_backing_zero": not first["missing_backing_inodes"],
        "tree_divergence_zero": not first["tree_divergence"],
        "verify_ok": bool(verified.get("ok")),
        "repeat_signature_equal": first["namespace_signature"]
        == second["namespace_signature"],
        "repeat_tree_equal": tree_after_first == tree_after_second,
        "second_recovery_idle": second["repair_count"] == 0,
    }
    report.checks = checks
    report.recovery = {
        "canonical_paths": actual,
        "repair_count": first["repair_count"],
        "repair_actions": first["repair_actions"],
        "records_read": first["records_read"],
        "committed_transactions": first["committed_transactions"],
        "discarded_transactions": first["discarded_transactions"],
        "alias_count": first["alias_count"],
        "orphan_inode_count": first["orphan_inode_count"],
    }
    if not checks["expected_namespace"]:
        report.problems.append(
            "namespace mismatch: expected=%s actual=%s" % (expected, actual)
        )
    if not checks["verify_ok"]:
        report.problems.append("verify problems: %s" % verified.get("problems"))
    for name, passed in checks.items():
        if not passed:
            report.problems.append("check failed: %s" % name)
    report.ok = not report.problems
    return report


def matrix(
    base_dir: Optional[Path] = None,
    modes: Tuple[str, ...] = ("inproc",),
    seeds: int = 1,
) -> Dict[str, Any]:
    base = Path(base_dir) if base_dir else Path(tempfile.mkdtemp(prefix="rename-crash-matrix-"))
    base.mkdir(parents=True, exist_ok=True)
    cases: List[CaseReport] = []

    def add(mode: str, scenario: str, point: str, seed: int, index: int) -> None:
        root = base / ("case-%04d" % index)
        root.mkdir(parents=True, exist_ok=True)
        if mode == "subprocess":
            case = run_subprocess_case(root, scenario, point, seed)
        else:
            case = run_inproc_case(root, scenario, point, seed)
        cases.append(case)

    index = 0
    for mode in modes:
        for point in CrashPoint.FILE_RENAME_POINTS:
            for seed in range(seeds):
                add(mode, "single-file", point, seed, index)
                index += 1
        for point in CrashPoint.DIR_RENAME_POINTS:
            add(mode, "directory", point, 0, index)
            index += 1
        for point in CrashPoint.FILE_RENAME_POINTS:
            add(mode, "mixed", point, 1, index)
            index += 1

    failed = [case.to_dict() for case in cases if not case.ok]
    return {
        "base_dir": str(base),
        "total_cases": len(cases),
        "passed": sum(1 for case in cases if case.ok),
        "failed": len(failed),
        "failures": failed,
        "cases": [case.to_dict() for case in cases],
    }


def run_random_sequence(ns: DiskNamespace, seed: int, point: str) -> None:
    """Build a random committed history, then crash a target cross-dir rename."""
    import random

    rnd = random.Random(seed)
    locations: Dict[int, str] = {}
    for index in range(6):
        path = "/old/f%d.txt" % index
        locations[index] = path
        ns.create_file(
            path,
            ("payload-%d-" % index).encode() * 4,
            inode_id="i-r%d" % index,
            dentry="d-r%d" % index,
            txn="t-rinit-%d" % index,
        )
    g_alive = set(range(3))
    for index in range(3):
        ns.create_file(
            "/new/g%d.txt" % index,
            b"new-side-%d" % index,
            inode_id="i-g%d" % index,
            dentry="d-g%d" % index,
            txn="t-ginit-%d" % index,
        )
    ns.mkdir("/dirA", dentry="d-dirA", txn="t-dirA")
    ns.create_file(
        "/dirA/a.txt", b"dir-a-payload", inode_id="i-da", dentry="d-da", txn="t-da"
    )

    for step in range(rnd.randint(3, 8)):
        kind = rnd.choice(["rename-file", "link", "unlink"])
        if kind == "rename-file":
            movable = [i for i, path in locations.items() if path.startswith("/old/")]
            if not movable:
                continue
            index = rnd.choice(movable)
            destination = rnd.choice(["/new", "/keep"])
            new_path = "%s/f%d-moved-%d.txt" % (destination, index, step)
            ns.rename(
                locations[index],
                new_path,
                dentry="d-r%d" % index,
                txn="t-random-rename-%d" % step,
            )
            locations[index] = new_path
        elif kind == "link":
            index = rnd.randrange(6)
            ns.link(
                locations[index],
                "/keep/link-%d-%d.txt" % (seed, step),
                dentry="d-link-%d-%d" % (seed, step),
                txn="t-random-link-%d" % step,
            )
        else:
            if not g_alive:
                continue
            index = rnd.choice(sorted(g_alive))
            g_alive.discard(index)
            ns.unlink("/new/g%d.txt" % index, txn="t-random-unlink-%d" % step)

    target_candidates = [
        i for i, path in locations.items() if path.startswith("/old/")
    ]
    target_index = rnd.choice(target_candidates or list(locations))
    target_path = locations[target_index]
    target_new = "/new/target-%d.txt" % seed
    ns.rename(
        target_path,
        target_new,
        dentry="d-r%d" % target_index,
        txn="t-target-crash",
        crash_at=point,
    )


def run_random_inproc_case(root: Path, seed: int, point: str) -> CaseReport:
    report = CaseReport(
        "random/seed%d/%s/inproc" % (seed, point), "random", point, "inproc", seed, "no-crash"
    )
    ns = DiskNamespace(str(root)).initialize()
    try:
        run_random_sequence(ns, seed, point)
    except CrashInjected as exc:
        report.crash_observed = exc.point
    except Exception as exc:  # noqa: BLE001
        report.problems.append("worker raised %s: %s" % (type(exc).__name__, exc))
        return report
    return _finish_invariant_case(report, root)


def _finish_invariant_case(report: CaseReport, root: Path) -> CaseReport:
    try:
        first = recover_root(str(root), reconcile=True)
        tree_first = _tree_signature(root)
        second = recover_root(str(root), reconcile=True)
        tree_second = _tree_signature(root)
        verified = verify_root(str(root))
    except Exception as exc:  # noqa: BLE001
        report.problems.append("recovery raised %s: %s" % (type(exc).__name__, exc))
        return report
    checks = {
        "alias_count_zero": first["alias_count"] == 0,
        "orphan_inode_count_zero": first["orphan_inode_count"] == 0,
        "missing_backing_zero": not first["missing_backing_inodes"],
        "tree_divergence_zero": not first["tree_divergence"],
        "verify_ok": bool(verified.get("ok")),
        "repeat_signature_equal": first["namespace_signature"]
        == second["namespace_signature"],
        "repeat_tree_equal": tree_first == tree_second,
        "second_recovery_idle": second["repair_count"] == 0,
    }
    report.checks = checks
    report.recovery = {
        "canonical_paths": first["canonical_paths"],
        "repair_count": first["repair_count"],
        "records_read": first["records_read"],
        "committed_transactions": first["committed_transactions"],
        "discarded_transactions": first["discarded_transactions"],
    }
    if not checks["verify_ok"]:
        report.problems.append("verify problems: %s" % verified.get("problems"))
    for name, passed in checks.items():
        if not passed:
            report.problems.append("check failed: %s" % name)
    report.ok = not report.problems
    return report


def random_matrix(count: int = 40, base_dir: Optional[Path] = None) -> Dict[str, Any]:
    base = Path(base_dir) if base_dir else Path(tempfile.mkdtemp(prefix="rename-crash-random-"))
    base.mkdir(parents=True, exist_ok=True)
    cases: List[CaseReport] = []
    points = CrashPoint.FILE_RENAME_POINTS
    for index in range(count):
        root = base / ("random-%04d" % index)
        root.mkdir(parents=True, exist_ok=True)
        point = points[index % len(points)]
        cases.append(run_random_inproc_case(root, seed=1000 + index, point=point))
    failed = [case.to_dict() for case in cases if not case.ok]
    return {
        "base_dir": str(base),
        "total_cases": len(cases),
        "passed": sum(1 for case in cases if case.ok),
        "failed": len(failed),
        "failures": failed,
        "cases": [case.to_dict() for case in cases],
    }


def main(argv: Optional[List[str]] = None) -> int:
    import argparse

    parser = argparse.ArgumentParser(description="Run the rename crash-injection matrix.")
    parser.add_argument("--subprocess", action="store_true", help="use SIGKILL worker processes")
    parser.add_argument("--seeds", type=int, default=1)
    parser.add_argument(
        "--random-cases",
        type=int,
        default=0,
        help="also run N randomized mixed-history in-process crash cases",
    )
    parser.add_argument("--out", default="")
    args = parser.parse_args(argv)

    modes = ("subprocess",) if args.subprocess else ("inproc",)
    report = matrix(modes=modes, seeds=args.seeds)
    if args.random_cases:
        random_report = random_matrix(count=args.random_cases)
        report["random"] = {
            key: random_report[key]
            for key in ("total_cases", "passed", "failed", "base_dir", "failures")
        }
        report["total_cases"] += random_report["total_cases"]
        report["passed"] += random_report["passed"]
        report["failed"] += random_report["failed"]
        report["failures"].extend(random_report["failures"])
    text = json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True)
    if args.out:
        Path(args.out).write_text(text + "\n", encoding="utf-8")
    summary = {key: report[key] for key in ("total_cases", "passed", "failed", "base_dir")}
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    if report["failed"]:
        for failure in report["failures"][:10]:
            print("FAIL", failure["case_id"], failure["problems"])
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
