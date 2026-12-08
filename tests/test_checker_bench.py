import tempfile
import unittest
from pathlib import Path

from namespace_replayer.bench import bench_checker_overhead, bench_memory
from namespace_replayer.checker import ContinuousChecker


class ContinuousCheckerTests(unittest.TestCase):
    def test_mirror_tracks_rename_cycle_without_violations(self):
        with tempfile.TemporaryDirectory(prefix="checker-") as tmp:
            root = Path(tmp)
            (root / "a").mkdir()
            (root / "b").mkdir()
            source = root / "a" / "f.txt"
            target = root / "b" / "f.txt"
            source.write_bytes(b"x")
            checker = ContinuousChecker(root=str(root), scan_every=7)
            checker.observe_create("/a/f.txt", "d-f", "i-f")
            current, other = source, target
            old_label, new_label = "/a/f.txt", "/b/f.txt"
            for index in range(30):
                current.rename(other)
                checker.observe_rename(old_label, new_label, "d-f", "i-f")
                current, other = other, current
                old_label, new_label = new_label, old_label
            entries = checker.full_scan()
            self.assertEqual(checker.stats.violations, [])
            self.assertEqual(checker.alias_count(), 0)
            self.assertEqual(checker.orphan_count(), 0)
            self.assertGreaterEqual(entries, 1)

    def test_double_binding_is_detected(self):
        checker = ContinuousChecker()
        checker.observe_create("/a/f.txt", "d1", "i1")
        checker.observe_create("/a/f.txt", "d2", "i2")
        self.assertTrue(any("double-bound" in problem for problem in checker.stats.violations))


class BenchmarkSmokeTests(unittest.TestCase):
    def test_overhead_benchmark_reports_no_checker_violations(self):
        report = bench_checker_overhead(operations=3000, rounds=2, slots=16)
        self.assertEqual(report["rename_cycle"]["checker_violation_count"], 0)
        self.assertEqual(report["atomic_publish"]["checker_violation_count"], 0)
        # Loose regression guard for the instrumentation cost; the strict
        # 10% gate is enforced by `python -m namespace_replayer.bench --strict`
        # with the full workload on an idle machine.
        self.assertLess(report["atomic_publish"]["overhead_min_ratio"], 1.0)

    def test_memory_probe_small_wal(self):
        report = bench_memory(cycles=2000)
        self.assertTrue(report["correct"])
        self.assertEqual(report["alias_count"], 0)
        self.assertEqual(report["orphan_inode_count"], 0)
        self.assertLess(report["peak_rss_mb"], 200.0)


if __name__ == "__main__":
    unittest.main()
