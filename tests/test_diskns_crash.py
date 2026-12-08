import json
import tempfile
import unittest
from pathlib import Path

from namespace_replayer.crashlab import (
    matrix,
    random_matrix,
    run_subprocess_case,
)
from namespace_replayer.diskns import CrashPoint, DiskNamespace, recover_root


REPO_ROOT = Path(__file__).resolve().parent.parent


class DiskCrashInjectionTests(unittest.TestCase):
    def test_inproc_matrix_covers_every_protocol_point(self):
        report = matrix(modes=("inproc",), seeds=1)
        self.assertEqual(
            report["failed"],
            0,
            json.dumps(report["failures"][:3], ensure_ascii=False, indent=2),
        )
        # 6 file-rename points + 4 directory-rename points + 6 mixed points.
        self.assertGreaterEqual(report["total_cases"], 16)
        points_seen = {
            case["point"] for case in report["cases"] if case["scenario"] == "single-file"
        }
        self.assertEqual(set(CrashPoint.FILE_RENAME_POINTS), points_seen)

    def test_subprocess_sigkill_at_every_file_rename_point(self):
        with tempfile.TemporaryDirectory(prefix="diskcrash-sigkill-") as tmp:
            for point in CrashPoint.FILE_RENAME_POINTS:
                with self.subTest(point=point):
                    root = Path(tmp) / point.replace("-", "_")
                    root.mkdir()
                    case = run_subprocess_case(root, "single-file", point)
                    self.assertTrue(
                        case.ok,
                        "point %s problems: %s" % (point, case.problems),
                    )
                    self.assertIn("SIGKILL", case.crash_observed)
                    self.assertTrue(case.checks["expected_namespace"])
                    self.assertTrue(case.checks["alias_count_zero"])
                    self.assertTrue(case.checks["orphan_inode_count_zero"])
                    self.assertTrue(case.checks["repeat_signature_equal"])
                    self.assertTrue(case.checks["second_recovery_idle"])

    def test_subprocess_sigkill_directory_rename_points(self):
        with tempfile.TemporaryDirectory(prefix="diskcrash-dir-") as tmp:
            for point in CrashPoint.DIR_RENAME_POINTS:
                with self.subTest(point=point):
                    root = Path(tmp) / point.replace("-", "_")
                    root.mkdir()
                    case = run_subprocess_case(root, "directory", point)
                    self.assertTrue(case.ok, case.problems)
                    self.assertIn("SIGKILL", case.crash_observed)

    def test_random_mixed_histories(self):
        report = random_matrix(count=12)
        self.assertEqual(
            report["failed"], 0, json.dumps(report["failures"][:3], indent=2)
        )

    def test_rollback_repairs_orphan_and_alias_physically(self):
        with tempfile.TemporaryDirectory(prefix="diskcrash-repair-") as tmp:
            root = Path(tmp) / "root"
            root.mkdir()
            ns = DiskNamespace(str(root)).initialize()
            ns.create_file(
                "/old/report.txt", b"payload", inode_id="i-report", dentry="d-report"
            )
            # Crash after the old dentry was unlinked but before commit: the
            # tree has only the new entry and the inode backing file survives.
            with self.assertRaises(Exception):
                ns.rename(
                    "/old/report.txt",
                    "/new/report.txt",
                    dentry="d-report",
                    txn="t-crash",
                    crash_at=CrashPoint.AFTER_OLD_UNLINK,
                )

            self.assertTrue((root / "inodes" / "i-report.data").exists())
            self.assertFalse((root / "tree" / "old" / "report.txt").exists())
            self.assertTrue((root / "tree" / "new" / "report.txt").exists())

            first = recover_root(str(root), reconcile=True)
            self.assertEqual(first["canonical_paths"], {"/old/report.txt": "i-report"})
            self.assertEqual(first["alias_count"], 0)
            self.assertEqual(first["orphan_inode_count"], 0)
            self.assertEqual(first["tree_divergence"], [])
            relinks = [a for a in first["repair_actions"] if a["action"] == "relink"]
            removes = [a for a in first["repair_actions"] if a["action"] == "remove-stale"]
            self.assertTrue(relinks, "old dentry must be relinked from inode store")
            self.assertTrue(removes, "stale new alias must be removed")
            self.assertTrue((root / "tree" / "old" / "report.txt").exists())
            self.assertFalse((root / "tree" / "new" / "report.txt").exists())

            second = recover_root(str(root), reconcile=True)
            self.assertEqual(
                second["namespace_signature"], first["namespace_signature"]
            )
            self.assertEqual(second["repair_count"], 0)

    def test_committed_rename_forward_recovers_after_crash(self):
        with tempfile.TemporaryDirectory(prefix="diskcrash-commit-") as tmp:
            root = Path(tmp) / "root"
            root.mkdir()
            ns = DiskNamespace(str(root)).initialize()
            ns.create_file(
                "/old/report.txt", b"payload", inode_id="i-report", dentry="d-report"
            )
            with self.assertRaises(Exception):
                ns.rename(
                    "/old/report.txt",
                    "/new/report.txt",
                    dentry="d-report",
                    txn="t-committed",
                    crash_at=CrashPoint.AFTER_COMMIT,
                )
            report = recover_root(str(root), reconcile=True)
            self.assertEqual(report["canonical_paths"], {"/new/report.txt": "i-report"})
            self.assertIn("t-committed", report["committed_transactions"])
            self.assertEqual(report["tree_divergence"], [])


if __name__ == "__main__":
    unittest.main()
