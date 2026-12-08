import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from namespace_replayer import replay_events
from namespace_replayer.streaming import (
    recover_event_stream,
    recover_jsonl_file,
)


REPO_ROOT = Path(__file__).resolve().parent.parent


class StreamingRecoveryTests(unittest.TestCase):
    def test_stream_matches_batch_on_examples(self):
        for name in (
            "rename_crash_trace.json",
            "interleaved_rename_crash.json",
            "orphan_inode_crash.json",
            "directory_rename_crash.json",
        ):
            with self.subTest(example=name):
                events = json.loads((REPO_ROOT / "examples" / name).read_text())["events"]
                batch = replay_events(events).to_dict()
                streamed = recover_event_stream(iter(events)).to_dict()
                self.assertEqual(streamed["paths"], batch["paths"])
                self.assertEqual(
                    streamed["invariant_report"], batch["invariant_report"]
                )
                self.assertEqual(
                    streamed["duplicate_resolutions"], batch["duplicate_resolutions"]
                )

    def test_recover_jsonl_file_line_by_line(self):
        events = [
            {"type": "inode", "inode": "i1", "kind": "file"},
            {"type": "dentry", "dentry": "d1", "inode": "i1", "parent": "/old", "name": "a.txt"},
            {"type": "fsync", "target": "/old"},
            {"type": "rename", "dentry": "d1", "inode": "i1",
             "old_parent": "/old", "old_name": "a.txt",
             "new_parent": "/new", "new_name": "a.txt", "txn": "t1"},
            {"type": "journal_commit", "txn": "t1"},
        ]
        with tempfile.TemporaryDirectory(prefix="stream-") as tmp:
            path = Path(tmp) / "trace.jsonl"
            path.write_text("\n".join(json.dumps(event) for event in events) + "\n")
            result = recover_jsonl_file(str(path))
            self.assertEqual(result.paths, {"/new/a.txt": "i1"})
            self.assertEqual(result.invariant_report["alias_count"], 0)
            self.assertEqual(result.invariant_report["orphan_inode_count"], 0)

    def test_large_wal_recovery_uses_bounded_memory(self):
        command = [
            sys.executable,
            "-m",
            "namespace_replayer.bench",
            "memory",
            "--cycles",
            "60000",
        ]
        proc = subprocess.run(
            command, cwd=str(REPO_ROOT), capture_output=True, text=True, timeout=120
        )
        self.assertEqual(proc.returncode, 0, proc.stderr[-2000:])
        payload = json.loads(proc.stdout)["memory"]
        self.assertTrue(payload["correct"], payload)
        self.assertEqual(payload["alias_count"], 0)
        self.assertEqual(payload["orphan_inode_count"], 0)
        self.assertLess(
            payload["peak_rss_mb"],
            160.0,
            "streaming recovery peak RSS %.1f MB exceeds bound" % payload["peak_rss_mb"],
        )


if __name__ == "__main__":
    unittest.main()
