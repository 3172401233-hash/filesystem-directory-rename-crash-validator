import json
import unittest
from pathlib import Path

from namespace_replayer import replay_events
from namespace_replayer.cli import main as cli_main
import contextlib
import io


ROOT = Path(__file__).resolve().parent.parent


class InvariantAndExampleTests(unittest.TestCase):
    def _events(self, name):
        return json.loads((ROOT / "examples" / name).read_text(encoding="utf-8"))["events"]

    def test_orphan_inode_trace_reconnects_with_zero_final_orphans(self):
        result = replay_events(self._events("orphan_inode_crash.json"))
        self.assertEqual(
            result.paths,
            {"/old/ghost.txt": "i-ghost", "/old/keep.txt": "i-other"},
        )
        report = result.invariant_report
        self.assertEqual(report["alias_count"], 0)
        self.assertEqual(report["orphan_inode_count"], 0)
        self.assertEqual(report["crash_orphan_inode_count"], 1)
        reconciliation = result.orphan_reconciliations[0]
        self.assertEqual(reconciliation["inode"], "i-ghost")
        self.assertEqual(reconciliation["resolution"], "reconnected-by-recovery")
        self.assertEqual(reconciliation["canonical_paths"], ["/old/ghost.txt"])
        # Repeated recovery is byte-identical.
        self.assertEqual(replay_events(self._events("orphan_inode_crash.json")).to_dict(),
                         result.to_dict())

    def test_directory_rename_rewrites_whole_subtree(self):
        result = replay_events(self._events("directory_rename_crash.json"))
        self.assertEqual(
            result.paths,
            {
                "/project-v2": "i-proj",
                "/project-v2/a.txt": "i-a",
                "/project-v2/sub/b.txt": "i-b",
            },
        )
        self.assertEqual(result.invariant_report["alias_count"], 0)
        self.assertEqual(result.invariant_report["orphan_inode_count"], 0)
        self.assertNotIn("/proj/a.txt", result.paths)

    def test_known_examples_still_meet_platform_contract(self):
        interleaved = replay_events(self._events("interleaved_rename_crash.json"))
        self.assertEqual(interleaved.paths, {"/old/report.txt": "i-report"})
        self.assertEqual(
            interleaved.duplicate_resolutions[0]["resolution"],
            "partial-rename-rolled-back",
        )
        trace = replay_events(self._events("rename_crash_trace.json"))
        self.assertEqual(trace.paths, {"/new/report.txt": "i-report"})
        self.assertEqual(trace.safe_sequence, 4)

    def test_cli_stream_flag_on_jsonl(self):
        events = self._events("rename_crash_trace.json")
        jsonl = "\n".join(json.dumps(event) for event in events) + "\n"
        jsonl_path = ROOT / "examples" / "rename_crash_trace.jsonl"
        try:
            jsonl_path.write_text(jsonl, encoding="utf-8")
            output = io.StringIO()
            with contextlib.redirect_stdout(output):
                return_code = cli_main([str(jsonl_path), "--stream"])
            self.assertEqual(return_code, 0)
            payload = json.loads(output.getvalue())
            self.assertEqual(payload["paths"], {"/new/report.txt": "i-report"})
            self.assertEqual(payload["invariant_report"]["alias_count"], 0)
        finally:
            jsonl_path.unlink(missing_ok=True)

    def test_cli_emits_invariant_report_for_examples(self):
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            return_code = cli_main([str(ROOT / "examples" / "orphan_inode_crash.json")])
        self.assertEqual(return_code, 0)
        payload = json.loads(output.getvalue())
        self.assertIn("invariant_report", payload)
        self.assertEqual(payload["invariant_report"]["orphan_inode_count"], 0)


if __name__ == "__main__":
    unittest.main()
