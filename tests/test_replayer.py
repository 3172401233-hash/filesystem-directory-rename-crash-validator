import contextlib
import io
import json
import unittest
from pathlib import Path

from namespace_replayer import NamespaceReplayer, replay_events, replay_text
from namespace_replayer.cli import main


ROOT = Path(__file__).resolve().parent.parent
EXAMPLE_TRACE = ROOT / "examples" / "rename_crash_trace.json"
INTERLEAVED_TRACE = ROOT / "examples" / "interleaved_rename_crash.json"


def initial_file_events(
    dentry="d-report",
    inode="i-report",
    parent="dir-old",
    name="report.txt",
):
    return [
        {"type": "inode", "inode": inode, "kind": "file", "size": 128},
        {
            "type": "dentry",
            "dentry": dentry,
            "inode": inode,
            "parent": parent,
            "name": name,
        },
        {"type": "fsync", "target": parent},
    ]


def rename_events(
    txn="t-rename",
    dentry="d-report",
    inode="i-report",
    old_parent="dir-old",
    old_name="report.txt",
    new_parent="dir-new",
    new_name="report.txt",
):
    return [
        {
            "type": "rename",
            "dentry": dentry,
            "inode": inode,
            "old_parent": old_parent,
            "old_name": old_name,
            "new_parent": new_parent,
            "new_name": new_name,
            "txn": txn,
        }
    ]


class NamespaceReplayerTests(unittest.TestCase):
    def test_rename_interrupted_keeps_last_safe_parent(self):
        events = initial_file_events() + rename_events(txn="t-interrupted")

        result = replay_events(events)

        self.assertEqual(result.paths, {"/dir-old/report.txt": "i-report"})
        self.assertEqual(len(result.entries), 1)
        entry = result.entries[0]
        self.assertEqual(entry.dentry_id, "d-report")
        self.assertEqual((entry.parent_id, entry.name), ("dir-old", "report.txt"))
        self.assertNotIn("dir-new", {entry.parent_id for entry in result.entries})
        self.assertIn("t-interrupted", result.unsafe_transactions)
        self.assertTrue(result.suppressed_events)
        self.assertEqual(result.duplicate_resolutions, [])

    def test_missing_old_parent_fsync_rolls_back_partial_cross_directory_rename(self):
        events = initial_file_events()
        events += rename_events(txn="t-partial-move")
        events.append({"type": "fsync", "target": "dir-new"})

        result = replay_events(events)

        self.assertEqual(result.paths, {"/dir-old/report.txt": "i-report"})
        self.assertEqual(len(result.entries), 1)
        self.assertIn("t-partial-move", result.unsafe_transactions)

        observed_locations = {
            (item["parent"], item["name"]) for item in result.crash_image
        }
        self.assertIn(("dir-old", "report.txt"), observed_locations)
        self.assertIn(("dir-new", "report.txt"), observed_locations)

        self.assertEqual(len(result.duplicate_resolutions), 1)
        resolution = result.duplicate_resolutions[0]
        self.assertEqual(resolution["dentry"], "d-report")
        self.assertEqual(resolution["resolution"], "partial-rename-rolled-back")
        self.assertEqual(resolution["canonical"]["parent"], "dir-old")
        self.assertEqual(resolution["canonical"]["path"], "/dir-old/report.txt")

        suppressed = next(
            event
            for event in result.suppressed_events
            if event["txn"] == "t-partial-move"
        )
        self.assertIn("dir-old", suppressed["missing_parent_fsync"])
        self.assertNotIn("dir-new", suppressed["missing_parent_fsync"])

    def test_journal_commit_replays_move_when_old_parent_fsync_missing(self):
        events = initial_file_events()
        events += rename_events(txn="t-journal-move")
        events.append({"type": "journal_commit", "txn": "t-journal-move"})
        events.append({"type": "fsync", "target": "dir-new"})

        result = replay_events(events)

        self.assertEqual(result.paths, {"/dir-new/report.txt": "i-report"})
        self.assertEqual(len(result.entries), 1)
        self.assertIn("t-journal-move", result.safe_transactions)
        self.assertNotIn("/dir-old/report.txt", result.paths)

        self.assertEqual(len(result.duplicate_resolutions), 1)
        resolution = result.duplicate_resolutions[0]
        self.assertEqual(resolution["resolution"], "committed-rename-replayed")
        self.assertEqual(resolution["canonical"]["parent"], "dir-new")
        self.assertEqual(resolution["canonical"]["safe_reason"], "journal-commit")

    def test_complete_cross_directory_move_is_unique_and_replay_idempotent(self):
        trace = json.loads(EXAMPLE_TRACE.read_text(encoding="utf-8"))
        events = trace["events"]

        first = replay_events(events)
        second = replay_events(events)

        self.assertEqual(list(first.paths), ["/new/report.txt"])
        self.assertEqual(first.paths["/new/report.txt"], "i-report")
        self.assertEqual(len(first.entries), 1)
        self.assertEqual(first.to_dict(), second.to_dict())

        replayer = NamespaceReplayer()
        self.assertEqual(replayer.apply_events(events), len(events))
        repeated_first = replayer.recover()
        self.assertEqual(replayer.apply_events(events), len(events))
        repeated_second = replayer.recover()

        self.assertEqual(repeated_second.paths, repeated_first.paths)
        self.assertEqual(len(repeated_second.entries), 1)
        self.assertEqual(repeated_second.paths, {"/new/report.txt": "i-report"})

        identified_events = [
            dict(event, event_id="event-%d" % index) for index, event in enumerate(events)
        ]
        identified_replayer = NamespaceReplayer()
        identified_replayer.apply_events(identified_events)
        identified_replayer.apply_events(identified_events)
        identified_result = identified_replayer.recover()
        self.assertEqual(len(identified_result.entries), 1)
        self.assertEqual(identified_result.paths, {"/new/report.txt": "i-report"})

    def test_link_creates_real_hard_link_and_repeated_replay_does_not_alias(self):
        events = [
            {"type": "inode", "inode": "i-file", "kind": "file"},
            {
                "type": "dentry",
                "dentry": "d-original",
                "inode": "i-file",
                "parent": "root",
                "name": "original.txt",
            },
            {"type": "fsync", "target": "root"},
            {
                "type": "link",
                "dentry": "d-link",
                "inode": "i-file",
                "parent": "dir-links",
                "name": "alias.txt",
                "txn": "t-link",
            },
            {"type": "journal_commit", "txn": "t-link"},
            {"type": "fsync", "target": "dir-links", "txn": "t-link"},
        ]

        result = replay_events(events)
        self.assertEqual(
            result.paths,
            {
                "/original.txt": "i-file",
                "/dir-links/alias.txt": "i-file",
            },
        )
        self.assertEqual(
            result.hard_links["i-file"],
            ["/dir-links/alias.txt", "/original.txt"],
        )
        self.assertEqual(len(result.entries), 2)

        repeated = replay_events(events)
        self.assertEqual(repeated.to_dict(), result.to_dict())

    def test_unlink_removes_recovered_dentry_and_is_idempotent(self):
        events = initial_file_events(
            dentry="d-remove",
            inode="i-remove",
            parent="root",
            name="remove-me.txt",
        )
        events.append(
            {
                "type": "unlink",
                "dentry": "d-remove",
                "inode": "i-remove",
                "parent": "root",
                "name": "remove-me.txt",
                "txn": "t-unlink",
            }
        )
        events.append({"type": "journal_commit", "txn": "t-unlink"})
        events.append({"type": "fsync", "target": "root", "txn": "t-unlink"})

        result = replay_events(events)
        self.assertEqual(result.entries, [])
        self.assertEqual(result.paths, {})
        self.assertIn("t-unlink", result.safe_transactions)

        replayer = NamespaceReplayer()
        replayer.apply_events(events)
        replayer.apply_events(events)
        repeated = replayer.recover()
        self.assertEqual(repeated.entries, [])
        self.assertEqual(repeated.paths, {})

    def test_jsonl_input_and_cli_output(self):
        jsonl = "\n".join(
            json.dumps(event) for event in json.loads(EXAMPLE_TRACE.read_text(encoding="utf-8"))["events"]
        )
        result = replay_text(jsonl)
        self.assertEqual(result.paths, {"/new/report.txt": "i-report"})

        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            return_code = main([str(EXAMPLE_TRACE)])

        self.assertEqual(return_code, 0)
        payload = json.loads(output.getvalue())
        self.assertEqual(payload["paths"], {"/new/report.txt": "i-report"})
        self.assertEqual(payload["safe_recovery_point"]["sequence"], 4)

    def test_interleaved_example_has_duplicate_image_but_one_recovered_path(self):
        trace = json.loads(INTERLEAVED_TRACE.read_text(encoding="utf-8"))
        result = replay_events(trace["events"])

        self.assertEqual(result.paths, {"/old/report.txt": "i-report"})
        self.assertEqual(len(result.entries), 1)
        self.assertEqual(
            {
                (item["parent"], item["name"])
                for item in result.crash_image
            },
            {("/old", "report.txt"), ("/new", "report.txt")},
        )
        self.assertEqual(
            result.duplicate_resolutions[0]["resolution"],
            "partial-rename-rolled-back",
        )


if __name__ == "__main__":
    unittest.main()
