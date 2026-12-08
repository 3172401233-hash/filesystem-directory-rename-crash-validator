"""Command-line interface for the namespace replayer."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Optional, Sequence

from .replayer import RecoveryPolicy, replay_text
from .streaming import iter_jsonl_events, recover_event_stream, recover_jsonl_file


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m namespace_replayer",
        description="Replay rename/link/unlink/journal/fsync events into one crash-safe namespace.",
    )
    parser.add_argument(
        "events",
        nargs="?",
        help="JSON array/object or JSONL event file. Reads stdin when omitted.",
    )
    parser.add_argument("--indent", type=int, default=2, help="JSON output indentation.")
    parser.add_argument(
        "--no-journal-commit",
        action="store_true",
        help="Ignore journal commits and require complete parent fsync barriers.",
    )
    parser.add_argument(
        "--no-parent-fsync",
        action="store_true",
        help="Ignore fsync barriers and require durable journal commits.",
    )
    parser.add_argument(
        "--stream",
        action="store_true",
        help="Stream JSONL input line by line (bounded raw-event memory).",
    )
    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    policy = RecoveryPolicy(
        journal_commit_is_safe=not args.no_journal_commit,
        all_parent_fsync_is_safe=not args.no_parent_fsync,
    )

    try:
        if args.stream:
            if args.events:
                result = recover_jsonl_file(args.events, policy)
            else:
                result = recover_event_stream(iter_jsonl_events(sys.stdin), policy)
        elif args.events:
            try:
                text = Path(args.events).read_text(encoding="utf-8")
            except OSError as exc:
                print("error: cannot read %s: %s" % (args.events, exc), file=sys.stderr)
                return 2
            result = replay_text(text, policy)
        else:
            result = replay_text(sys.stdin.read(), policy)
    except (ValueError, json.JSONDecodeError) as exc:
        print("error: %s" % exc, file=sys.stderr)
        return 2

    json.dump(result.to_dict(), sys.stdout, ensure_ascii=False, indent=args.indent)
    sys.stdout.write("\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
