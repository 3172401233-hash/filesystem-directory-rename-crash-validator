"""Line-streaming recovery for large JSONL event traces.

The batch entry point (:func:`namespace_replayer.replayer.replay_events`)
keeps every parsed event because the audit pass needs the raw sequence.  This
module is the bounded-memory path for very large traces: each input line is
parsed once, only the compact mutation/evidence structures survive, and the
recovery orchestration is the same ``_recover_prepared`` engine used by the
batch path, so results stay identical.

Memory usage is proportional to the recovered namespace plus the compact
transaction evidence index; raw JSON lines and parsed event dicts are released
as the stream advances.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional

from .replayer import (
    Event,
    MUTATION_KINDS,
    PreparedLog,
    RecoveryPolicy,
    RecoveryResult,
    _crash_image_from_effects,
    _fsync_target,
    _inode_id,
    _mutation_from_event,
    _recover_prepared,
    _scan_observations,
    _text,
    _txn_id,
    normalize_event_kind,
)


class PreparedLogBuilder:
    """Incrementally build a :class:`PreparedLog` from event dicts."""

    def __init__(self) -> None:
        self.mutations: List[Any] = []
        self.commits: Dict[str, int] = {}
        self.barriers: Dict[str, List[int]] = {}
        self.inodes: Dict[str, Dict[str, Any]] = {}
        self.warnings: List[str] = []
        self.scan_observations: List[Dict[str, Any]] = []
        self.event_count = 0

    def add(self, raw: Dict[str, Any]) -> None:
        if not isinstance(raw, dict):
            raise TypeError("each event must be a dict")
        seq = self.event_count
        self.event_count += 1
        kind = normalize_event_kind(raw.get("type") or raw.get("event"))
        if kind is None:
            raise ValueError(
                "unknown event type: %r" % (raw.get("type") or raw.get("event"),)
            )
        if kind == "journal":
            action = _text(raw.get("action"))
            if action is not None and action.lower() in {"commit", "committed"}:
                kind = "commit"

        if kind == "inode":
            inode_id = _inode_id(raw) or _text(raw.get("id"))
            if not inode_id:
                self.warnings.append("event %d (inode) has no inode id" % seq)
            else:
                self.inodes[inode_id] = {
                    "inode": inode_id,
                    "kind": _text(raw.get("kind") or raw.get("inode_type") or raw.get("type"))
                    or "unknown",
                    "size": raw.get("size"),
                    "nlink": raw.get("nlink", raw.get("link_count")),
                }
        elif kind == "commit":
            txn_id = _txn_id(raw) or _text(raw.get("txn"))
            if not txn_id:
                self.warnings.append("event %d (journal_commit) has no txn id" % seq)
            else:
                self.commits.setdefault(txn_id, seq)
        elif kind == "fsync":
            target = _fsync_target(raw)
            if not target:
                self.warnings.append("event %d (fsync) has no parent/directory target" % seq)
            else:
                self.barriers.setdefault(target, []).append(seq)
        elif kind == "scan":
            self.scan_observations.extend(_scan_observations(raw))
        elif kind in MUTATION_KINDS:
            event = Event(seq, raw, kind, None, _txn_id(raw))
            self.mutations.append(_mutation_from_event(event))

    def build(self) -> PreparedLog:
        return PreparedLog(
            mutations=self.mutations,
            commits=self.commits,
            barriers=self.barriers,
            inodes=self.inodes,
            warnings=self.warnings,
        )


def recover_event_stream(
    events: Iterable[Dict[str, Any]], policy: Optional[RecoveryPolicy] = None
) -> RecoveryResult:
    """Recover from any iterable of event dicts without retaining raw events."""
    builder = PreparedLogBuilder()
    for event in events:
        builder.add(event)
    prepared = builder.build()
    effect_streams = [(mutation.seq, mutation.effects) for mutation in prepared.mutations]
    observed = list(builder.scan_observations)
    observed.extend(_crash_image_from_effects(effect_streams, prepared.barriers))
    return _recover_prepared(
        prepared,
        builder.event_count - 1,
        policy or RecoveryPolicy(),
        observed,
    )


def iter_jsonl_events(text_stream: Iterable[str]) -> Iterable[Dict[str, Any]]:
    for line_number, line in enumerate(text_stream, start=1):
        line = line.strip()
        if not line:
            continue
        try:
            event = json.loads(line)
        except json.JSONDecodeError as exc:
            raise ValueError("invalid JSONL on line %d: %s" % (line_number, exc))
        if not isinstance(event, dict):
            raise ValueError("JSONL line %d must contain an event object" % line_number)
        yield event


def recover_jsonl_file(
    path: str, policy: Optional[RecoveryPolicy] = None
) -> RecoveryResult:
    """Stream a JSONL trace file through the bounded-memory recovery path."""
    with Path(path).open("r", encoding="utf-8") as handle:
        return recover_event_stream(iter_jsonl_events(handle), policy)
