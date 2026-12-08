"""Namespace replay toolkit for crash-safe directory rename recovery."""

from .replayer import (
    NamespaceEntry,
    NamespaceReplayer,
    RecoveryPolicy,
    RecoveryResult,
    build_invariant_audit,
    load_events_from_text,
    replay_events,
    replay_text,
)
from .streaming import (
    PreparedLogBuilder,
    recover_event_stream,
    recover_jsonl_file,
)

__all__ = [
    "NamespaceEntry",
    "NamespaceReplayer",
    "RecoveryPolicy",
    "RecoveryResult",
    "build_invariant_audit",
    "load_events_from_text",
    "replay_events",
    "replay_text",
    "PreparedLogBuilder",
    "recover_event_stream",
    "recover_jsonl_file",
]

__version__ = "2.1.0"
