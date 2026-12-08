"""Crash-safe namespace replay for rename, link and unlink traces.

The replayer treats an event stream as ordered evidence.  A namespace
mutation is only replayed after its transaction has reached a recovery point:
either its journal commit is durable, or fsync barriers cover every parent
directory touched by the transaction.  Stable dentry ids are used to collapse
stale directory images left by an interrupted cross-directory rename.
"""

from __future__ import annotations

import json
import posixpath
from collections.abc import Iterable as IterableABC
from dataclasses import dataclass, field
from typing import Any, Dict, Iterable, List, Optional, Set, Tuple


SCHEMA_VERSION = "1.0"

ROOT_PARENTS = frozenset(
    {"", "/", ".", "root", "ROOT", "Root", "dir-root", "root-dir", "inode-root"}
)
MUTATION_KINDS = frozenset({"dentry", "link", "rename", "unlink"})


@dataclass(frozen=True)
class RecoveryPolicy:
    """Durability rules used while deciding which transactions are recoverable."""

    journal_commit_is_safe: bool = True
    all_parent_fsync_is_safe: bool = True


@dataclass
class NamespaceEntry:
    dentry_id: str
    inode_id: Optional[str]
    parent_id: str
    name: str
    path: str
    seq: int
    txn_id: str
    safe_reason: str
    safe_seq: int

    def to_dict(self) -> Dict[str, Any]:
        return {
            "dentry": self.dentry_id,
            "inode": self.inode_id,
            "parent": self.parent_id,
            "name": self.name,
            "path": self.path,
            "seq": self.seq,
            "txn": self.txn_id,
            "safe_reason": self.safe_reason,
            "safe_seq": self.safe_seq,
        }


@dataclass
class RecoveryResult:
    entries: List[NamespaceEntry]
    namespace: Dict[str, Dict[str, str]]
    paths: Dict[str, Optional[str]]
    inodes: Dict[str, Dict[str, Any]]
    hard_links: Dict[str, List[str]]
    safe_sequence: int
    last_event_sequence: int
    safe_transactions: List[str]
    unsafe_transactions: List[str]
    suppressed_events: List[Dict[str, Any]]
    duplicate_resolutions: List[Dict[str, Any]]
    crash_image: List[Dict[str, Any]]
    warnings: List[str]
    invariant_report: Dict[str, Any] = field(default_factory=dict)
    orphan_reconciliations: List[Dict[str, Any]] = field(default_factory=list)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "schema_version": SCHEMA_VERSION,
            "safe_recovery_point": {
                "sequence": self.safe_sequence,
                "last_event_sequence": self.last_event_sequence,
                "rule": (
                    "A transaction is recoverable after a durable journal commit "
                    "or after fsync barriers cover every affected parent directory."
                ),
            },
            "entries": [entry.to_dict() for entry in self.entries],
            "namespace": self.namespace,
            "paths": self.paths,
            "hard_links": self.hard_links,
            "inodes": self.inodes,
            "safe_transactions": self.safe_transactions,
            "unsafe_transactions": self.unsafe_transactions,
            "suppressed_events": self.suppressed_events,
            "duplicate_resolutions": self.duplicate_resolutions,
            "crash_image": self.crash_image,
            "warnings": self.warnings,
            "invariant_report": self.invariant_report,
            "orphan_reconciliations": self.orphan_reconciliations,
        }

    def inode_at(self, path: str) -> Optional[str]:
        return self.paths.get(posixpath.normpath(path))


@dataclass
class Event:
    seq: int
    raw: Dict[str, Any]
    kind: str
    event_id: Optional[str]
    txn_id: Optional[str]


@dataclass
class Effect:
    action: str
    parent: Optional[str]
    name: Optional[str]
    dentry_id: Optional[str]
    inode_id: Optional[str]


@dataclass
class Mutation:
    seq: int
    kind: str
    txn_id: str
    dentry_id: Optional[str]
    inode_id: Optional[str]
    effects: List[Effect]
    is_directory: bool = False


@dataclass
class TxnInfo:
    txn_id: str
    mutations: List[Mutation] = field(default_factory=list)
    directories: Set[str] = field(default_factory=set)
    max_sequence_by_dir: Dict[str, int] = field(default_factory=dict)


@dataclass
class PreparedLog:
    mutations: List[Mutation]
    commits: Dict[str, int]
    barriers: Dict[str, List[int]]
    inodes: Dict[str, Dict[str, Any]]
    warnings: List[str]


@dataclass
class Record:
    dentry_id: str
    inode_id: Optional[str]
    parent: str
    name: str
    seq: int
    txn_id: str
    safe_reason: str
    safe_seq: int


class NamespaceState:
    def __init__(self) -> None:
        self.records: Dict[str, Record] = {}
        self.keys: Dict[Tuple[str, str], str] = {}
        self.directory_inodes: Dict[str, str] = {}

    def upsert(self, record: Record) -> None:
        previous = self.records.get(record.dentry_id)
        if previous is not None:
            previous_key = (previous.parent, previous.name)
            if self.keys.get(previous_key) == record.dentry_id:
                del self.keys[previous_key]

        target_key = (record.parent, record.name)
        occupant = self.keys.get(target_key)
        if occupant is not None and occupant != record.dentry_id:
            self.delete_dentry(occupant)

        self.records[record.dentry_id] = record
        self.keys[target_key] = record.dentry_id
        if record.inode_id is not None:
            self.directory_inodes[record.inode_id] = record.dentry_id

    def remove_key(self, parent: str, name: str, dentry_id: Optional[str] = None) -> None:
        key = (parent, name)
        occupant = self.keys.get(key)
        if occupant is None:
            return
        if dentry_id is not None and occupant != dentry_id:
            return
        del self.keys[key]

    def unlink_key(self, parent: str, name: str, dentry_id: Optional[str] = None) -> None:
        key = (parent, name)
        occupant = self.keys.get(key)
        if occupant is None:
            return
        if dentry_id is not None and occupant != dentry_id:
            return
        self.delete_dentry(occupant)

    def delete_dentry(self, dentry_id: str) -> None:
        record = self.records.pop(dentry_id, None)
        if record is None:
            return
        key = (record.parent, record.name)
        if self.keys.get(key) == dentry_id:
            del self.keys[key]

    def rewrite_directory_prefix(self, old_dir: str, new_dir: str) -> int:
        """Move every dentry beneath a renamed directory to the new prefix.

        A directory rename moves the whole subtree.  Event traces usually keep
        child records keyed by their absolute parent path, so after the
        directory dentry moves, descendant ``parent`` strings must be rewritten
        or path resolution would report children under the stale prefix.
        Returns the number of rewritten records.
        """
        old_prefix = old_dir.rstrip("/") or "/"
        new_prefix = new_dir.rstrip("/") or "/"
        if old_prefix == new_prefix:
            return 0
        rewritten = 0
        for record in self.records.values():
            parent = record.parent
            normalized_parent = parent.rstrip("/") if parent not in ROOT_PARENTS else ""
            if normalized_parent == old_prefix:
                record.parent = new_prefix
                rewritten += 1
            elif normalized_parent.startswith(old_prefix + "/"):
                record.parent = new_prefix + normalized_parent[len(old_prefix):]
                rewritten += 1
        return rewritten


def normalize_event_kind(value: Any) -> Optional[str]:
    if not isinstance(value, str):
        return None
    key = value.strip().lower().replace("-", "_").replace(" ", "_")
    aliases = {
        "dentry": "dentry",
        "dentry_event": "dentry",
        "directory_entry": "dentry",
        "entry": "dentry",
        "create": "dentry",
        "inode": "inode",
        "inode_event": "inode",
        "metadata": "inode",
        "link": "link",
        "hard_link": "link",
        "hardlink": "link",
        "rename": "rename",
        "rename_event": "rename",
        "move": "rename",
        "mv": "rename",
        "unlink": "unlink",
        "unlink_event": "unlink",
        "remove": "unlink",
        "rm": "unlink",
        "delete": "unlink",
        "journal_commit": "commit",
        "journal_commit_event": "commit",
        "commit": "commit",
        "transaction_commit": "commit",
        "journal": "journal",
        "fsync": "fsync",
        "directory_fsync": "fsync",
        "fdatasync": "fsync",
        "sync": "fsync",
        "scan": "scan",
        "crash_scan": "scan",
        "directory_scan": "scan",
        "disk_scan": "scan",
    }
    return aliases.get(key)


def _text(value: Any) -> Optional[str]:
    if value is None:
        return None
    if isinstance(value, str):
        return value
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (int, float)):
        return str(value)
    if isinstance(value, dict):
        for key in ("id", "dentry", "inode", "parent", "path", "name"):
            if value.get(key) is not None:
                return _text(value[key])
    if isinstance(value, (list, tuple)) and value:
        return _text(value[0])
    return str(value)


def _pick(event: Dict[str, Any], keys: Tuple[str, ...]) -> Any:
    for key in keys:
        if key in event and event[key] is not None:
            return event[key]
    return None


def _dentry_id(event: Dict[str, Any]) -> Optional[str]:
    return _text(_pick(event, ("dentry", "dentry_id", "dentry_object", "source_dentry")))


def _inode_id(event: Dict[str, Any]) -> Optional[str]:
    return _text(_pick(event, ("inode", "inode_id", "ino", "inode_number")))


def _txn_id(event: Dict[str, Any]) -> Optional[str]:
    return _text(_pick(event, ("txn", "txn_id", "transaction", "transaction_id")))


DIRECTORY_KIND_WORDS = frozenset({"directory", "dir", "folder", "d"})


def _raw_says_directory(raw: Dict[str, Any]) -> bool:
    flag = raw.get("is_directory", raw.get("directory", raw.get("is_dir")))
    if isinstance(flag, bool):
        return flag
    if isinstance(flag, str) and flag.strip().lower() in {"true", "1", "yes", "y"}:
        return True
    kind = _text(_pick(raw, ("kind", "inode_kind", "inode_type", "type", "object_type")))
    if kind is not None and kind.strip().lower() in DIRECTORY_KIND_WORDS:
        return True
    return False


def _absolute_parent(parent: Optional[str], name: Optional[str]) -> str:
    if not parent or parent in ROOT_PARENTS:
        return "/" + (name or "")
    if parent.startswith("/"):
        return posixpath.normpath(posixpath.join(parent, name or ""))
    return posixpath.normpath("/" + parent + "/" + (name or ""))


def _endpoint(
    event: Dict[str, Any],
    parent_keys: Tuple[str, ...],
    name_keys: Tuple[str, ...],
    path_keys: Tuple[str, ...] = (),
    nested_keys: Tuple[str, ...] = (),
) -> Tuple[Optional[str], Optional[str]]:
    for nested_key in nested_keys:
        nested = event.get(nested_key)
        if isinstance(nested, dict):
            parent = _text(
                nested.get("parent")
                or nested.get("parent_id")
                or nested.get("directory")
                or nested.get("dir")
            )
            name = _text(nested.get("name") or nested.get("filename"))
            path = _text(nested.get("path"))
            if path:
                parent = parent or posixpath.dirname(path) or "/"
                name = name or posixpath.basename(path)
            if parent and name:
                return parent, name
        elif isinstance(nested, str):
            return posixpath.dirname(nested) or "/", posixpath.basename(nested)

    parent = _text(_pick(event, parent_keys))
    name = _text(_pick(event, name_keys))
    path = _text(_pick(event, path_keys))
    if path:
        if not parent:
            parent = posixpath.dirname(path) or "/"
        if not name:
            name = posixpath.basename(path)
    return parent, name


def _fsync_target(event: Dict[str, Any]) -> Optional[str]:
    value = _pick(event, ("target", "directory", "parent", "dir", "path", "fd"))
    if isinstance(value, dict):
        return _text(
            value.get("parent")
            or value.get("directory")
            or value.get("inode")
            or value.get("id")
            or value.get("path")
        )
    return _text(value)


def _effects(event: Event) -> List[Effect]:
    raw = event.raw
    kind = event.kind

    if kind in ("dentry", "link"):
        parent, name = _endpoint(
            raw,
            ("parent", "parent_id", "directory", "dir"),
            ("name", "dentry_name", "filename"),
            ("path",),
        )
        dentry_id = _dentry_id(raw)
        if not dentry_id:
            raise ValueError("event %d (%s) requires a dentry id" % (event.seq, kind))
        if not parent or not name:
            raise ValueError(
                "event %d (%s) requires parent and name" % (event.seq, kind)
            )
        return [Effect("upsert", parent, name, dentry_id, _inode_id(raw))]

    if kind == "rename":
        old_parent, old_name = _endpoint(
            raw,
            ("old_parent", "from_parent", "source_parent", "old_directory", "source_directory"),
            ("old_name", "from_name", "source_name", "old_filename", "source_filename"),
            ("old_path", "from_path", "source_path"),
            ("source", "from", "old_source"),
        )
        new_parent, new_name = _endpoint(
            raw,
            ("new_parent", "to_parent", "target_parent", "new_directory", "target_directory", "parent", "directory"),
            ("new_name", "to_name", "target_name", "new_filename", "target_filename", "name"),
            ("new_path", "to_path", "target_path"),
            ("target", "to", "new_target"),
        )
        if not old_parent or not old_name:
            raise ValueError("event %d (rename) requires old_parent and old_name" % event.seq)
        if not new_parent or not new_name:
            raise ValueError("event %d (rename) requires new_parent and new_name" % event.seq)
        dentry_id = _dentry_id(raw)
        if not dentry_id:
            raise ValueError("event %d (rename) requires dentry id" % event.seq)
        inode_id = _inode_id(raw)
        return [
            Effect("remove", old_parent, old_name, dentry_id, inode_id),
            Effect("upsert", new_parent, new_name, dentry_id, inode_id),
        ]

    if kind == "unlink":
        parent, name = _endpoint(
            raw,
            ("parent", "parent_id", "directory", "dir", "old_parent"),
            ("name", "dentry_name", "filename", "old_name"),
            ("path", "old_path"),
        )
        dentry_id = _dentry_id(raw)
        if parent and name:
            return [Effect("remove", parent, name, dentry_id, _inode_id(raw))]
        if dentry_id:
            return [Effect("remove", None, None, dentry_id, _inode_id(raw))]
        raise ValueError("event %d (unlink) requires parent/name or dentry" % event.seq)

    return []


def _prepare(events: List[Event]) -> PreparedLog:
    mutations: List[Mutation] = []
    commits: Dict[str, int] = {}
    barriers: Dict[str, List[int]] = {}
    inodes: Dict[str, Dict[str, Any]] = {}
    warnings: List[str] = []

    for event in events:
        raw = event.raw
        if event.kind == "inode":
            inode_id = _inode_id(raw) or _text(raw.get("id"))
            if not inode_id:
                warnings.append("event %d (inode) has no inode id" % event.seq)
                continue
            inodes[inode_id] = {
                "inode": inode_id,
                "kind": _text(_pick(raw, ("kind", "inode_type", "type"))) or "unknown",
                "size": raw.get("size"),
                "nlink": raw.get("nlink", raw.get("link_count")),
            }
        elif event.kind == "commit":
            txn_id = event.txn_id or _txn_id(raw)
            if not txn_id:
                warnings.append("event %d (journal_commit) has no txn id" % event.seq)
            else:
                commits.setdefault(txn_id, event.seq)
        elif event.kind == "fsync":
            target = _fsync_target(raw)
            if not target:
                warnings.append("event %d (fsync) has no parent/directory target" % event.seq)
            else:
                barriers.setdefault(target, []).append(event.seq)
        elif event.kind in MUTATION_KINDS:
            mutations.append(_mutation_from_event(event))

    return PreparedLog(mutations, commits, barriers, inodes, warnings)


def _mutation_from_event(event: Event) -> Mutation:
    raw = event.raw
    return Mutation(
        seq=event.seq,
        kind=event.kind,
        txn_id=event.txn_id or "__event_%d" % event.seq,
        dentry_id=_dentry_id(raw),
        inode_id=_inode_id(raw),
        effects=_effects(event),
        is_directory=_raw_says_directory(raw),
    )


def _evaluate_txn(
    info: TxnInfo,
    commits: Dict[str, int],
    barriers: Dict[str, List[int]],
    policy: RecoveryPolicy,
) -> Tuple[bool, Optional[str], Optional[int], List[str]]:
    commit_seq = commits.get(info.txn_id)
    journal_complete = commit_seq is not None and all(
        mutation.seq <= commit_seq for mutation in info.mutations
    )
    if policy.journal_commit_is_safe and journal_complete:
        return True, "journal-commit", commit_seq, []

    covered: Dict[str, int] = {}
    for parent in info.directories:
        latest_mutation = info.max_sequence_by_dir[parent]
        candidates = [
            barrier_seq
            for barrier_seq in barriers.get(parent, [])
            if barrier_seq >= latest_mutation
        ]
        if candidates:
            covered[parent] = min(candidates)

    missing = sorted(info.directories.difference(covered))
    if policy.all_parent_fsync_is_safe and info.directories and not missing:
        return True, "parent-fsync", max(covered.values()), []

    if not info.directories:
        missing = ["<unknown-parent>"]
    return False, None, None, missing


def _apply_mutation(
    state: NamespaceState,
    mutation: Mutation,
    reason: str,
    safe_seq: Optional[int],
    inodes: Optional[Dict[str, Dict[str, Any]]] = None,
) -> None:
    durable_seq = safe_seq if safe_seq is not None else mutation.seq
    for effect in mutation.effects:
        if effect.action == "remove":
            if effect.parent is None or effect.name is None:
                if effect.dentry_id is not None:
                    state.delete_dentry(effect.dentry_id)
                continue
            if mutation.kind == "unlink":
                state.unlink_key(effect.parent, effect.name, effect.dentry_id)
            else:
                state.remove_key(effect.parent, effect.name, effect.dentry_id)
            continue

        if not effect.parent or not effect.name or not effect.dentry_id:
            raise ValueError(
                "event %d produced an incomplete upsert effect" % mutation.seq
            )
        record = Record(
            dentry_id=effect.dentry_id,
            inode_id=effect.inode_id or mutation.inode_id,
            parent=effect.parent,
            name=effect.name,
            seq=mutation.seq,
            txn_id=mutation.txn_id,
            safe_reason=reason,
            safe_seq=durable_seq,
        )
        state.upsert(record)

    if mutation.kind == "rename" and _mutation_is_directory(mutation, inodes):
        remove_effect = next(
            (effect for effect in mutation.effects if effect.action == "remove"), None
        )
        upsert_effect = next(
            (effect for effect in mutation.effects if effect.action == "upsert"), None
        )
        if remove_effect is not None and upsert_effect is not None:
            old_path = _absolute_parent(remove_effect.parent, remove_effect.name)
            new_path = _absolute_parent(upsert_effect.parent, upsert_effect.name)
            state.rewrite_directory_prefix(old_path, new_path)


def _mutation_is_directory(
    mutation: Mutation, inodes: Optional[Dict[str, Dict[str, Any]]]
) -> bool:
    if mutation.is_directory:
        return True
    if not inodes:
        return False
    inode_id = mutation.inode_id
    if inode_id is None:
        upsert_effect = next(
            (effect for effect in mutation.effects if effect.action == "upsert"), None
        )
        inode_id = upsert_effect.inode_id if upsert_effect is not None else None
    metadata = inodes.get(inode_id) if inode_id is not None else None
    kind = str((metadata or {}).get("kind") or "").strip().lower()
    return kind in DIRECTORY_KIND_WORDS


def _resolve_path(
    record: Record,
    state: NamespaceState,
    inodes: Dict[str, Dict[str, Any]],
    memo: Dict[str, str],
    active: set,
) -> str:
    if record.dentry_id in memo:
        return memo[record.dentry_id]
    if record.dentry_id in active:
        return posixpath.normpath("/%s/%s" % (record.parent, record.name))

    active.add(record.dentry_id)
    parent = record.parent
    if parent in ROOT_PARENTS:
        path = posixpath.normpath("/" + record.name)
    elif parent.startswith("/"):
        path = posixpath.normpath(posixpath.join(parent, record.name))
    else:
        parent_dentry_id = state.directory_inodes.get(parent)
        parent_record = (
            state.records.get(parent_dentry_id)
            if parent_dentry_id is not None
            else None
        )
        parent_kind = inodes.get(parent, {}).get("kind") if inodes else None
        if (
            parent_record is not None
            and parent_record.dentry_id != record.dentry_id
            and parent_kind not in ("file", "symlink")
        ):
            parent_path = _resolve_path(parent_record, state, inodes, memo, active)
            path = posixpath.normpath(posixpath.join(parent_path, record.name))
        else:
            path = posixpath.normpath("/%s/%s" % (parent, record.name))

    active.remove(record.dentry_id)
    memo[record.dentry_id] = path
    return path


def _build_entries(
    state: NamespaceState, inodes: Dict[str, Dict[str, Any]]
) -> List[NamespaceEntry]:
    memo: Dict[str, str] = {}
    active: set = set()
    entries: List[NamespaceEntry] = []
    for record in state.records.values():
        path = _resolve_path(record, state, inodes, memo, active)
        entries.append(
            NamespaceEntry(
                dentry_id=record.dentry_id,
                inode_id=record.inode_id,
                parent_id=record.parent,
                name=record.name,
                path=path,
                seq=record.seq,
                txn_id=record.txn_id,
                safe_reason=record.safe_reason,
                safe_seq=record.safe_seq,
            )
        )
    entries.sort(key=lambda entry: (entry.path, entry.dentry_id))
    return entries


def _scan_observations(raw: Dict[str, Any]) -> List[Dict[str, Any]]:
    records = raw.get("entries") or raw.get("dentries") or raw.get("records") or []
    if isinstance(records, dict):
        records = list(records.values())
    observations: List[Dict[str, Any]] = []
    for item in records:
        if not isinstance(item, dict):
            continue
        parent, name = _endpoint(
            item,
            ("parent", "parent_id", "directory"),
            ("name", "dentry_name", "filename"),
            ("path",),
        )
        if not parent or not name:
            continue
        observations.append(
            {
                "dentry": _dentry_id(item),
                "inode": _inode_id(item),
                "parent": parent,
                "name": name,
                "source": "crash-scan",
            }
        )
    # A crash scan may also list the surviving inode table: an inode present
    # without any directory entry is the "orphan inode" symptom.  Emit
    # inode-only observations so the audit can reconcile them.
    inode_records = raw.get("inodes") or raw.get("inode_table") or raw.get("inode_list")
    if isinstance(inode_records, dict):
        inode_records = list(inode_records.values())
    if isinstance(inode_records, list):
        for item in inode_records:
            if isinstance(item, str):
                inode_id = item
            elif isinstance(item, dict):
                inode_id = _inode_id(item) or _text(item.get("id"))
            else:
                continue
            if not inode_id:
                continue
            observations.append(
                {
                    "dentry": _dentry_id(item) if isinstance(item, dict) else None,
                    "inode": inode_id,
                    "parent": None,
                    "name": None,
                    "source": "crash-scan-inode",
                }
            )
    return observations


def _crash_image_from_effects(
    effect_streams: Iterable[Tuple[int, List[Effect]]],
    barriers: Dict[str, List[int]],
) -> List[Dict[str, Any]]:
    images: Dict[str, Dict[str, Dict[str, Any]]] = {}
    for seq, effects in effect_streams:
        for effect in effects:
            if not effect.parent or not effect.name:
                continue
            barrier_seqs = barriers.get(effect.parent, [])
            last_barrier = max(barrier_seqs) if barrier_seqs else None
            if last_barrier is None or seq > last_barrier:
                continue

            directory_image = images.setdefault(effect.parent, {})
            if effect.action == "upsert":
                directory_image[effect.name] = {
                    "dentry": effect.dentry_id,
                    "inode": effect.inode_id,
                    "parent": effect.parent,
                    "name": effect.name,
                    "seq": seq,
                    "source": "fsync-image",
                }
            else:
                directory_image.pop(effect.name, None)

    observations: List[Dict[str, Any]] = []
    for parent in sorted(images):
        for name in sorted(images[parent]):
            observations.append(images[parent][name])
    return observations


def _build_crash_image(
    events: List[Event], barriers: Dict[str, List[int]]
) -> List[Dict[str, Any]]:
    observations: List[Dict[str, Any]] = []
    effect_streams: List[Tuple[int, List[Effect]]] = []

    for event in events:
        if event.kind == "scan":
            observations.extend(_scan_observations(event.raw))
            continue
        if event.kind not in MUTATION_KINDS:
            continue
        effect_streams.append((event.seq, _effects(event)))

    observations.extend(_crash_image_from_effects(effect_streams, barriers))
    return observations


def _resolve_duplicates(
    observed: List[Dict[str, Any]],
    entries: List[NamespaceEntry],
    mutations: List[Mutation],
    statuses: Dict[str, Tuple[bool, Optional[str], Optional[int], List[str]]],
) -> List[Dict[str, Any]]:
    groups: Dict[str, List[Dict[str, Any]]] = {}
    for observation in observed:
        dentry_id = observation.get("dentry")
        if dentry_id is not None:
            groups.setdefault(str(dentry_id), []).append(observation)

    entries_by_dentry = {entry.dentry_id: entry for entry in entries}
    resolutions: List[Dict[str, Any]] = []

    for dentry_id, observations in groups.items():
        locations = {
            (observation.get("parent"), observation.get("name"))
            for observation in observations
        }
        if len(locations) < 2:
            continue

        canonical = entries_by_dentry.get(dentry_id)
        rename_mutations = [
            mutation
            for mutation in mutations
            if mutation.kind == "rename" and mutation.dentry_id == dentry_id
        ]
        rename_status = statuses.get(rename_mutations[-1].txn_id) if rename_mutations else None

        if canonical is None:
            resolution = "unresolved-conflict"
            reason = "No safe replay binding corresponds to the duplicated dentry."
        elif canonical.safe_reason == "journal-commit":
            resolution = "committed-rename-replayed"
            reason = (
                "A durable journal commit makes the rename atomic; journal replay "
                "selects the new parent and removes the stale old-directory image."
            )
        elif rename_status is not None and not rename_status[0]:
            resolution = "partial-rename-rolled-back"
            reason = (
                "The rename is not durable as one atomic transaction. Recovery keeps "
                "the last safe old-parent binding and suppresses the partial new binding."
            )
        elif canonical.safe_reason == "parent-fsync":
            resolution = "durable-rename-reconciled"
            reason = (
                "Fsync barriers cover every affected parent; the ordered replay applies "
                "the move and collapses the stale directory image."
            )
        else:
            resolution = "canonical-binding-selected"
            reason = "The stable dentry id is reconciled to its single replayed binding."

        resolutions.append(
            {
                "dentry": dentry_id,
                "inode": canonical.inode_id if canonical is not None else observations[0].get("inode"),
                "resolution": resolution,
                "reason": reason,
                "observations": [
                    {
                        "dentry": observation.get("dentry"),
                        "inode": observation.get("inode"),
                        "parent": observation.get("parent"),
                        "name": observation.get("name"),
                        "source": observation.get("source"),
                        "seq": observation.get("seq"),
                    }
                    for observation in observations
                ],
                "canonical": canonical.to_dict() if canonical is not None else None,
            }
        )

    return resolutions


def _safe_unlinked_inodes(
    mutations: List[Mutation],
    statuses: Dict[str, Tuple[bool, Optional[str], Optional[int], List[str]]],
) -> Set[str]:
    """Inode ids whose removal was a committed (safe) unlink transaction."""
    removed: Set[str] = set()
    for mutation in mutations:
        if mutation.kind != "unlink":
            continue
        if not statuses.get(mutation.txn_id, (False,))[0]:
            continue
        if mutation.inode_id:
            removed.add(mutation.inode_id)
        for effect in mutation.effects:
            if effect.inode_id:
                removed.add(effect.inode_id)
    return removed


def build_invariant_audit(
    entries: List[NamespaceEntry],
    paths: Dict[str, Optional[str]],
    observed: List[Dict[str, Any]],
    duplicate_resolutions: List[Dict[str, Any]],
    prepared: PreparedLog,
    mutations: List[Mutation],
    statuses: Dict[str, Tuple[bool, Optional[str], Optional[int], List[str]]],
) -> Tuple[Dict[str, Any], List[Dict[str, Any]]]:
    """Compute the post-recovery alias/orphan invariants.

    ``alias_count`` counts bindings that violate the unique namespace (one
    stable dentry at one path, one path owned by one dentry).  The replay
    state machine constructs a single binding per dentry, so this is zero by
    construction; the check is still reported so acceptance harnesses can
    assert it from the result.

    ``orphan_inode_count`` counts inodes that the log/scan says are live but
    have no recovered directory entry, excluding inodes removed by a committed
    unlink.  The task acceptance requires this to be zero after recovery.
    """
    dentry_paths: Dict[str, Set[str]] = {}
    path_dentries: Dict[str, Set[str]] = {}
    recovered_inodes: Set[str] = set()
    for entry in entries:
        dentry_paths.setdefault(entry.dentry_id, set()).add(entry.path)
        path_dentries.setdefault(entry.path, set()).add(entry.dentry_id)
        if entry.inode_id:
            recovered_inodes.add(entry.inode_id)

    alias_groups: List[Dict[str, Any]] = []
    for dentry_id, path_set in sorted(dentry_paths.items()):
        if len(path_set) > 1:
            alias_groups.append(
                {"kind": "dentry-multi-path", "dentry": dentry_id, "paths": sorted(path_set)}
            )
    for path, dentry_set in sorted(path_dentries.items()):
        if len(dentry_set) > 1:
            alias_groups.append(
                {"kind": "path-multi-dentry", "path": path, "dentries": sorted(dentry_set)}
            )

    registered_inodes = set(prepared.inodes.keys())
    bound_inodes: Set[str] = set()
    for mutation in mutations:
        if mutation.inode_id:
            bound_inodes.add(mutation.inode_id)
        for effect in mutation.effects:
            if effect.inode_id:
                bound_inodes.add(effect.inode_id)
    intentionally_removed = _safe_unlinked_inodes(mutations, statuses)
    expected_live = (registered_inodes | bound_inodes) - intentionally_removed
    orphan_inodes = sorted(inode_id for inode_id in expected_live if inode_id not in recovered_inodes)

    # Crash-image evidence for the classic "inode survives but dentry lost"
    # symptom: inode-only scan records (or inode ids seen without any
    # location observation) are reconciled against the recovered namespace.
    located_inodes = {
        observation.get("inode")
        for observation in observed
        if observation.get("inode") and observation.get("parent") and observation.get("name")
    }
    scan_inode_only = [
        observation for observation in observed
        if observation.get("source") == "crash-scan-inode" and observation.get("inode")
    ]
    crash_orphan_inodes = sorted(
        {
            observation["inode"]
            for observation in scan_inode_only
            if observation["inode"] not in located_inodes
        }
    )

    inode_canonical_paths: Dict[str, List[str]] = {}
    for entry in entries:
        if entry.inode_id:
            inode_canonical_paths.setdefault(entry.inode_id, []).append(entry.path)

    reconciliations: List[Dict[str, Any]] = []
    for inode_id in crash_orphan_inodes:
        canonical_paths = sorted(inode_canonical_paths.get(inode_id, []))
        if canonical_paths:
            reasons = sorted(
                {
                    entry.safe_reason
                    for entry in entries
                    if entry.inode_id == inode_id
                }
            )
            resolution = "reconnected-by-recovery"
            detail = "replayed safe binding restores the directory entry"
        elif inode_id in intentionally_removed:
            canonical_paths = []
            resolution = "committed-unlink"
            detail = "a committed unlink transaction removed the dentry"
            reasons = ["journal-commit"]
        else:
            canonical_paths = []
            resolution = "unresolved-orphan"
            detail = "no safe replay binding or committed removal explains the inode"
            reasons = []
        reconciliations.append(
            {
                "inode": inode_id,
                "resolution": resolution,
                "reason": detail,
                "canonical_paths": canonical_paths,
                "safe_reasons": reasons,
            }
        )

    report = {
        "alias_count": len(alias_groups),
        "alias_groups": alias_groups,
        "orphan_inode_count": len(orphan_inodes),
        "orphan_inodes": orphan_inodes,
        "crash_alias_groups_resolved": len(duplicate_resolutions),
        "crash_orphan_inode_count": len(crash_orphan_inodes),
        "crash_orphan_inodes": crash_orphan_inodes,
        "orphan_reconciliations": reconciliations,
        "hard_link_inode_count": len(
            [paths for paths in inode_canonical_paths.values() if len(paths) > 1]
        ),
        "dentry_count": len(entries),
        "registered_inode_count": len(registered_inodes),
        "reachable_inode_count": len(recovered_inodes),
        "namespace_path_count": len(paths),
    }
    return report, reconciliations


class NamespaceReplayer:
    """Stateful event collector; call :meth:`recover` to obtain a crash result."""
    """Stateful event collector; call :meth:`recover` to obtain a crash result."""

    def __init__(self, policy: Optional[RecoveryPolicy] = None) -> None:
        self.policy = policy or RecoveryPolicy()
        self._events: List[Event] = []
        self._seen_event_ids: set = set()

    def apply_event(self, event: Dict[str, Any]) -> bool:
        if not isinstance(event, dict):
            raise TypeError("each event must be a dict")

        event_id = _text(event.get("event_id") or event.get("id"))
        if event_id is not None:
            if event_id in self._seen_event_ids:
                return False
            self._seen_event_ids.add(event_id)

        kind = normalize_event_kind(event.get("type") or event.get("event"))
        if kind is None:
            raise ValueError("unknown event type: %r" % (event.get("type") or event.get("event"),))

        if kind == "journal":
            action = _text(event.get("action"))
            if action is not None and action.lower() in {"commit", "committed"}:
                kind = "commit"

        seq = len(self._events)
        self._events.append(Event(seq, event, kind, event_id, _txn_id(event)))
        return True

    def apply_events(self, events: Iterable[Dict[str, Any]]) -> int:
        if isinstance(events, (str, bytes)) or not isinstance(events, IterableABC):
            raise TypeError("events must be an iterable of event dicts")
        applied = 0
        for event in events:
            if self.apply_event(event):
                applied += 1
        return applied

    def recover(self, policy: Optional[RecoveryPolicy] = None) -> RecoveryResult:
        return _recover(self._events, policy or self.policy)


def replay_events(
    events: Iterable[Dict[str, Any]], policy: Optional[RecoveryPolicy] = None
) -> RecoveryResult:
    replayer = NamespaceReplayer(policy)
    replayer.apply_events(events)
    return replayer.recover()


def _recover(events: List[Event], policy: RecoveryPolicy) -> RecoveryResult:
    prepared = _prepare(events)
    observed = _build_crash_image(events, prepared.barriers)
    return _recover_prepared(prepared, len(events) - 1, policy, observed)


def _recover_prepared(
    prepared: PreparedLog,
    last_event_sequence: int,
    policy: RecoveryPolicy,
    observed: List[Dict[str, Any]],
) -> RecoveryResult:

    transactions: Dict[str, TxnInfo] = {}
    for mutation in prepared.mutations:
        info = transactions.setdefault(mutation.txn_id, TxnInfo(mutation.txn_id))
        info.mutations.append(mutation)
        for effect in mutation.effects:
            if effect.parent is None:
                continue
            info.directories.add(effect.parent)
            info.max_sequence_by_dir[effect.parent] = max(
                info.max_sequence_by_dir.get(effect.parent, mutation.seq),
                mutation.seq,
            )

    statuses: Dict[str, Tuple[bool, Optional[str], Optional[int], List[str]]] = {}
    for txn_id, info in transactions.items():
        statuses[txn_id] = _evaluate_txn(
            info, prepared.commits, prepared.barriers, policy
        )

    state = NamespaceState()
    for mutation in sorted(prepared.mutations, key=lambda item: item.seq):
        safe, reason, safe_seq, _missing = statuses[mutation.txn_id]
        if safe:
            _apply_mutation(
                state, mutation, reason or "durable", safe_seq, prepared.inodes
            )

    entries = _build_entries(state, prepared.inodes)

    namespace: Dict[str, Dict[str, str]] = {}
    paths: Dict[str, Optional[str]] = {}
    warnings = list(prepared.warnings)
    seen_paths = set()
    for entry in entries:
        namespace.setdefault(entry.parent_id, {})[entry.name] = entry.dentry_id
        if entry.path in seen_paths:
            warnings.append("duplicate resolved path after path normalization: %s" % entry.path)
        seen_paths.add(entry.path)
        paths[entry.path] = entry.inode_id

    inode_paths: Dict[Optional[str], List[str]] = {}
    for entry in entries:
        inode_paths.setdefault(entry.inode_id, []).append(entry.path)
    hard_links = {
        inode_id: sorted(path_list)
        for inode_id, path_list in inode_paths.items()
        if inode_id is not None and len(path_list) > 1
    }

    suppressed: List[Dict[str, Any]] = []
    safe_transactions: List[str] = []
    unsafe_transactions: List[str] = []
    for txn_id in transactions:
        safe, _reason, _point, _missing = statuses[txn_id]
        if safe:
            safe_transactions.append(txn_id)
        else:
            unsafe_transactions.append(txn_id)

    for mutation in prepared.mutations:
        safe, _reason, _point, missing = statuses[mutation.txn_id]
        if safe:
            continue
        if missing:
            detail = "missing fsync barrier for parent(s): " + ", ".join(missing)
        else:
            detail = "no durable commit or complete fsync barrier"
        suppressed.append(
            {
                "seq": mutation.seq,
                "type": mutation.kind,
                "txn": mutation.txn_id,
                "dentry": mutation.dentry_id,
                "inode": mutation.inode_id,
                "reason": "transaction is not at a safe recovery point; " + detail,
                "missing_parent_fsync": missing,
            }
        )

    duplicate_resolutions = _resolve_duplicates(
        observed, entries, prepared.mutations, statuses
    )

    safe_points = [
        status[2] for status in statuses.values() if status[0] and status[2] is not None
    ]
    safe_sequence = max(safe_points) if safe_points else 0
    invariant_report, orphan_reconciliations = build_invariant_audit(
        entries,
        paths,
        observed,
        duplicate_resolutions,
        prepared,
        prepared.mutations,
        statuses,
    )

    return RecoveryResult(
        entries=entries,
        namespace=namespace,
        paths=paths,
        inodes=prepared.inodes,
        hard_links=hard_links,
        safe_sequence=safe_sequence,
        last_event_sequence=last_event_sequence,
        safe_transactions=safe_transactions,
        unsafe_transactions=unsafe_transactions,
        suppressed_events=suppressed,
        duplicate_resolutions=duplicate_resolutions,
        crash_image=observed,
        warnings=warnings,
        invariant_report=invariant_report,
        orphan_reconciliations=orphan_reconciliations,
    )


def load_events_from_text(text: str) -> List[Dict[str, Any]]:
    stripped = text.strip()
    if not stripped:
        return []

    try:
        data = json.loads(stripped)
    except json.JSONDecodeError:
        events: List[Dict[str, Any]] = []
        for line_number, line in enumerate(stripped.splitlines(), start=1):
            line = line.strip()
            if not line:
                continue
            try:
                event = json.loads(line)
            except json.JSONDecodeError as exc:
                raise ValueError("invalid JSONL on line %d: %s" % (line_number, exc))
            if not isinstance(event, dict):
                raise ValueError("JSONL line %d must contain an event object" % line_number)
            events.append(event)
        return events

    if isinstance(data, list):
        if not all(isinstance(item, dict) for item in data):
            raise ValueError("event array must contain only event objects")
        return data
    if isinstance(data, dict):
        if isinstance(data.get("events"), list):
            return data["events"]
        if isinstance(data.get("trace"), list):
            return data["trace"]
        return [data]
    raise ValueError("unsupported event input: expected JSON object, array, or JSONL")


def replay_text(text: str, policy: Optional[RecoveryPolicy] = None) -> RecoveryResult:
    return replay_events(load_events_from_text(text), policy)
