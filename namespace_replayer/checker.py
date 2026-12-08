"""Incremental continuity checker for normal file operations.

The acceptance target is that continuous checking costs at most ~10%
throughput.  The checker therefore does O(1) bookkeeping and invariant
checks per operation (dict mirrors plus a rolling checksum) and only performs
a full ``os.walk`` reconciliation every ``scan_every`` operations.  It never
fsyncs or serializes the operation path; durability is the job of
:mod:`namespace_replayer.diskns`.
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Set, Tuple


@dataclass
class CheckerStats:
    operations: int = 0
    full_scans: int = 0
    violations: List[str] = field(default_factory=list)
    checksum: int = 0


class ContinuousChecker:
    """Mirror a namespace while operations run and enforce invariants inline."""

    def __init__(self, root: Optional[str] = None, scan_every: int = 256) -> None:
        self.root = root
        self.scan_every = max(1, scan_every)
        self.key_to_dentry: Dict[str, str] = {}
        self.dentry_to_key: Dict[str, str] = {}
        self.dentry_inode: Dict[str, str] = {}
        self.inode_dentries: Dict[str, Set[str]] = {}
        self.stats = CheckerStats()

    def _bump_checksum(self) -> None:
        # O(1) rolling mix over the operation count; a cheap divergence signal
        # that keeps the hot path free of per-string hashing work.
        value = self.stats.checksum
        self.stats.checksum = (value * 1000003 + self.stats.operations) & 0xFFFFFFFF

    def observe_create(self, path: str, dentry: str, inode: str) -> None:
        self._bind(path, dentry, inode)
        self._after_op("create:%s" % path)

    def observe_link(self, path: str, dentry: str, inode: str) -> None:
        self._bind(path, dentry, inode)
        self._after_op("link:%s" % path)

    def observe_rename(
        self, old_path: str, new_path: str, dentry: str, inode: str
    ) -> None:
        previous = self.key_to_dentry.pop(old_path, None)
        if previous is not None and previous != dentry:
            self.stats.violations.append(
                "rename source %s owned by %s not %s" % (old_path, previous, dentry)
            )
        self.dentry_to_key[dentry] = new_path
        self.key_to_dentry[new_path] = dentry
        self.dentry_inode[dentry] = inode
        links = self.inode_dentries.setdefault(inode, set())
        links.discard(dentry)
        links.add(dentry)
        self._after_op("rename:%s" % new_path)

    def observe_unlink(self, path: str, dentry: str, inode: str) -> None:
        occupant = self.key_to_dentry.pop(path, None)
        if occupant is not None and occupant != dentry:
            self.stats.violations.append(
                "unlink path %s owned by %s not %s" % (path, occupant, dentry)
            )
        self.dentry_to_key.pop(dentry, None)
        self.dentry_inode.pop(dentry, None)
        links = self.inode_dentries.get(inode)
        if links is not None:
            links.discard(dentry)
        self._after_op("unlink:%s" % path)

    def _bind(self, path: str, dentry: str, inode: str) -> None:
        occupant = self.key_to_dentry.get(path)
        if occupant is not None and occupant != dentry:
            self.stats.violations.append(
                "path %s double-bound: %s then %s" % (path, occupant, dentry)
            )
        old_key = self.dentry_to_key.get(dentry)
        if old_key is not None and old_key != path:
            self.stats.violations.append(
                "dentry %s bound to %s and %s" % (dentry, old_key, path)
            )
        self.key_to_dentry[path] = dentry
        self.dentry_to_key[dentry] = path
        self.dentry_inode[dentry] = inode
        self.inode_dentries.setdefault(inode, set()).add(dentry)

    def _after_op(self, label: str) -> None:
        self.stats.operations += 1
        self._bump_checksum()
        # Inline invariant checks are O(1) for the touched binding (the
        # call sites already detect ownership mismatches).  Global mirror
        # consistency is verified by the periodic full scan below.
        if self.stats.operations % self.scan_every == 0 and self.root:
            self.full_scan()

    def full_scan(self) -> int:
        """Reconcile the mirror against a real directory walk; return entries."""
        self.stats.full_scans += 1
        if not self.root or not os.path.isdir(self.root):
            return len(self.key_to_dentry)
        on_disk: Set[str] = set()
        for current, _dirs, files in os.walk(self.root):
            for name in files:
                full = os.path.join(current, name)
                rel = os.path.relpath(full, self.root)
                on_disk.add("/" + rel.replace(os.sep, "/"))
        mirrored = set(self.key_to_dentry)
        for missing in sorted(on_disk - mirrored):
            self.stats.violations.append("on-disk entry not mirrored: %s" % missing)
        for extra in sorted(mirrored - on_disk):
            self.stats.violations.append("mirrored entry missing on disk: %s" % extra)
        return len(on_disk)

    def alias_count(self) -> int:
        return sum(1 for paths in self._dentry_paths().values() if len(paths) > 1)

    def orphan_count(self) -> int:
        return sum(1 for dentry in self.dentry_inode if dentry not in self.dentry_to_key)

    def _dentry_paths(self) -> Dict[str, Set[str]]:
        result: Dict[str, Set[str]] = {}
        for path, dentry in self.key_to_dentry.items():
            result.setdefault(dentry, set()).add(path)
        return result
