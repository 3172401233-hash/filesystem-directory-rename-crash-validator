"""Real on-disk journaled directory namespace with crash injection.

Unlike the event-trace replayer in :mod:`namespace_replayer.replayer`, this
module operates on a real directory tree::

    <root>/
      tree/            the visible namespace (real directories + hard links)
      inodes/<ino>.data   real inode backing files (survive lost dentries)
      wal.log          append-only JSONL write-ahead log (fsynced records)
      checkpoint.json  latest recovery snapshot (bounds recovery memory)
      meta.json        format marker

A cross-directory rename is executed as the explicit dentry protocol that
the bug report describes: create the new dentry (hard link), fsync the new
parent, remove the old dentry, fsync the old parent, then append the commit
record.  Every protocol position is an injectable crash point.  Recovery
streams the WAL (bounded memory), reconstructs the committed canonical
namespace, scans the real tree as the crash image, and reconciles the tree to
the canonical state -- removing aliases and relinking orphaned inodes.

Only the Python standard library is used.
"""

from __future__ import annotations

import json
import os
import posixpath
import signal
import tempfile
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, List, Optional, Set, Tuple


FORMAT_NAME = "namespace-diskns"
FORMAT_VERSION = 2


class CrashPoint:
    """Protocol positions at which an interruption can be injected."""

    AFTER_INTENT = "after-intent"
    AFTER_NEW_LINK = "after-new-link"
    AFTER_NEW_FSYNC = "after-new-fsync"
    AFTER_OLD_UNLINK = "after-old-unlink"
    AFTER_OLD_FSYNC = "after-old-fsync"
    AFTER_COMMIT = "after-commit"
    AFTER_DIR_MOVED = "after-dir-moved"
    AFTER_DIR_FSYNC = "after-dir-fsync"

    FILE_RENAME_POINTS: Tuple[str, ...] = (
        AFTER_INTENT,
        AFTER_NEW_LINK,
        AFTER_NEW_FSYNC,
        AFTER_OLD_UNLINK,
        AFTER_OLD_FSYNC,
        AFTER_COMMIT,
    )
    DIR_RENAME_POINTS: Tuple[str, ...] = (
        AFTER_INTENT,
        AFTER_DIR_MOVED,
        AFTER_DIR_FSYNC,
        AFTER_COMMIT,
    )


class CrashInjected(RuntimeError):
    """Raised in-process when a fault injector reaches a crash point."""

    def __init__(self, point: str, txn: str) -> None:
        super().__init__("injected crash at %s (txn=%s)" % (point, txn))
        self.point = point
        self.txn = txn


@dataclass(frozen=True)
class Binding:
    dentry: str
    inode: str
    parent: str
    name: str

    @property
    def path(self) -> str:
        return canonical_path(self.parent, self.name)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "dentry": self.dentry,
            "inode": self.inode,
            "parent": self.parent,
            "name": self.name,
            "path": self.path,
        }


def canonical_path(parent: Optional[str], name: str) -> str:
    parent = parent or "/"
    if parent in ("", "/", ".", "root"):
        return "/" + name
    if parent.startswith("/"):
        return posixpath.normpath(posixpath.join(parent, name))
    return posixpath.normpath("/" + parent + "/" + name)


def split_path(path: str) -> Tuple[str, str]:
    normalized = posixpath.normpath(path)
    if normalized == "/":
        return "/", ""
    parent = posixpath.dirname(normalized) or "/"
    name = posixpath.basename(normalized)
    return parent, name


class DiskNamespace:
    """Journaled namespace backed by a real directory tree."""

    def __init__(
        self,
        root: os.PathLike | str,
        crash_at: Optional[str] = None,
        kill_on_crash: bool = False,
    ) -> None:
        self.root = Path(root)
        self.tree = self.root / "tree"
        self.inodes_dir = self.root / "inodes"
        self.wal_path = self.root / "wal.log"
        self.checkpoint_path = self.root / "checkpoint.json"
        self.meta_path = self.root / "meta.json"
        self.crash_at = crash_at
        self.kill_on_crash = kill_on_crash
        self.bindings: Dict[str, Binding] = {}
        self.dirs: Set[str] = {"/"}
        self.inodes: Dict[str, Dict[str, Any]] = {}
        self._lsn = 0
        self._counter = 0

    # ------------------------------------------------------------------ setup

    def initialize(self) -> "DiskNamespace":
        self.root.mkdir(parents=True, exist_ok=True)
        self.tree.mkdir(parents=True, exist_ok=True)
        self.inodes_dir.mkdir(parents=True, exist_ok=True)
        if not self.meta_path.exists():
            self.meta_path.write_text(
                json.dumps(
                    {"format": FORMAT_NAME, "version": FORMAT_VERSION},
                    sort_keys=True,
                )
                + "\n",
                encoding="utf-8",
            )
        if not self.wal_path.exists():
            self.wal_path.touch()
        return self

    def next_id(self, prefix: str) -> str:
        self._counter += 1
        return "%s-%d" % (prefix, self._counter)

    # ------------------------------------------------------------- WAL / fsync

    def _append_wal(self, record: Dict[str, Any]) -> int:
        self._lsn += 1
        record = dict(record)
        record["lsn"] = self._lsn
        with self.wal_path.open("a", encoding="utf-8") as handle:
            handle.write(json.dumps(record, sort_keys=True) + "\n")
            handle.flush()
            os.fsync(handle.fileno())
        return self._lsn

    @staticmethod
    def fsync_directory(path: Path) -> None:
        flags = os.O_RDONLY
        if hasattr(os, "O_DIRECTORY"):
            flags |= os.O_DIRECTORY
        descriptor = os.open(str(path), flags)
        try:
            os.fsync(descriptor)
        finally:
            os.close(descriptor)

    def _fsync_parent(self, parent: str) -> None:
        self.fsync_directory(self._dir_fs_path(parent))

    def _wal_barrier(self, txn: str, parent: str) -> None:
        self._append_wal({"op": "barrier", "txn": txn, "dir": parent})
        self._fsync_parent(parent)

    def _crash(self, point: str, txn: str) -> None:
        if self.crash_at != point:
            return
        if self.kill_on_crash:
            # Real interruption: terminate the worker immediately.  All
            # preceding syscalls and fsynced WAL records stay on disk.
            os.kill(os.getpid(), signal.SIGKILL)
        raise CrashInjected(point, txn)

    # ------------------------------------------------------------ path mapping

    def _dir_fs_path(self, parent: str) -> Path:
        if parent in ("", "/", "."):
            return self.tree
        return self.tree / parent.strip("/")

    def _fs_path(self, path: str) -> Path:
        parent, name = split_path(path)
        return self._dir_fs_path(parent) / name

    def _inode_file(self, inode_id: str) -> Path:
        return self.inodes_dir / ("%s.data" % inode_id)

    # ------------------------------------------------------------- operations

    def mkdir(self, path: str, dentry: Optional[str] = None, txn: Optional[str] = None) -> str:
        parent, name = split_path(path)
        txn = txn or self.next_id("t")
        dentry = dentry or self.next_id("d")
        target = self._fs_path(path)
        target.mkdir(parents=True, exist_ok=True)
        self._append_wal(
            {
                "op": "intent",
                "txn": txn,
                "action": "mkdir",
                "dentry": dentry,
                "new_parent": parent,
                "new_name": name,
            }
        )
        self._append_wal({"op": "commit", "txn": txn})
        self.dirs.add(canonical_path(parent, name))
        return txn

    def create_file(
        self,
        path: str,
        payload: bytes = b"",
        inode_id: Optional[str] = None,
        dentry: Optional[str] = None,
        txn: Optional[str] = None,
    ) -> Tuple[str, str, str]:
        parent, name = split_path(path)
        txn = txn or self.next_id("t")
        inode_id = inode_id or self.next_id("i")
        dentry = dentry or self.next_id("d")
        inode_file = self._inode_file(inode_id)
        if not inode_file.exists():
            inode_file.write_bytes(payload)
            self.fsync_directory(self.inodes_dir)
        self._dir_fs_path(parent).mkdir(parents=True, exist_ok=True)
        target = self._fs_path(path)
        if not target.exists():
            os.link(str(inode_file), str(target))
        self._append_wal(
            {
                "op": "intent",
                "txn": txn,
                "action": "create",
                "dentry": dentry,
                "inode": inode_id,
                "new_parent": parent,
                "new_name": name,
                "size": len(payload),
            }
        )
        self._append_wal({"op": "commit", "txn": txn})
        binding = Binding(dentry, inode_id, parent, name)
        self.bindings[binding.path] = binding
        self.inodes[inode_id] = {"inode": inode_id, "kind": "file", "size": len(payload)}
        self.dirs.add(parent)
        return txn, dentry, inode_id

    def link(
        self,
        source_path: str,
        new_path: str,
        dentry: Optional[str] = None,
        txn: Optional[str] = None,
    ) -> str:
        source = self.bindings.get(posixpath.normpath(source_path))
        if source is None:
            raise KeyError("no committed dentry at %s" % source_path)
        parent, name = split_path(new_path)
        txn = txn or self.next_id("t")
        dentry = dentry or self.next_id("d")
        self._dir_fs_path(parent).mkdir(parents=True, exist_ok=True)
        target = self._fs_path(new_path)
        os.link(str(self._inode_file(source.inode)), str(target))
        self._append_wal(
            {
                "op": "intent",
                "txn": txn,
                "action": "link",
                "dentry": dentry,
                "inode": source.inode,
                "new_parent": parent,
                "new_name": name,
            }
        )
        self._wal_barrier(txn, parent)
        self._append_wal({"op": "commit", "txn": txn})
        binding = Binding(dentry, source.inode, parent, name)
        self.bindings[binding.path] = binding
        return txn

    def unlink(self, path: str, txn: Optional[str] = None) -> str:
        key = posixpath.normpath(path)
        source = self.bindings.get(key)
        if source is None:
            raise KeyError("no committed dentry at %s" % path)
        txn = txn or self.next_id("t")
        target = self._fs_path(key)
        if target.exists() or target.is_symlink():
            os.unlink(str(target))
        self._append_wal(
            {
                "op": "intent",
                "txn": txn,
                "action": "unlink",
                "dentry": source.dentry,
                "inode": source.inode,
                "old_parent": source.parent,
                "old_name": source.name,
            }
        )
        self._wal_barrier(txn, source.parent)
        self._append_wal({"op": "commit", "txn": txn})
        self.bindings.pop(source.path, None)
        return txn

    def rename(
        self,
        old_path: str,
        new_path: str,
        dentry: Optional[str] = None,
        txn: Optional[str] = None,
        is_directory: Optional[bool] = None,
        crash_at: Optional[str] = None,
    ) -> str:
        if crash_at is not None:
            self.crash_at = crash_at
        old_key = posixpath.normpath(old_path)
        old_binding = self.bindings.get(old_key)
        if old_binding is None:
            raise KeyError("no committed dentry at %s" % old_path)
        new_parent, new_name = split_path(new_path)
        txn = txn or self.next_id("t")
        dentry = dentry or old_binding.dentry
        inode_id = old_binding.inode
        if is_directory is None:
            is_directory = self.inodes.get(inode_id, {}).get("kind") == "directory" or (
                self._dir_fs_path(old_binding.parent) / old_binding.name
            ).is_dir()

        self._append_wal(
            {
                "op": "intent",
                "txn": txn,
                "action": "rename",
                "dentry": dentry,
                "inode": inode_id,
                "old_parent": old_binding.parent,
                "old_name": old_binding.name,
                "new_parent": new_parent,
                "new_name": new_name,
                "is_directory": bool(is_directory),
            }
        )
        self._crash(CrashPoint.AFTER_INTENT, txn)

        old_fs = self._fs_path(old_binding.path)
        new_dir_fs = self._dir_fs_path(new_parent)
        new_dir_fs.mkdir(parents=True, exist_ok=True)
        new_fs = new_dir_fs / new_name

        if is_directory:
            # A real directory move is one atomic rename(2); the crash window
            # is around the parent-directory persistence and the commit.
            os.rename(str(old_fs), str(new_fs))
            self._crash(CrashPoint.AFTER_DIR_MOVED, txn)
            self._fsync_parent(old_binding.parent)
            self._append_wal({"op": "barrier", "txn": txn, "dir": old_binding.parent})
            self._fsync_parent(new_parent)
            self._append_wal({"op": "barrier", "txn": txn, "dir": new_parent})
            self._crash(CrashPoint.AFTER_DIR_FSYNC, txn)
        else:
            inode_file = self._inode_file(inode_id)
            if not inode_file.exists():
                raise FileNotFoundError("backing inode missing: %s" % inode_id)
            if new_fs.exists() or new_fs.is_symlink():
                os.unlink(str(new_fs))
            # Step 1: publish the new dentry as a hard link to the inode.
            os.link(str(inode_file), str(new_fs))
            self._crash(CrashPoint.AFTER_NEW_LINK, txn)
            # Step 2: persist the new parent directory and record the barrier.
            self._fsync_parent(new_parent)
            self._append_wal({"op": "barrier", "txn": txn, "dir": new_parent})
            self._crash(CrashPoint.AFTER_NEW_FSYNC, txn)
            # Step 3: remove the old dentry.  A crash before the old parent
            # fsync leaves the classic duplicated image.
            if old_fs.exists() or old_fs.is_symlink():
                os.unlink(str(old_fs))
            self._crash(CrashPoint.AFTER_OLD_UNLINK, txn)
            # Step 4: persist the old parent directory and record the barrier.
            self._fsync_parent(old_binding.parent)
            self._append_wal({"op": "barrier", "txn": txn, "dir": old_binding.parent})
            self._crash(CrashPoint.AFTER_OLD_FSYNC, txn)

        self._append_wal({"op": "commit", "txn": txn})
        self._apply_intent_to_memory(
            {
                "action": "rename",
                "dentry": dentry,
                "inode": inode_id,
                "old_parent": old_binding.parent,
                "old_name": old_binding.name,
                "new_parent": new_parent,
                "new_name": new_name,
                "is_directory": bool(is_directory),
            }
        )
        self._crash(CrashPoint.AFTER_COMMIT, txn)
        return txn

    def close(self) -> None:
        write_checkpoint(self.root, self.bindings, self.dirs, self.inodes, self._lsn)

    def _apply_intent_to_memory(self, record: Dict[str, Any]) -> None:
        apply_intent_record(self.bindings, self.dirs, self.inodes, record)

    def rename_directory(
        self,
        old_path: str,
        new_path: str,
        dentry: Optional[str] = None,
        txn: Optional[str] = None,
        crash_at: Optional[str] = None,
    ) -> str:
        """Rename a real directory subtree with the same WAL crash protocol."""
        if crash_at is not None:
            self.crash_at = crash_at
        old_parent, old_name = split_path(old_path)
        new_parent, new_name = split_path(new_path)
        old_fs = self._dir_fs_path(old_parent) / old_name
        if not old_fs.is_dir():
            raise NotADirectoryError(str(old_fs))
        txn = txn or self.next_id("t")
        dentry = dentry or self.next_id("d")
        self._append_wal(
            {
                "op": "intent",
                "txn": txn,
                "action": "rename",
                "dentry": dentry,
                "inode": "dir:" + dentry,
                "old_parent": old_parent,
                "old_name": old_name,
                "new_parent": new_parent,
                "new_name": new_name,
                "is_directory": True,
            }
        )
        self._crash(CrashPoint.AFTER_INTENT, txn)

        new_dir_fs = self._dir_fs_path(new_parent)
        new_dir_fs.mkdir(parents=True, exist_ok=True)
        new_fs = new_dir_fs / new_name
        os.rename(str(old_fs), str(new_fs))
        self._crash(CrashPoint.AFTER_DIR_MOVED, txn)

        self._fsync_parent(old_parent)
        self._append_wal({"op": "barrier", "txn": txn, "dir": old_parent})
        self._fsync_parent(new_parent)
        self._append_wal({"op": "barrier", "txn": txn, "dir": new_parent})
        self._crash(CrashPoint.AFTER_DIR_FSYNC, txn)

        self._append_wal({"op": "commit", "txn": txn})
        old_label = canonical_path(old_parent, old_name)
        new_label = canonical_path(new_parent, new_name)
        self.dirs.discard(old_label)
        self.dirs.add(new_label)
        for directory in list(self.dirs):
            if directory == old_label or directory.startswith(old_label + "/"):
                self.dirs.discard(directory)
                self.dirs.add(new_label + directory[len(old_label):])
        self._crash(CrashPoint.AFTER_COMMIT, txn)
        return txn


# --------------------------------------------------------------------- recovery


def _iter_wal_records(wal_path: Path):
    if not wal_path.exists():
        return
    with wal_path.open("r", encoding="utf-8") as handle:
        for line in handle:
            line = line.strip()
            if not line:
                continue
            try:
                yield json.loads(line)
            except json.JSONDecodeError:
                # A torn trailing record (e.g. crash mid-append) is ignored;
                # the preceding fsynced records are complete.
                continue


def write_checkpoint(
    root: Path,
    bindings: Dict[str, Binding],
    dirs: Set[str],
    inodes: Dict[str, Dict[str, Any]],
    lsn: int,
) -> None:
    payload = {
        "format": FORMAT_NAME,
        "version": FORMAT_VERSION,
        "lsn": lsn,
        "bindings": {path: binding.to_dict() for path, binding in sorted(bindings.items())},
        "dirs": sorted(dirs),
        "inodes": dict(sorted(inodes.items())),
    }
    tmp = root / "checkpoint.json.tmp"
    tmp.write_text(json.dumps(payload, sort_keys=True, indent=1) + "\n", encoding="utf-8")
    os.replace(str(tmp), str(root / "checkpoint.json"))


def load_checkpoint(root: Path) -> Optional[Dict[str, Any]]:
    path = root / "checkpoint.json"
    if not path.exists():
        return None
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (json.JSONDecodeError, OSError):
        return None


def apply_intent_record(
    bindings: Dict[str, Binding],
    dirs: Set[str],
    inodes: Dict[str, Dict[str, Any]],
    record: Dict[str, Any],
) -> None:
    action = record.get("action")
    if action in ("create", "link"):
        parent = record.get("new_parent") or "/"
        name = record.get("new_name") or ""
        path = canonical_path(parent, name)
        bindings[path] = Binding(
            dentry=str(record.get("dentry") or path),
            inode=str(record.get("inode") or ""),
            parent=parent,
            name=name,
        )
        dirs.add(parent)
        inodes.setdefault(
            str(record.get("inode") or ""),
            {"inode": str(record.get("inode") or ""), "kind": "file"},
        )
    elif action == "mkdir":
        dirs.add(canonical_path(record.get("new_parent") or "/", record.get("new_name") or ""))
    elif action == "unlink":
        old_path = canonical_path(record.get("old_parent") or "/", record.get("old_name") or "")
        bindings.pop(old_path, None)
    elif action == "rename":
        old_path = canonical_path(record.get("old_parent") or "/", record.get("old_name") or "")
        new_parent = record.get("new_parent") or "/"
        new_name = record.get("new_name") or ""
        new_path = canonical_path(new_parent, new_name)
        if record.get("is_directory"):
            # A directory rename moves the subtree but the directory itself is
            # tracked in ``dirs``, not in the file ``bindings`` map.  Rewrite
            # every descendant binding prefix.
            old_prefix = old_path.rstrip("/")
            new_prefix = new_path.rstrip("/")
            dirs.discard(old_path)
            dirs.add(new_path)
            for directory in list(dirs):
                if directory == old_path or directory.startswith(old_path + "/"):
                    dirs.discard(directory)
                    dirs.add(new_prefix + directory[len(old_prefix):])
            if old_prefix and old_prefix != "/":
                for path in list(bindings.keys()):
                    if path == old_prefix or path.startswith(old_prefix + "/"):
                        rest = path[len(old_prefix):]
                        rebuilt = new_prefix + rest
                        binding = bindings.pop(path)
                        child_parent, child_name = split_path(rebuilt)
                        bindings[rebuilt] = Binding(
                            binding.dentry, binding.inode, child_parent, child_name
                        )
        else:
            old_binding = bindings.pop(old_path, None)
            dentry = str(
                record.get("dentry") or (old_binding.dentry if old_binding else new_path)
            )
            inode_id = str(
                record.get("inode") or (old_binding.inode if old_binding else "")
            )
            bindings[new_path] = Binding(dentry, inode_id, new_parent, new_name)
            dirs.add(new_parent)


def scan_tree(root: Path) -> Tuple[Dict[str, Tuple[int, int]], Set[str]]:
    """Return ``{posix relative path: (dev, ino)}`` for files and dir set."""
    tree = root / "tree"
    files: Dict[str, Tuple[int, int]] = {}
    dirs: Set[str] = {"/"}
    if not tree.exists():
        return files, dirs
    for current, directory_names, file_names in os.walk(str(tree)):
        current_path = Path(current)
        rel_dir = current_path.relative_to(tree)
        dir_label = "/" if str(rel_dir) == "." else "/" + rel_dir.as_posix()
        if dir_label != "/":
            dirs.add(dir_label.rstrip("/"))
        for name in file_names:
            full = current_path / name
            try:
                stat_result = os.stat(str(full))
            except OSError:
                continue
            rel = (rel_dir / name).as_posix() if str(rel_dir) != "." else name
            files["/" + rel] = (stat_result.st_dev, stat_result.st_ino)
    return files, dirs


def inode_store_index(root: Path) -> Dict[Tuple[int, int], str]:
    index: Dict[Tuple[int, int], str] = {}
    inodes_dir = root / "inodes"
    if not inodes_dir.exists():
        return index
    for entry in inodes_dir.iterdir():
        if not entry.is_file() or not entry.name.endswith(".data"):
            continue
        try:
            stat_result = entry.stat()
        except OSError:
            continue
        inode_id = entry.name[: -len(".data")]
        index[(stat_result.st_dev, stat_result.st_ino)] = inode_id
    return index


def recover_root(
    root: os.PathLike | str,
    reconcile: bool = True,
) -> Dict[str, Any]:
    """Recover the canonical namespace from WAL + checkpoint and reconcile.

    The WAL is read line by line with a bounded pending set; committed
    transactions are applied as their commit record is seen.  Returns a
    JSON-serializable report including invariant counts and repair actions.
    """
    root = Path(root)
    checkpoint = load_checkpoint(root)
    bindings: Dict[str, Binding] = {}
    dirs: Set[str] = {"/"}
    inodes: Dict[str, Dict[str, Any]] = {}
    applied_lsn = 0
    if checkpoint:
        applied_lsn = int(checkpoint.get("lsn") or 0)
        dirs = set(checkpoint.get("dirs") or ["/"])
        inodes = dict(checkpoint.get("inodes") or {})
        for path, data in (checkpoint.get("bindings") or {}).items():
            bindings[path] = Binding(
                dentry=str(data.get("dentry") or path),
                inode=str(data.get("inode") or ""),
                parent=str(data.get("parent") or "/"),
                name=str(data.get("name") or posixpath.basename(path)),
            )

    pending: Dict[str, List[Dict[str, Any]]] = {}
    records_read = 0
    committed_txns: Set[str] = set()
    discarded_txns: Set[str] = set()
    committed_unlinked_inodes: Set[str] = set()
    barrier_count = 0
    max_lsn = applied_lsn

    for record in _iter_wal_records(root / "wal.log"):
        records_read += 1
        lsn = int(record.get("lsn") or 0)
        max_lsn = max(max_lsn, lsn)
        if lsn and lsn <= applied_lsn:
            continue
        op = record.get("op")
        txn = str(record.get("txn") or "")
        if op == "barrier":
            barrier_count += 1
            continue
        if op == "commit":
            committed_txns.add(txn)
            intents = pending.pop(txn, [])
            for intent in intents:
                if intent.get("action") == "unlink" and intent.get("inode"):
                    committed_unlinked_inodes.add(str(intent["inode"]))
                apply_intent_record(bindings, dirs, inodes, intent)
            continue
        if op == "intent":
            pending.setdefault(txn, []).append(record)

    discarded_txns = set(pending.keys())

    files_before, dirs_before = scan_tree(root)
    store_index = inode_store_index(root)
    crash_image: List[Dict[str, Any]] = []
    for path in sorted(files_before):
        dev_ino = files_before[path]
        inode_id = store_index.get(dev_ino)
        binding = bindings.get(path)
        parent, name = split_path(path)
        crash_image.append(
            {
                "path": path,
                "parent": parent,
                "name": name,
                "st_ino": dev_ino[1],
                "inode": inode_id,
                "dentry": binding.dentry if binding is not None else None,
                "canonical": binding is not None,
                "source": "disk-scan",
            }
        )

    alias_groups: List[Dict[str, Any]] = []
    dentry_paths: Dict[str, Set[str]] = {}
    for path, binding in bindings.items():
        dentry_paths.setdefault(binding.dentry, set()).add(path)
    for dentry, paths in sorted(dentry_paths.items()):
        if len(paths) > 1:
            alias_groups.append({"dentry": dentry, "paths": sorted(paths)})

    referenced_inodes = {binding.inode for binding in bindings.values() if binding.inode}
    known_inodes = set(inodes.keys()) | referenced_inodes
    orphan_inodes = sorted(
        known_inodes - referenced_inodes - committed_unlinked_inodes
    )
    missing_backing: List[str] = []
    for inode_id in sorted(referenced_inodes):
        if not (root / "inodes" / ("%s.data" % inode_id)).exists():
            missing_backing.append(inode_id)

    repair_actions: List[Dict[str, Any]] = []
    if reconcile:
        repair_actions = _reconcile_tree(root, bindings, dirs, store_index)

    files_after, dirs_after = scan_tree(root)
    tree_divergence = _tree_divergence(bindings, files_after)

    signature = json.dumps(
        {path: binding.to_dict() for path, binding in sorted(bindings.items())},
        sort_keys=True,
    )

    if reconcile:
        write_checkpoint(root, bindings, dirs, inodes, max_lsn)

    return {
        "root": str(root),
        "canonical_paths": {path: binding.inode for path, binding in sorted(bindings.items())},
        "bindings": [binding.to_dict() for _, binding in sorted(bindings.items())],
        "dirs": sorted(dirs),
        "crash_image": crash_image,
        "records_read": records_read,
        "wal_lsn": max_lsn,
        "committed_transactions": sorted(committed_txns),
        "discarded_transactions": sorted(discarded_txns),
        "barrier_count": barrier_count,
        "alias_count": len(alias_groups),
        "alias_groups": alias_groups,
        "orphan_inode_count": len(orphan_inodes),
        "orphan_inodes": orphan_inodes,
        "committed_unlinked_inodes": sorted(committed_unlinked_inodes),
        "missing_backing_inodes": missing_backing,
        "repair_actions": repair_actions,
        "repair_count": len(repair_actions),
        "tree_files_before": len(files_before),
        "tree_files_after": len(files_after),
        "tree_divergence_after": len(tree_divergence),
        "tree_divergence": tree_divergence,
        "namespace_signature": signature,
        "bounded_memory": "wal streamed line-by-line; canonical state is O(namespace)",
    }


def _reconcile_tree(
    root: Path,
    bindings: Dict[str, Binding],
    dirs: Set[str],
    store_index: Dict[Tuple[int, int], str],
) -> List[Dict[str, Any]]:
    actions: List[Dict[str, Any]] = []
    tree = root / "tree"

    desired_dirs = {"/"}
    for binding in bindings.values():
        desired_dirs.add(binding.parent)
        parent, _name = split_path(binding.path)
        desired_dirs.add(parent)
    for directory in sorted(desired_dirs, key=lambda p: (p.count("/"), p)):
        fs_dir = tree if directory == "/" else tree / directory.strip("/")
        if not fs_dir.exists():
            fs_dir.mkdir(parents=True, exist_ok=True)
            actions.append({"action": "mkdir", "path": directory})

    desired_files = set(bindings.keys())
    for path in sorted(bindings):
        binding = bindings[path]
        target = tree / path.lstrip("/")
        store_file = root / "inodes" / ("%s.data" % binding.inode)
        parent_dir = target.parent
        parent_dir.mkdir(parents=True, exist_ok=True)
        if target.exists():
            try:
                target_ino = (target.stat().st_dev, target.stat().st_ino)
                expected = store_index.get(target_ino)
            except OSError:
                expected = None
            if expected != binding.inode or not store_file.exists():
                target.unlink()
                actions.append({"action": "replace", "path": path, "inode": binding.inode})
        if not target.exists():
            if not store_file.exists():
                raise FileNotFoundError(
                    "cannot reconcile %s: backing inode %s missing" % (path, binding.inode)
                )
            os.link(str(store_file), str(target))
            actions.append({"action": "relink", "path": path, "inode": binding.inode})

    actual_files, actual_dirs = scan_tree(root)
    for path in sorted(actual_files):
        if path not in desired_files:
            target = tree / path.lstrip("/")
            target.unlink()
            actions.append({"action": "remove-stale", "path": path})

    for directory in sorted(actual_dirs - desired_dirs, key=lambda p: p.count("/"), reverse=True):
        fs_dir = tree / directory.strip("/")
        try:
            fs_dir.rmdir()
            actions.append({"action": "rmdir-stale", "path": directory})
        except OSError:
            # Non-empty because of a file we missed; leave it and let verify report.
            pass
    return actions


def _tree_divergence(bindings: Dict[str, Binding], files_after: Dict[str, Tuple[int, int]]) -> List[str]:
    desired = set(bindings.keys())
    actual = set(files_after.keys())
    return sorted(desired ^ actual)


def verify_root(root: os.PathLike | str) -> Dict[str, Any]:
    """Independent post-recovery verification of a reconciled namespace."""
    report = recover_root(root, reconcile=False)
    root_path = Path(root)
    files, _dirs = scan_tree(root_path)
    store_index = inode_store_index(root_path)
    problems: List[str] = []
    for binding in report["bindings"]:
        path = binding["path"]
        dev_ino = files.get(path)
        if dev_ino is None:
            problems.append("missing dentry %s" % path)
            continue
        if store_index.get(dev_ino) != binding["inode"]:
            problems.append("inode mismatch at %s" % path)
    for path in files:
        if path not in report["canonical_paths"]:
            problems.append("unexpected dentry %s" % path)
    if report["alias_count"]:
        problems.append("alias groups: %s" % report["alias_groups"])
    if report["missing_backing_inodes"]:
        problems.append("missing backing inodes: %s" % report["missing_backing_inodes"])
    report["ok"] = not problems
    report["problems"] = problems
    return report


def main(argv: Optional[List[str]] = None) -> int:
    import argparse

    parser = argparse.ArgumentParser(prog="python -m namespace_replayer.diskns")
    sub = parser.add_subparsers(dest="command", required=True)
    rec = sub.add_parser("recover", help="recover and reconcile a namespace root")
    rec.add_argument("root")
    rec.add_argument("--no-reconcile", action="store_true")
    ver = sub.add_parser("verify", help="recover read-only and verify invariants")
    ver.add_argument("root")
    args = parser.parse_args(argv)

    if args.command == "recover":
        report = recover_root(args.root, reconcile=not args.no_reconcile)
    else:
        report = verify_root(args.root)
    print(json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True))
    if args.command == "verify" and not report.get("ok"):
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
