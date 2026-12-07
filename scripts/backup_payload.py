# Copyright (c) 2026 Hans Valerie
"""Bounded, uncompressed standalone volume format shared by the host and helper."""

import json
import os
import re
import shutil
import stat
from dataclasses import astuple, dataclass
from errno import ENOSPC
from hashlib import sha256
from pathlib import Path
from typing import BinaryIO, Protocol, cast

MAGIC = b"TACHYRON-STATE-1\n"
MAX_DATA = 8 * 2**30
MAX_INVENTORY = 16 * 2**20
MAX_ENTRIES = 65_536
MAX_PAYLOAD = len(MAGIC) + 4 + MAX_INVENTORY + MAX_DATA
MIN_FREE = 64 * 2**20
UID = 10001
STATE = Path("/var/lib/tachyron")
RUN_ID = re.compile(r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}")
REQUIRED = {
    ".": "d",
    "datasets": "d",
    "datasets/catalog.sqlite3": "f",
    "datasets/objects": "d",
    "results": "d",
    "results/history.sqlite3": "f",
}


@dataclass(frozen=True)
class Entry:
    name: str
    kind: str
    mode: int
    mtime: int
    size: int
    target: str


class Output(Protocol):
    def write(self, data: bytes, /) -> int: ...


class HashOutput:
    def __init__(self) -> None:
        self.digest = sha256()

    def write(self, data: bytes, /) -> int:
        self.digest.update(data)
        return len(data)


def managed_path(parts: list[str]) -> bool:
    """Admit only the catalog, history and their managed object and run trees."""
    root, child, *rest = parts
    if root == "datasets" and child == "objects":
        return RUN_ID.fullmatch(rest[0]) is not None and (
            len(rest) == 1
            or rest[1] == "files"
            or (len(rest) == 2 and rest[1] == ".owner")
        )
    if root == "results" and child == "operations":
        return not rest or RUN_ID.fullmatch(rest[0]) is not None
    return (
        root == "results"
        and RUN_ID.fullmatch(child) is not None
        and (not rest or rest[0] == "experiment")
    )


def entry_path(name: str) -> None:
    """Validate a canonical portable relative path before any filesystem access."""
    if name in REQUIRED:
        return
    parts = name.split("/")
    if (
        len(name.encode()) > 4096
        or not 2 <= len(parts) <= 64
        or any(part in {"", ".", ".."} or len(part.encode()) > 255 for part in parts)
        or any(ord(char) < 32 or ord(char) == 127 or char in "\\:" for char in name)
        or not managed_path(parts)
    ):
        raise ValueError


def known_kind(name: str) -> str | None:
    """Recognize the managed layout nodes whose type is independent of a workload."""
    if name in REQUIRED:
        return REQUIRED[name]
    parts = name.split("/")
    if parts[:2] == ["datasets", "objects"]:
        if len(parts) == 3 or (len(parts) == 4 and parts[3] == "files"):
            return "d"
        if len(parts) == 4 and parts[3] == ".owner":
            return "f"
    if parts[0] == "results" and len(parts) <= 3:
        return "d"
    return None


def read_entry(value: object) -> Entry:
    if not isinstance(value, list):
        raise TypeError
    parts = cast("list[object]", value)
    if len(parts) != 6:
        raise ValueError
    name, kind, mode, mtime, size, target = parts
    if (
        not isinstance(name, str)
        or not isinstance(kind, str)
        or kind not in {"d", "f", "h"}
        or type(mode) is not int
        or not 0 <= mode <= 0o777
        or type(mtime) is not int
        or not 0 <= mtime < 2**63
        or type(size) is not int
        or not 0 <= size <= MAX_DATA
        or not isinstance(target, str)
        or (kind != "f" and size != 0)
        or (kind != "h" and target != "")
    ):
        raise ValueError
    entry_path(name)
    return Entry(name, kind, mode, mtime, size, target)


def validate_inventory(entries: list[Entry]) -> int:
    """Require parents first and allow hard links only to prior regular files."""
    names: dict[str, Entry] = {}
    total = 0
    previous: list[str] = []
    for entry in entries:
        parts = entry.name.split("/")
        validate_member(entry, parts, previous, names)
        previous = parts
        names[entry.name] = entry
        total += entry.size
    if (
        any(
            name not in names or names[name].kind != kind
            for name, kind in REQUIRED.items()
        )
        or any(
            not {f"{name}/.owner", f"{name}/files"}.issubset(names)
            for name in names
            if name.startswith("datasets/objects/") and name.count("/") == 2
        )
        or total > MAX_DATA
    ):
        raise ValueError
    return total


def validate_member(
    entry: Entry, parts: list[str], previous: list[str], names: dict[str, Entry]
) -> None:
    """Check order and require that referenced paths are already established."""
    kind = known_kind(entry.name)
    if parts <= previous or (kind is not None and entry.kind != kind):
        raise ValueError
    parent = names.get(entry.name.rpartition("/")[0] or ".")
    if entry.name != "." and (parent is None or parent.kind != "d"):
        raise ValueError
    if entry.kind != "h":
        return
    target = names.get(entry.target)
    if target is None or (target.kind, target.mode, target.mtime) != (
        "f",
        entry.mode,
        entry.mtime,
    ):
        raise ValueError


def read_inventory(stream: BinaryIO) -> tuple[bytes, list[Entry], int]:
    magic = stream.read(len(MAGIC))
    length = stream.read(4)
    size = int.from_bytes(length, "big")
    if magic != MAGIC or len(length) != 4 or not 0 < size <= MAX_INVENTORY:
        raise ValueError
    encoded = stream.read(size)
    if len(encoded) != size:
        raise ValueError
    value: object = json.loads(encoded)
    if not isinstance(value, list):
        raise TypeError
    items = cast("list[object]", value)
    if not 0 < len(items) <= MAX_ENTRIES:
        raise ValueError
    entries = [read_entry(item) for item in items]
    return magic + length + encoded, entries, validate_inventory(entries)


def file_bytes(stream: BinaryIO, size: int, output: Output) -> None:
    remaining = size
    while remaining:
        chunk = stream.read(min(remaining, 2**20))
        if not chunk:
            raise ValueError
        output.write(chunk)
        remaining -= len(chunk)


def verify_payload(stream: BinaryIO) -> tuple[str, int, int]:
    """Read exactly the declared bytes, validating the structure and whole-file hash."""
    header, entries, size = read_inventory(stream)
    output = HashOutput()
    output.write(header)
    file_bytes(stream, size, output)
    if stream.read(1):
        raise ValueError
    return output.digest.hexdigest(), len(header) + size, len(entries)


def filesystem_entry(
    path: Path, name: str, info: os.stat_result, files: dict[tuple[int, int], str]
) -> Entry:
    if (info.st_uid, info.st_gid) != (UID, UID) or stat.S_IMODE(info.st_mode) > 0o777:
        raise ValueError
    if stat.S_ISDIR(info.st_mode):
        return Entry(name, "d", stat.S_IMODE(info.st_mode), info.st_mtime_ns, 0, "")
    if not stat.S_ISREG(info.st_mode) or path.is_symlink():
        raise ValueError
    identity = info.st_dev, info.st_ino
    target = files.setdefault(identity, name) if info.st_nlink > 1 else name
    kind, size = ("f", info.st_size) if name == target else ("h", 0)
    return Entry(
        name,
        kind,
        stat.S_IMODE(info.st_mode),
        info.st_mtime_ns,
        size,
        target if kind == "h" else "",
    )


def volume_inventory(root: Path) -> list[Entry]:
    entries: list[Entry] = []
    files: dict[tuple[int, int], str] = {}
    device = root.lstat().st_dev

    def visit(path: Path) -> None:
        name = path.relative_to(root).as_posix()
        entry_path(name)
        info = path.lstat()
        if len(entries) >= MAX_ENTRIES or info.st_dev != device:
            raise ValueError
        entry = filesystem_entry(path, name, info, files)
        entries.append(entry)
        if entry.kind == "d":
            with os.scandir(path) as children:
                # Bound the per-directory sort independently of the number of descendants.
                names: list[str] = []
                for child in children:
                    if len(names) + len(entries) >= MAX_ENTRIES:
                        raise ValueError
                    names.append(child.name)
            for child in sorted(names):
                visit(path / child)

    visit(root)
    validate_inventory(entries)
    return entries


def capture(
    root: Path, entries: list[Entry], output: Output, limit: int = MAX_PAYLOAD
) -> None:
    encoded = json.dumps([astuple(entry) for entry in entries]).encode()
    if len(encoded) > MAX_INVENTORY:
        raise ValueError
    header = MAGIC + len(encoded).to_bytes(4, "big") + encoded
    if len(header) + sum(entry.size for entry in entries) > limit:
        raise OSError(ENOSPC, "Insufficient free space")
    output.write(header)
    for entry in entries:
        if entry.kind == "f":
            with (root / entry.name).open("rb") as source:
                file_bytes(source, entry.size, output)
                if source.read(1):
                    raise ValueError
    if volume_inventory(root) != entries:
        raise ValueError


def prepare_empty_volume(root: Path, size: int) -> None:
    """Accept only the empty directories seeded by the stock backend image."""
    for path in root.iterdir():
        if (
            path.name not in {"datasets", "results"}
            or not stat.S_ISDIR(path.lstat().st_mode)
            or next(path.iterdir(), None) is not None
        ):
            raise ValueError
    if shutil.disk_usage(root).free < size + MIN_FREE:
        raise OSError(ENOSPC, "Insufficient free space")


def unpack(root: Path, stream: BinaryIO) -> None:
    _, entries, size = read_inventory(stream)
    prepare_empty_volume(root, size)
    for entry in entries:
        extract_member(root, entry, stream)
    if stream.read(1):
        raise ValueError
    for entry in reversed(entries):
        if entry.kind != "h":
            persist_member(root / entry.name, entry)


def extract_member(root: Path, entry: Entry, stream: BinaryIO) -> None:
    """Create one verified member, keeping existing files outside the write path."""
    path = root / entry.name
    if entry.kind == "d":
        path.mkdir(mode=0o700, exist_ok=entry.name in {".", "datasets", "results"})
        return
    if entry.kind == "h":
        path.hardlink_to(root / entry.target)
        return
    with path.open("xb") as output:
        file_bytes(stream, entry.size, output)


def persist_member(path: Path, entry: Entry) -> None:
    """Restore inode metadata and flush it after all child entries are created."""
    path.chmod(entry.mode)
    os.utime(path, ns=(entry.mtime, entry.mtime))
    descriptor = os.open(path, os.O_RDONLY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)
