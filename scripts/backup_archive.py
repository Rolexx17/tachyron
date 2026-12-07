# Copyright (c) 2026 Hans Valerie
"""Publish and verify a private standalone archive on the host."""

import json
import os
import platform
import re
import stat
from collections.abc import Generator
from contextlib import contextmanager
from dataclasses import asdict, dataclass
from hashlib import sha256
from pathlib import Path
from typing import BinaryIO, cast

from scripts.backup_payload import MAX_PAYLOAD, verify_payload
from scripts.compose_preflight import ROOT, PreflightError
from scripts.deployment_permissions import (
    permission_command,
    protect_windows,
    verify_private_root,
    windows_system,
)
from scripts.preflight_config import local_path

HEX40 = re.compile(r"[0-9a-f]{40}")
HEX64 = re.compile(r"[0-9a-f]{64}")
IMAGE_ID = re.compile(r"sha256:[0-9a-f]{64}")
MANIFEST = "manifest.json"
PAYLOAD = "state.bin"
PENDING = "manifest.pending"


@dataclass(frozen=True)
class Manifest:
    revision: str
    compatibility: str
    source_resources: str
    source_volume: str
    backend: str
    dashboard: str
    sha256: str
    bytes: int
    entries: int


def archive_path(value: Path) -> Path:
    """Keep archives on direct local paths outside Git and the launcher receipts."""
    path = local_path(str(value))
    if (
        path != path.resolve()
        or path.is_relative_to(ROOT)
        or path.is_relative_to(Path.home() / ".tachyron-deployments")
    ):
        raise ValueError
    return path


def create_archive(path: Path) -> None:
    path.mkdir(mode=0o700)
    if platform.system() == "Windows":
        protect_windows(path)
    verify_private_root(path)


def verify_file(path: Path) -> os.stat_result:
    info = path.lstat()
    if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or path.is_symlink():
        raise ValueError
    if platform.system() == "Windows":
        permission_command(
            windows_system() / "WindowsPowerShell/v1.0/powershell.exe",
            "-NoProfile",
            "-NonInteractive",
            "-Command",
            "$ErrorActionPreference = 'Stop'; "
            "$owner = [Security.Principal.WindowsIdentity]::GetCurrent().User; "
            "$acl = [System.IO.File]::GetAccessControl($env:TACHYRON_ARCHIVE_FILE); "
            "$rules = $acl.GetAccessRules($true, $true, [Security.Principal.SecurityIdentifier]); "
            "if ($acl.GetOwner([Security.Principal.SecurityIdentifier]) -ne $owner -or "
            "$rules.Count -ne 1 -or $rules[0].IdentityReference.Value -ne $owner.Value -or "
            "$rules[0].AccessControlType -ne 'Allow') { exit 1 }; exit 0",
            env={**os.environ, "TACHYRON_ARCHIVE_FILE": str(path)},
        )
    elif info.st_mode & 0o077 or info.st_uid != path.parent.stat().st_uid:
        raise ValueError
    return info


def file_identity(info: os.stat_result) -> tuple[int, ...]:
    return (
        info.st_dev,
        info.st_ino,
        info.st_mode,
        info.st_nlink,
        info.st_size,
        info.st_mtime_ns,
    )


@contextmanager
def open_private(path: Path) -> Generator[tuple[BinaryIO, os.stat_result], None, None]:
    """Match the opened descriptor to the checked regular file."""
    info = verify_file(path)
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_BINARY", 0)
    with os.fdopen(os.open(path, flags), "rb") as stream:
        handle = os.fstat(stream.fileno())
        # Older Windows Python builds omit file identifiers in fstat.
        opened = handle if handle.st_ino else path.lstat()
        if (
            file_identity(info) != file_identity(opened)
            or handle.st_size != info.st_size
            or not stat.S_ISREG(handle.st_mode)
        ):
            raise ValueError
        yield stream, handle


def unique_members(pairs: list[tuple[str, object]]) -> dict[str, object]:
    fields = dict(pairs)
    if len(fields) != len(pairs):
        raise ValueError
    return fields


def read_manifest(path: Path, trusted_digest: str | None) -> Manifest:
    with open_private(path) as (stream, info):
        data = stream.read(4097)
        if not 0 < len(data) <= 4096 or len(data) != info.st_size:
            raise ValueError
    if trusted_digest is not None and sha256(data).hexdigest() != trusted_digest:
        raise PreflightError(
            "backup-trust",
            "The manifest does not match the separately recorded SHA-256.",
        )
    raw: object = json.loads(data, object_pairs_hook=unique_members)
    if not isinstance(raw, dict):
        raise TypeError
    fields = cast("dict[str, object]", raw)
    version = fields.pop("version", None)
    mode = fields.pop("mode", None)
    if (
        type(version) is not int
        or version != 1
        or mode != "standalone"
        or len(fields) != 9
    ):
        raise ValueError

    def match(key: str, pattern: re.Pattern[str]) -> str:
        value = fields[key]
        if not isinstance(value, str) or not pattern.fullmatch(value):
            raise ValueError
        return value

    size, entries = fields["bytes"], fields["entries"]
    if type(size) is not int or type(entries) is not int:
        raise ValueError
    return Manifest(
        match("revision", HEX40),
        match("compatibility", HEX64),
        match("source_resources", HEX64),
        match("source_volume", re.compile(r"[a-z0-9][a-z0-9_-]*_state")),
        match("backend", IMAGE_ID),
        match("dashboard", IMAGE_ID),
        match("sha256", HEX64),
        size,
        entries,
    )


@contextmanager
def checked_archive(
    path: Path, trusted_digest: str | None = None
) -> Generator[tuple[Manifest, BinaryIO], None, None]:
    """Keep the exact verified file descriptor open through restore."""
    verify_private_root(path)
    if {item.name for item in path.iterdir()} != {MANIFEST, PAYLOAD}:
        raise ValueError
    manifest = read_manifest(path / MANIFEST, trusted_digest)
    with open_private(path / PAYLOAD) as (stream, info):
        if info.st_size != manifest.bytes or info.st_size > MAX_PAYLOAD:
            raise ValueError
        if verify_payload(stream) != (
            manifest.sha256,
            manifest.bytes,
            manifest.entries,
        ):
            raise ValueError
        after = os.fstat(stream.fileno())
        if (
            file_identity(info) != file_identity(after)
            or info.st_ctime_ns != after.st_ctime_ns
        ):
            raise ValueError
        stream.seek(0)
        yield manifest, stream


def private_output(path: Path) -> BinaryIO:
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_BINARY", 0)
    return os.fdopen(os.open(path, flags, 0o600), "wb")


def publish(path: Path, manifest: Manifest) -> str:
    """Keep a completion marker absent until the verified archive is durable."""
    data = json.dumps(
        {"version": 1, "mode": "standalone", **asdict(manifest)}, sort_keys=True
    ).encode()
    with private_output(path / PENDING) as stream:
        stream.write(data)
        stream.flush()
        os.fsync(stream.fileno())
    (path / PENDING).replace(path / MANIFEST)
    if os.name == "posix":
        descriptor = os.open(path, os.O_RDONLY)
        try:
            os.fsync(descriptor)
        finally:
            os.close(descriptor)
    return sha256(data).hexdigest()
