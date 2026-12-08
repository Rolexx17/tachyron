# Copyright (c) 2026 Hans Valerie
"""Establish and verify private launcher directories without TLS dependencies."""

import json
import os
import platform
import shutil
import subprocess
from pathlib import Path

from scripts.preflight_config import ConfigError


def permission_command(
    executable: Path, *args: str, env: dict[str, str] | None = None
) -> None:
    """Run a fixed OS permission utility and discard its private diagnostics."""
    result = subprocess.run(  # noqa: S603 -- Fixed OS utilities and literal path arguments.
        [str(executable), *args],
        timeout=10,
        check=False,
        env=env,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    if result.returncode:
        raise ConfigError(
            "Could not establish or verify private filesystem permissions."
        )


def windows_system() -> Path:
    """Locate the native Windows permission tools."""
    return Path(os.environ.get("SYSTEMROOT", r"C:\Windows")) / "System32"


def protect_windows(root: Path) -> None:
    """Grant the current Windows SID access before writing any files."""
    permission_command(
        windows_system() / "WindowsPowerShell/v1.0/powershell.exe",
        "-NoProfile",
        "-NonInteractive",
        "-Command",
        "$ErrorActionPreference = 'Stop'; "
        "$owner = [Security.Principal.WindowsIdentity]::GetCurrent().User; "
        "$acl = [Security.AccessControl.DirectorySecurity]::new(); "
        "$acl.SetAccessRuleProtection($true, $false); "
        "$acl.SetOwner($owner); "
        "$rule = [Security.AccessControl.FileSystemAccessRule]::new("
        "$owner, 'FullControl', 'ContainerInherit,ObjectInherit', 'None', 'Allow'); "
        "$acl.SetAccessRule($rule); "
        "[System.IO.Directory]::SetAccessControl($env:TACHYRON_PRIVATE_ROOT, $acl); exit 0",
        env={**os.environ, "TACHYRON_PRIVATE_ROOT": str(root)},
    )


def verify_private_root(root: Path) -> None:
    """Verify the bundle root remains private to its owner before use."""
    system = platform.system()
    if system == "Windows":
        permission_command(
            windows_system() / "WindowsPowerShell/v1.0/powershell.exe",
            "-NoProfile",
            "-NonInteractive",
            "-Command",
            "$ErrorActionPreference = 'Stop'; "
            "$owner = [Security.Principal.WindowsIdentity]::GetCurrent().User; "
            "$acl = [System.IO.Directory]::GetAccessControl($env:TACHYRON_PRIVATE_ROOT); "
            "$rules = $acl.GetAccessRules($true, $true, [Security.Principal.SecurityIdentifier]); "
            "if (!$acl.AreAccessRulesProtected -or "
            "$acl.GetOwner([Security.Principal.SecurityIdentifier]) -ne $owner -or "
            "$rules.Count -ne 1 -or $rules[0].IdentityReference.Value -ne $owner.Value -or "
            "$rules[0].AccessControlType -ne 'Allow') { exit 1 }; exit 0",
            env={**os.environ, "TACHYRON_PRIVATE_ROOT": str(root)},
        )
    elif os.name == "posix":
        metadata = root.stat()
        if (
            metadata.st_uid != getattr(os, "getuid", lambda: None)()
            or metadata.st_mode & 0o077
        ):
            raise ConfigError(
                "The private configuration directory must be accessible only to its owner."
            )
    else:
        raise ConfigError(
            "Could not verify private directory permissions on this host."
        )


def verify_renewal_access(paths: list[Path], *, service: bool | None) -> None:
    """Refuse credentials readable by principals outside the managed policy."""
    if platform.system() == "Windows":
        permission_command(
            windows_system() / "WindowsPowerShell/v1.0/powershell.exe",
            "-NoProfile",
            "-NonInteractive",
            "-Command",
            "$ErrorActionPreference = 'Stop'; "
            "$identity = [Security.Principal.WindowsIdentity]::GetCurrent(); "
            "$owner = $identity.User.Value; "
            # Elevated tokens may default new objects to the built-in Administrators owner.
            "$adminOwner = $identity.Owner.Value -eq 'S-1-5-32-544'; "
            "foreach ($path in (ConvertFrom-Json $env:TACHYRON_RENEWAL_PATHS)) { "
            "$acl = if ([IO.Directory]::Exists($path)) { [IO.Directory]::GetAccessControl($path) } "
            "else { [IO.File]::GetAccessControl($path) }; "
            "$rules = $acl.GetAccessRules($true, $true, [Security.Principal.SecurityIdentifier]); "
            "$fileOwner = $acl.GetOwner([Security.Principal.SecurityIdentifier]).Value; "
            "if (($fileOwner -ne $owner -and !($adminOwner -and $fileOwner -eq 'S-1-5-32-544')) "
            "-or $rules.Count -ne 1 -or $rules[0].IdentityReference.Value -ne $owner "
            "-or $rules[0].AccessControlType -ne 'Allow') { exit 1 } }; exit 0",
            env={
                **os.environ,
                "TACHYRON_RENEWAL_PATHS": json.dumps(list(map(str, paths))),
            },
        )
        return
    if platform.system() != "Linux":
        raise ConfigError("Certificate renewal requires a supported local filesystem.")
    getfacl = shutil.which("getfacl")
    if getfacl is None:
        raise ConfigError(
            "Install the Linux acl utilities before renewing certificates."
        )
    try:
        inspect_linux_acls(Path(getfacl).absolute(), paths, service=service)
    except (OSError, ValueError, subprocess.SubprocessError):
        raise ConfigError(
            "Could not verify private permissions for certificate renewal."
        ) from None


def inspect_linux_acls(
    executable: Path, paths: list[Path], *, service: bool | None
) -> None:
    """Check owner permissions and any narrowly scoped service ACL."""
    owner = getattr(os, "getuid", lambda: -1)()
    result = subprocess.run(  # noqa: S603 -- Fixed ACL reader and verified local paths.
        [str(executable), "-cpn", "--", *map(str, paths)],
        env={**os.environ, "LC_ALL": "C"},
        stdin=subprocess.DEVNULL,
        capture_output=True,
        text=True,
        check=True,
        timeout=10,
    )
    blocks = result.stdout.strip().split("\n\n")
    if len(blocks) != len(paths):
        raise ValueError
    for path, block in zip(paths, blocks, strict=True):
        verify_linux_acl(path, block, owner=owner, service=service)


def verify_linux_acl(
    path: Path, block: str, *, owner: int, service: bool | None
) -> None:
    """Require the owner ACL and at most the managed service grant."""
    if path.stat().st_uid != owner:
        raise ValueError
    rules = {line.split("#", 1)[0].strip() for line in block.splitlines()}
    expected = {"group::---", "other::---"}
    expected.add("user::rwx" if path.is_dir() else "user::rw-")
    if service is None:
        service = any(rule.startswith("user:10001:") for rule in rules)
    if service and owner != 10001:
        access = "r-x" if path.is_dir() else "r--"
        expected.update((f"user:10001:{access}", f"mask::{access}"))
    if rules != expected:
        raise ValueError
