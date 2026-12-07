# Copyright (c) 2026 Hans Valerie
"""Establish and verify private launcher directories without TLS dependencies."""

import os
import platform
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
