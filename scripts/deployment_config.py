# Copyright (c) 2026 Hans Valerie
"""Prepare private configuration for a new dashboard-enabled Compose project."""

from __future__ import annotations

import json
import os
import platform
import secrets
import shutil
from datetime import UTC, datetime, timedelta
from hashlib import sha256
from pathlib import Path
from uuid import uuid4

from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.x509.oid import ExtendedKeyUsageOID, NameOID

from scripts.compose_preflight import ROOT, Selection
from scripts.deployment_permissions import (
    permission_command,
    protect_windows,
    verify_private_root,
)
from scripts.preflight_config import (
    ConfigError,
    disjoint_batch_dataset,
    file_bytes,
    local_path,
)

CONTAINER_UID = 10001
STREAM = "TACHYRON_INGRESS_V1"
ALERTS = "TACHYRON_STREAM_ALERTS_V1"
CONSUMER = "tachyron-stream-v1"
WORKERS = ("worker1", "worker2")
ENV_FILE = "compose.env"
MANIFEST = "deployment.json"


def private_root(path: Path) -> Path:
    """Resolve the destination and reject checkout paths and direct aliases."""
    if platform.system() not in {"Windows", "Linux"}:
        raise ConfigError("Private provisioning is supported on Windows and Linux.")
    if path.is_symlink() or path.absolute() != path.resolve():
        raise ConfigError("Use a direct path for the private configuration directory.")
    root = path.resolve()
    try:
        local_path(str(root))
    except ValueError:
        raise ConfigError("Choose a private directory on the local host.") from None
    if root.is_relative_to(ROOT) or root == root.parent or not root.parent.is_dir():
        raise ConfigError(
            "Choose a private directory outside the checkout with an existing parent."
        )
    return root


def write_private(path: Path, payload: bytes) -> None:
    """Create a host-private file without replacing any existing entry."""
    with os.fdopen(
        os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "wb"
    ) as stream:
        stream.write(payload)


def private_subdirectory(path: Path) -> None:
    """Inherit the protected Windows DACL or create an owner-only POSIX child."""
    path.mkdir(mode=0o777 if os.name == "nt" else 0o700)


def grant_container_reads(root: Path, mode: str, topology: bool) -> None:
    """Grant only the Compose service UID access to generated Linux bind sources."""
    files = [root / "observer.json", root / "operator.token", root / "tls"]
    if mode == "stream":
        files.extend(
            root / name
            for name in ("consumer.password", "operator.password", "producer")
        )
    if topology:
        files.append(root / "topology")
    grant_service_reads(files)


def grant_service_reads(files: list[Path], *, recursive: bool = True) -> None:
    """Give UID 10001 read access to the specified private bind sources."""
    if (
        platform.system() != "Linux"
        or getattr(os, "getuid", lambda: None)() == CONTAINER_UID
    ):
        return
    setfacl = shutil.which("setfacl")
    if setfacl is None:
        raise ConfigError(
            "Install setfacl to grant the Compose service UID access on Linux."
        )
    flags = ["-R"] if recursive else []
    permission_command(
        Path(setfacl).absolute(),
        *flags,
        "-m",
        f"u:{CONTAINER_UID}:rX",
        *map(str, files),
    )


def certificate(
    name: str,
    key: ec.EllipticCurvePrivateKey,
    issuer: tuple[x509.Certificate, ec.EllipticCurvePrivateKey] | None = None,
    *,
    server: bool = False,
) -> x509.Certificate:
    """Issue an ECDSA CA or service leaf with a role-specific extended key usage."""
    subject = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, name)])
    now = datetime.now(UTC)
    builder = (
        x509.CertificateBuilder()
        .subject_name(subject)
        .issuer_name(issuer[0].subject if issuer else subject)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - timedelta(minutes=5))
        .not_valid_after(now + timedelta(days=365 if issuer is None else 90))
        .add_extension(
            x509.BasicConstraints(
                ca=issuer is None, path_length=0 if issuer is None else None
            ),
            critical=True,
        )
        .add_extension(
            x509.KeyUsage(
                issuer is not None,
                False,
                False,
                False,
                False,
                issuer is None,
                issuer is None,
                False,
                False,
            ),
            critical=True,
        )
    )
    if issuer is not None:
        usage = (
            ExtendedKeyUsageOID.SERVER_AUTH
            if server
            else ExtendedKeyUsageOID.CLIENT_AUTH
        )
        builder = builder.add_extension(x509.ExtendedKeyUsage([usage]), critical=False)
    if server:
        builder = builder.add_extension(
            x509.SubjectAlternativeName([x509.DNSName(name)]), critical=False
        )
    return builder.sign(issuer[1] if issuer else key, hashes.SHA256())


def verify_key_identities(folders: tuple[Path, ...]) -> None:
    """Require distinct public-key identities regardless of private-key encoding."""
    identities: set[bytes] = set()
    try:
        for folder in folders:
            key = serialization.load_pem_private_key(
                file_bytes(folder / "key.pem"), password=None
            )
            identity = key.public_key().public_bytes(
                serialization.Encoding.DER,
                serialization.PublicFormat.SubjectPublicKeyInfo,
            )
            if identity in identities:
                raise ValueError
            identities.add(identity)
    except (OSError, TypeError, ValueError):
        raise ConfigError(
            "Check that the coordinator and each worker have distinct TLS keys."
        ) from None


def tls_payloads(mode: str) -> dict[str, bytes]:
    """Issue one generation without retaining the CA signing key."""
    ca_key = ec.generate_private_key(ec.SECP256R1())
    ca = certificate("Tachyron local deployment CA", ca_key)
    pem = serialization.Encoding.PEM
    pins: dict[str, str] = {}
    payloads: dict[str, bytes] = {}
    for role in ("coordinator", *WORKERS):
        key = ec.generate_private_key(ec.SECP256R1())
        server = role == "coordinator"
        name = "consumer" if server and mode == "stream" else role
        leaf = certificate(name, key, (ca, ca_key), server=server)
        payloads[f"{role}/ca.pem"] = ca.public_bytes(pem)
        payloads[f"{role}/cert.pem"] = leaf.public_bytes(pem)
        payloads[f"{role}/key.pem"] = key.private_bytes(
            pem, serialization.PrivateFormat.PKCS8, serialization.NoEncryption()
        )
        if not server:
            pins[role] = leaf.fingerprint(hashes.SHA256()).hex()
    payloads["coordinator/allow.json"] = json.dumps(pins).encode()
    return payloads


def write_tls(root: Path, payloads: dict[str, bytes]) -> None:
    """Create the managed per-service bind directories and credential files."""
    private_subdirectory(root)
    for role in ("coordinator", *WORKERS):
        private_subdirectory(root / role)
    for relative, payload in payloads.items():
        write_private(root / relative, payload)


def prepare_tls(root: Path, mode: str) -> None:
    """Provision TLS for a fresh deployment."""
    write_tls(root, tls_payloads(mode))
    verify_key_identities(tuple(root / role for role in ("coordinator", *WORKERS)))


def broker_users(passwords: dict[str, str]) -> list[dict[str, object]]:
    """Scope publishing to the subjects required by each current runtime role."""
    info = f"$JS.API.STREAM.INFO.{STREAM}"
    alert_info = f"$JS.API.STREAM.INFO.{ALERTS}"
    consumer_info = f"$JS.API.CONSUMER.INFO.{STREAM}.{CONSUMER}"
    get = f"$JS.API.STREAM.MSG.GET.{STREAM}"
    subjects = {
        "operator": [
            info,
            alert_info,
            consumer_info,
            get,
            f"$JS.API.STREAM.CREATE.{STREAM}",
            f"$JS.API.STREAM.CREATE.{ALERTS}",
            f"$JS.API.CONSUMER.CREATE.{STREAM}.{CONSUMER}.tachyron.ingress.*",
            f"$JS.API.CONSUMER.DURABLE.CREATE.{STREAM}.{CONSUMER}",
            f"$JS.API.STREAM.MSG.DELETE.{STREAM}",
        ],
        "consumer": [
            info,
            alert_info,
            consumer_info,
            get,
            f"$JS.API.CONSUMER.MSG.NEXT.{STREAM}.{CONSUMER}",
            f"$JS.ACK.{STREAM}.{CONSUMER}.>",
        ],
        "producer1": ["tachyron.ingress.producer1"],
    }
    return [
        {
            "user": role,
            "password": passwords[role],
            "permissions": {"publish": allowed, "subscribe": [f"_INBOX.{role}.>"]},
        }
        for role, allowed in subjects.items()
    ]


def prepare_stream(
    root: Path, source: bytes
) -> tuple[dict[str, str], dict[str, object]]:
    """Prepare separate NATS credentials and an explicit approved producer input."""
    producer = root / "producer"
    private_subdirectory(producer)
    passwords = {
        role: secrets.token_urlsafe(32)
        for role in ("operator", "consumer", "producer1")
    }
    for role, path in (
        ("operator", root / "operator.password"),
        ("consumer", root / "consumer.password"),
        ("producer1", producer / "password"),
    ):
        write_private(path, passwords[role].encode("ascii"))
    auth = root / "authorization.conf"
    write_private(
        auth,
        (
            "authorization: " + json.dumps({"users": broker_users(passwords)}) + "\n"
        ).encode(),
    )
    write_private(producer / "input", source)
    mounts = {
        "TACHYRON_STREAM_TLS": (root / "tls").as_posix(),
        "TACHYRON_STREAM_AUTH": auth.as_posix(),
        "TACHYRON_STREAM_OPERATOR_PASSWORD": (root / "operator.password").as_posix(),
        "TACHYRON_STREAM_CONSUMER_PASSWORD": (root / "consumer.password").as_posix(),
        "TACHYRON_STREAM_PRODUCER": producer.as_posix(),
    }
    broker: dict[str, object] = {
        "consumer_password": "/run/consumer-password",
        "producer": "producer1",
        "producer_password": "/producer/password",
        "outbox": "/outbox",
        "inputs": {"input": "/producer/input"},
    }
    return mounts, broker


def dotenv(values: dict[str, str]) -> bytes:
    """Use literal values only, with no dotenv expansion of paths."""
    if any("'" in value or "\n" in value or "\r" in value for value in values.values()):
        raise ConfigError(
            "Choose paths without apostrophes or line breaks for Compose."
        )
    return "".join(f"{key}='{value}'\n" for key, value in values.items()).encode()


def manifest(plan: Selection, payload: bytes) -> dict[str, object]:
    """Bind a completed bundle to exactly one deployment selection."""
    return {
        "version": 1,
        "mode": plan.mode,
        "project": plan.project,
        "topology": plan.topology,
        "fourth": plan.fourth,
        "env_sha256": sha256(payload).hexdigest(),
    }


def prepare(root: Path, plan: Selection, source: Path) -> None:
    """Provision once, with a completion marker written after private setup succeeds."""
    root = private_root(root)
    if root.exists():
        raise ConfigError(
            "Private configuration already exists. Choose a new directory; existing files were preserved."
        )
    image = None
    if plan.mode == "batch":
        source = disjoint_batch_dataset(source, root)
        with os.scandir(source):
            pass
        dotenv({"TACHYRON_BATCH_INPUT": source.as_posix()})
    else:
        image = file_bytes(source.resolve(strict=True), 1024 * 1024)
    dotenv({"DIRECTORY": root.as_posix()})
    root.mkdir(mode=0o700)
    if os.name == "nt":
        protect_windows(root)
    verify_private_root(root)
    prepare_tls(root / "tls", plan.mode)
    values = {
        "TACHYRON_OBSERVABILITY_CONFIG": (root / "observer.json").as_posix(),
        "TACHYRON_OBSERVABILITY_TOKEN": (root / "operator.token").as_posix(),
    }
    observer: dict[str, object] = {
        "mode": plan.mode,
        "state": "/state",
        "tls": "/tls",
        "listen": "0.0.0.0:5443",
        "operator_token_file": "/run/operator-token",
        "cassandra": ["db1", "db2", "db3"],
    }
    if image is None:
        workload = str(uuid4())
        values.update(
            TACHYRON_BATCH_ID=workload,
            TACHYRON_BATCH_INPUT=source.as_posix(),
            TACHYRON_BATCH_TLS=(root / "tls").as_posix(),
        )
        observer.update(batch_id=workload, dataset="/inputs")
    else:
        stream, broker = prepare_stream(root, image)
        values.update(stream)
        observer["broker"] = broker
    if plan.topology:
        topology = root / "topology"
        private_subdirectory(topology)
        values["TACHYRON_TOPOLOGY_DIR"] = topology.as_posix()
    write_private(root / "observer.json", json.dumps(observer).encode())
    write_private(root / "operator.token", secrets.token_urlsafe(32).encode("ascii"))
    payload = dotenv(values)
    write_private(root / ENV_FILE, payload)
    grant_container_reads(root, plan.mode, plan.topology)
    write_private(root / MANIFEST, json.dumps(manifest(plan, payload)).encode())


def verify_bundle(root: Path, plan: Selection) -> None:
    """Refuse incomplete or mismatched preparation before evaluating Compose."""
    root = private_root(root)
    verify_private_root(root)
    try:
        recorded = json.loads(file_bytes(root / MANIFEST, 4096))
        expected = manifest(plan, file_bytes(root / ENV_FILE))
    except (OSError, ValueError):
        raise ConfigError(
            "Private preparation is missing or incomplete. Preserve it for inspection."
        ) from None
    if recorded != expected:
        raise ConfigError(
            "Private preparation differs from the selected project, mode, overlays or interpolation file."
        )
    verify_key_identities(
        tuple(root / "tls" / role for role in ("coordinator", *WORKERS))
    )
