# Copyright (c) 2026 Hans Valerie
"""Validate host files selected by the supported Compose models."""

import json
import os
import re
import ssl
from hashlib import sha256
from pathlib import Path, PurePosixPath
from stat import S_ISREG
from typing import Any, cast
from uuid import UUID

Model = dict[str, Any]
ACCOUNT = re.compile(r"[a-z0-9][a-z0-9_-]{0,31}")
CONSUMER_MOUNT = "/run/consumer-password"
PRODUCER_FILE = Path("password")
CAPABILITY_MOUNT = "/run/operator-token"
# Match the byte limit in tachyron.distributed.runtime.Preview.from_file.
OBSERVER_CONFIG_MAX_BYTES = 16_384


class ConfigError(ValueError):
    """A fixed, public diagnostic for a private input."""


class ExpiredTLSError(ConfigError):
    """TLS chain verification rejected an expired certificate."""


def local_path(value: str) -> Path:
    """Require an absolute host path without Windows UNC or device syntax."""
    path = Path(value)
    if not path.is_absolute() or (os.name == "nt" and len(path.drive) != 2):
        raise ValueError
    return path


def disjoint_batch_dataset(source: Path, bundle: Path) -> Path:
    """Resolve the dataset and keep it outside the managed credential tree."""
    try:
        dataset = local_path(str(source.resolve(strict=True)))
        private = bundle.resolve()
    except RuntimeError:
        # Python 3.11 and 3.12 can report symlink loops as RuntimeError.
        raise ValueError from None
    if dataset.is_relative_to(private) or private.is_relative_to(dataset):
        raise ConfigError(
            "The batch dataset and private configuration directories must be disjoint."
        )
    return dataset


def file_bytes(path: Path, limit: int = 65536) -> bytes:
    """Read a small regular file without accepting device or pipe inputs."""
    if not S_ISREG(path.stat().st_mode):
        raise ValueError
    with path.open("rb") as stream:
        data = stream.read(limit + 1)
    if not 1 <= len(data) <= limit:
        raise ValueError
    return data


def bind(service: Model, target: str) -> Path:
    """Find the effective read-only bind source after Compose merges overlays."""
    for mount in service["volumes"]:
        if (
            mount["target"] == target
            and mount["type"] == "bind"
            and mount.get("read_only")
        ):
            return local_path(mount["source"])
    raise ValueError


def check_directory_mount(service: Model, target: str, variable: str) -> None:
    """Check the selected bind opens as a host directory without enumerating it."""
    try:
        with os.scandir(bind(service, target)):
            pass
    except (OSError, ValueError, KeyError):
        raise ConfigError(f"Check {variable} is a readable local directory.") from None


def member(root: Path, relative: Path) -> Path:
    """Keep host reads within a mounted tree and reject mount-incompatible links."""
    path = root / relative
    canonical = root.resolve(strict=True) / relative
    if path.resolve(strict=True) != canonical:
        raise ValueError
    return path


def tls_context(folder: Path, *, server: bool) -> tuple[ssl.SSLContext, str, bytes]:
    """Load the same file triplet as the worker CLI and calculate its leaf pin."""
    ca, cert, key = (
        member(folder, Path(name)) for name in ("ca.pem", "cert.pem", "key.pem")
    )
    ca_pem = file_bytes(ca).decode("ascii")
    end = "-----END CERTIFICATE-----"
    leaf = ssl.PEM_cert_to_DER_cert(
        file_bytes(cert).decode("ascii").partition(end)[0] + end
    )
    key_file_digest = sha256(file_bytes(key)).digest()
    protocol = ssl.PROTOCOL_TLS_SERVER if server else ssl.PROTOCOL_TLS_CLIENT
    context = ssl.SSLContext(protocol)
    context.verify_mode = ssl.CERT_REQUIRED
    context.hostname_checks_common_name = False
    context.load_verify_locations(cadata=ca_pem)
    context.load_cert_chain(cert, key, password=lambda: b"")
    return context, sha256(leaf).hexdigest(), key_file_digest


def verify_peer(server: ssl.SSLContext, client: ssl.SSLContext, hostname: str) -> None:
    """Verify both chains and the DNS SAN in memory, without a network listener."""
    to_server, to_client = ssl.MemoryBIO(), ssl.MemoryBIO()
    from_server, from_client = ssl.MemoryBIO(), ssl.MemoryBIO()
    peers = (
        (
            server.wrap_bio(to_server, from_server, server_side=True),
            from_server,
            to_client,
        ),
        (
            client.wrap_bio(to_client, from_client, server_hostname=hostname),
            from_client,
            to_server,
        ),
    )
    complete: set[int] = set()
    for _ in range(16):
        for index, (peer, outgoing, recipient) in enumerate(peers):
            if index in complete:
                continue
            try:
                peer.do_handshake()
            except ssl.SSLWantReadError:
                pass
            else:
                complete.add(index)
            if outgoing.pending:
                recipient.write(outgoing.read())
        if len(complete) == 2:
            return
    raise ValueError


def check_tls(services: Model, role: str) -> None:
    """Check that the two Compose worker identities match the server allowlist."""
    try:
        folder = bind(services[role], "/tls")
        server, server_pin, server_key_file = tls_context(folder, server=True)
        raw = json.loads(file_bytes(member(folder, Path("allow.json"))))
        if not isinstance(raw, dict):
            raise TypeError
        pins = cast("Model", raw)
        if (
            any(
                not 1 <= len(name) <= 128
                or not isinstance(pin, str)
                or not re.fullmatch(r"[0-9a-f]{64}", pin)
                for name, pin in pins.items()
            )
            or not len(set(pins.values())) == len(pins) <= 8
        ):
            raise ValueError
        leaves, key_files = {server_pin}, {server_key_file}
        for worker in ("worker1", "worker2"):
            client, pin, key_file = tls_context(
                bind(services[worker], "/tls"), server=False
            )
            if pins.get(worker) != pin or pin in leaves or key_file in key_files:
                raise ValueError
            verify_peer(server, client, role)
            leaves.add(pin)
            key_files.add(key_file)
    except (OSError, ValueError, TypeError, KeyError) as error:
        # OpenSSL X509_V_ERR_CERT_HAS_EXPIRED, independent of diagnostic text.
        failure = (
            ExpiredTLSError
            if isinstance(error, ssl.SSLCertVerificationError)
            and error.verify_code == 10
            else ConfigError
        )
        raise failure(
            "Check TLS files, key pairs, trusted chains, target SAN and distinct worker pins."
        ) from None


def batch_id(service: Model) -> UUID:
    """Read the stable ID from the base coordinator command."""
    try:
        command = service["command"]
        return UUID(command[command.index("--batch-id") + 1])
    except (KeyError, IndexError, TypeError, ValueError):
        raise ConfigError(
            "Set TACHYRON_BATCH_ID to the stable workload UUID."
        ) from None


def password(path: Path) -> bytes:
    """Check the broker loader's UTF-8 password contract without returning text."""
    secret = file_bytes(path, 1026).rstrip(b"\r\n")
    if not 1 <= len(secret) <= 1024 or b"\0" in secret:
        raise ValueError
    secret.decode("utf-8")
    return secret


def stream_passwords(services: Model, producer: Model) -> set[bytes]:
    """Check the private broker include and scoped password files on the host."""
    try:
        file_bytes(bind(services["broker"], "/etc/nats/authorization.conf"))
        operator = password(bind(services["stream-init"], "/run/operator-password"))
        consumer = password(bind(services["consumer"], CONSUMER_MOUNT))
        publisher = password(member(bind(producer, "/producer"), PRODUCER_FILE))
        passwords = {operator, consumer, publisher}
        if len(passwords) != 3:
            raise ValueError
    except (OSError, ValueError, KeyError):
        raise ConfigError(
            "Check TACHYRON_STREAM_AUTH and separate operator, consumer and producer password files."
        ) from None
    return passwords


def observer_broker(config: Model, observer: Model, producer: Model) -> None:
    """Check observer broker settings against the Compose mounts."""
    if (
        set(config)
        - {
            "server",
            "consumer_password",
            "producer",
            "producer_password",
            "outbox",
            "inputs",
        }
        or config.get("server", "nats://broker:4222") != "nats://broker:4222"
        or config["consumer_password"] != CONSUMER_MOUNT
        or config["producer_password"] != f"/producer/{PRODUCER_FILE.name}"
        or config["outbox"] != "/outbox"
        or not ACCOUNT.fullmatch(config["producer"])
        or config["producer"] in {"operator", "consumer"}
    ):
        raise ValueError
    producer_path = bind(observer, "/producer")
    raw = config["inputs"]
    if not isinstance(raw, dict):
        raise TypeError
    inputs = cast("Model", raw)
    if producer_path != bind(producer, "/producer") or len(inputs) > 32:
        raise ValueError
    for alias, value in inputs.items():
        relative = PurePosixPath(value).relative_to("/producer")
        if not ACCOUNT.fullmatch(alias) or ".." in relative.parts or "\\" in value:
            raise ValueError
        path = member(producer_path, Path(*relative.parts))
        if not S_ISREG(path.stat().st_mode):
            raise ValueError
        with path.open("rb"):
            pass


def observer_config(
    config: Model, mode: str, stable_id: UUID | None, fourth: bool
) -> None:
    """Check PreviewConfig fields that govern this Compose deployment."""
    nodes = config.get("cassandra")
    supported_nodes = (
        (["db1", "db2", "db3"], ["db1", "db2", "db3", "db4"])
        if fourth
        else (["db1", "db2", "db3"],)
    )
    if not isinstance(nodes, list):
        raise TypeError
    if (
        set(config)
        - {
            "mode",
            "state",
            "tls",
            "operator_token_file",
            "listen",
            "timeout",
            "cassandra",
            "prometheus",
            "dataset",
            "batch_id",
            "broker",
        }
        or config["mode"] != mode
        or config["state"] != "/state"
        or config["tls"] != "/tls"
        or config["operator_token_file"] != CAPABILITY_MOUNT
        or config.get("listen") != "0.0.0.0:5443"
        or sorted(cast("list[str]", nodes)) not in supported_nodes
        or type(config.get("timeout", 330)) is not int
        or not 1 <= config.get("timeout", 330) <= 3600
        or type(config.get("prometheus", False)) is not bool
    ):
        raise ValueError
    if mode == "batch":
        if (
            UUID(config["batch_id"]) != stable_id
            or config["dataset"] != "/inputs"
            or config.get("broker") is not None
        ):
            raise ValueError
    elif config.get("batch_id") is not None or config.get("dataset") is not None:
        raise ValueError


def check_observer(
    observer: Model,
    mode: str,
    stable_id: UUID | None,
    fourth: bool,
    passwords: set[bytes],
    producer: Model,
) -> None:
    """Check the mounted observer JSON and operator capability without using them."""
    try:
        token = file_bytes(bind(observer, CAPABILITY_MOUNT), 130).rstrip(b"\r\n")
        if (
            not 32 <= len(token) <= 128
            or any(not 33 <= byte <= 126 for byte in token)
            or token in passwords
        ):
            raise ValueError
    except (OSError, ValueError, KeyError):
        raise ConfigError(
            "Check TACHYRON_OBSERVABILITY_TOKEN for a separate 32-128 character printable ASCII token."
        ) from None
    try:
        raw = json.loads(
            file_bytes(
                bind(observer, "/run/distributed.json"), OBSERVER_CONFIG_MAX_BYTES
            )
        )
        if not isinstance(raw, dict):
            raise TypeError
        config = cast("Model", raw)
        observer_config(config, mode, stable_id, fourth)
        if mode == "stream":
            observer_broker(config["broker"], observer, producer)
    except (OSError, ValueError, KeyError, TypeError):
        raise ConfigError(
            "Check TACHYRON_OBSERVABILITY_CONFIG against the mode's Compose mounts, workload and private endpoints."
        ) from None
