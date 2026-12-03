"""Bounded artifact reader shared by guest tools and their host transports."""

import base64
import hashlib
import json
import os
import re
import stat
import sys
from collections.abc import Collection, Mapping
from contextlib import ExitStack

MAX_BYTES = 8192
MAX_READS = 24
MAX_FILES = 16
MAX_NAME = 128
MODULES = ("calculator.py", "inventory.py", "limiter.py")
BENCHMARK_NAMES = frozenset((*MODULES, "AGENTS.md", "smoke.py"))
DIRECTORIES = ("home", "agent", "workspace", "benchmark-case")


def encoded_size(size: int) -> int:
    return 4 * ((size + 2) // 3)


def digest(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def recovery_envelope(raw: bytes) -> str:
    return f"{digest(raw)}\n{base64.b64encode(raw).decode('ascii')}\n"


def artifact_set_digest(files: Mapping[str, bytes]) -> str:
    manifest = json.dumps(
        {name: digest(raw) for name, raw in files.items()},
        sort_keys=True,
        separators=(",", ":"),
    ).encode("ascii")
    return digest(manifest)


def valid_artifact_name(name: object) -> bool:
    return (
        isinstance(name, str)
        and len(name) <= MAX_NAME
        and re.fullmatch(r"[a-zA-Z0-9_][a-zA-Z0-9_.-]*", name) is not None
    )


def fingerprint(info: os.stat_result) -> tuple[int, ...]:
    return (
        info.st_dev,
        info.st_ino,
        info.st_mode,
        info.st_nlink,
        info.st_size,
        info.st_mtime_ns,
        info.st_ctime_ns,
    )


def snapshot_metadata(
    name: str, *, allowed_names: Collection[str] = BENCHMARK_NAMES
) -> tuple[bytes, os.stat_result]:
    if not valid_artifact_name(name) or name not in allowed_names:
        raise ValueError("unexpected artifact name")
    flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
    with ExitStack() as stack:
        directory = os.open("/", flags)
        stack.callback(os.close, directory)
        parents = []
        for component in DIRECTORIES:
            child = os.open(component, flags, dir_fd=directory)
            stack.callback(os.close, child)
            parents.append((directory, component, child, fingerprint(os.fstat(child))))
            directory = child
        fd = os.open(
            name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory
        )
        with os.fdopen(fd, "rb") as stream:
            before = os.fstat(stream.fileno())
            if (
                not stat.S_ISREG(before.st_mode)
                or before.st_nlink != 1
                or before.st_size > MAX_BYTES
            ):
                raise ValueError("artifact rejected")
            data = stream.read(MAX_BYTES + 1)
            after = os.fstat(stream.fileno())
            entry = os.stat(name, dir_fd=directory, follow_symlinks=False)
            if (
                len(data) != before.st_size
                or fingerprint(before) != fingerprint(after)
                or fingerprint(before) != fingerprint(entry)
            ):
                raise ValueError("artifact changed during read")
        for parent, component, child, expected in reversed(parents):
            entry = os.stat(component, dir_fd=parent, follow_symlinks=False)
            if expected != fingerprint(entry) or expected != fingerprint(
                os.fstat(child)
            ):
                raise ValueError("artifact directory changed during read")
        return data, before


def snapshot(module: str, *, allowed_names: Collection[str] = BENCHMARK_NAMES) -> bytes:
    return snapshot_metadata(module, allowed_names=allowed_names)[0]


def stream_checkpoints(module: str) -> None:
    output = sys.stdout.buffer
    output.write(b"R" + base64.b64encode(snapshot(module)) + b"\n")
    for _ in range(MAX_READS):
        request = sys.stdin.buffer.read(1)
        if not request:
            break
        if request != b"S":
            raise ValueError("invalid checkpoint request")
        try:
            data = snapshot(module)
        except (OSError, ValueError):
            output.write(b"X\n")
        else:
            output.write(b"D" + base64.b64encode(data) + b"\n")
    else:
        if sys.stdin.buffer.read(1):
            raise ValueError("too many checkpoint requests")
    output.write(b"Q\n")


def decode_artifact(encoded: str | bytes) -> bytes:
    if len(encoded) > encoded_size(MAX_BYTES):
        raise ValueError("artifact envelope exceeds its limit")
    raw = base64.b64decode(encoded, validate=True)
    if len(raw) > MAX_BYTES or base64.b64encode(raw) != (
        encoded.encode("ascii") if isinstance(encoded, str) else encoded
    ):
        raise ValueError("invalid artifact envelope")
    return raw
