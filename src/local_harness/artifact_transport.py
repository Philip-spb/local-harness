"""Argument transport for bounded exact-byte guest artifacts."""

import base64
import json
from collections.abc import Mapping

from ._workers.artifacts import MAX_BYTES as MAX_ARTIFACT_BYTES


def argument_chunks(payload: str) -> tuple[str, ...]:
    return tuple(
        payload[start : start + 4096] for start in range(0, len(payload), 4096)
    )


def artifact_arguments(
    files: Mapping[str, bytes], *, allowed_names: frozenset[str]
) -> tuple[str, ...]:
    if not files.keys() <= allowed_names:
        raise ValueError("unexpected staged artifact")
    if any(len(raw) > MAX_ARTIFACT_BYTES for raw in files.values()):
        raise ValueError("staged artifact exceeds the size limit")
    return argument_chunks(
        json.dumps(
            {
                name: base64.b64encode(raw).decode("ascii")
                for name, raw in files.items()
            },
            separators=(",", ":"),
        )
    )
