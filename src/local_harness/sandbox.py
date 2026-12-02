"""Identity-bound evidence for the local sandbox lifecycle."""

import re
import subprocess
from collections.abc import Mapping
from typing import cast

from . import preflight
from .json_data import json_object
from .preflight import VERSION, PreflightError, valid_sandbox_id
from .process import CleanupReceipt, cleanup_detail, remaining, stop_and_reap

IMAGE_DIGEST = re.compile(r"sha256:[0-9a-f]{64}")


class SandboxIdentityError(PreflightError):
    """The inspection did not establish the expected sandbox identity or state."""


def _matches_identity(report: Mapping[str, object], expected_id: str | None) -> bool:
    return valid_sandbox_id(expected_id) and report.get("id") == expected_id


def _valid_image_digest(value: object) -> bool:
    return isinstance(value, str) and IMAGE_DIGEST.fullmatch(value) is not None


def parse_identity_report(raw: bytes, name: str, expected_id: str) -> dict[str, object]:
    """Parse lifecycle evidence after the caller matches the daemon inventory."""
    report = json_object(raw)
    sessions = report.get("sessions")
    image = report.get("image_digest")
    if not (
        report.get("name") == name
        and _matches_identity(report, expected_id)
        and report.get("daemon_version") == VERSION
        and report.get("state") in ("running", "stopped")
        and type(sessions) is int
        and sessions >= 0
        and _valid_image_digest(image)
    ):
        raise SandboxIdentityError("sandbox identity or state could not be confirmed")
    return report


def sandbox_stop_confirmed(
    report: Mapping[str, object],
    expected_id: str | None,
    *,
    expected_image: str | None = None,
) -> bool:
    """Confirm daemon termination from a fresh, identity-bound inspection.

    The caller must retain exclusive use across inventory, inspection and any
    name-based stop. Replacement can still race those operations. Local client
    reap and reader cleanup require separate evidence.
    """
    sessions = report.get("sessions")
    if not (
        _matches_identity(report, expected_id)
        and report.get("state") == "stopped"
        and type(sessions) is int
        and sessions == 0
    ):
        return False
    if expected_image is None:
        return True
    image = report.get("image_digest")
    return (
        _valid_image_digest(expected_image)
        and _valid_image_digest(image)
        and image == expected_image
    )


def stop_execution(
    proc: subprocess.Popen[bytes],
    name: str,
    sandbox_id: str | None,
    env: dict[str, str],
    *,
    deadline: float | None = None,
) -> CleanupReceipt:
    """Stop an exclusively held sandbox and independently reap the exec client.

    Emergency work uses its own deadline and continues after execution is cancelled.
    A replacement can still race the name-based stop after identity inspection.
    The operation owner closes its readers before publishing the receipt.
    """
    expected_image = None

    def inspect(inspection_deadline: float) -> dict[str, object]:
        if not valid_sandbox_id(sandbox_id):
            raise SandboxIdentityError("sandbox identity was not recorded")
        preflight.check_sandbox_identity(name, sandbox_id, inspection_deadline, env)
        raw = preflight._read_cli(
            ["inspect", name, "--format", "json"], inspection_deadline, None, env
        )
        return parse_identity_report(raw, name, sandbox_id)

    def check_identity(inspection_deadline: float) -> None:
        nonlocal expected_image
        if deadline is not None:
            expected_image = cast(str, inspect(inspection_deadline)["image_digest"])
        else:
            preflight.check_sandbox_identity(name, sandbox_id, inspection_deadline, env)

    receipt = stop_and_reap(
        proc, name, sandbox_id, env, check_identity, deadline=deadline
    )
    if deadline is not None and receipt.identity_confirmed_before_stop:
        try:
            remaining(deadline, None)
            report = inspect(deadline)
            confirmed = sandbox_stop_confirmed(
                report, sandbox_id, expected_image=expected_image
            )
            remaining(deadline, None)
        except (Exception, KeyboardInterrupt) as exc:  # noqa: BLE001
            receipt.errors.append(f"sandbox stop inspection: {cleanup_detail(exc)}")
        else:
            receipt.stopped_confirmed = report["state"] == "stopped"
            receipt.zero_sessions_confirmed = report["sessions"] == 0
            receipt.termination_confirmed = confirmed
            if not confirmed:
                receipt.errors.append("sandbox stop not confirmed")
    return receipt
