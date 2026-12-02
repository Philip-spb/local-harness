"""Identity-bound evidence for the local sandbox lifecycle."""

import re
from collections.abc import Mapping

from .json_data import json_object
from .preflight import VERSION, PreflightError, valid_sandbox_id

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
