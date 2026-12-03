"""Bounded infrastructure failure summaries for adaptive execution."""

import subprocess
import time
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass

from ._workers.lifecycle import PilotFailure
from .preflight import PreflightError
from .process import Cancelled, DeadlineExpired

_EXCEPTION_REASONS = (
    (DeadlineExpired, "operation deadline expired"),
    (subprocess.TimeoutExpired, "subprocess deadline expired"),
    (Cancelled, "cancellation requested"),
    (KeyboardInterrupt, "execution interrupted"),
    (PilotFailure, "required operational evidence was rejected"),
    (PreflightError, "sandbox preflight failed"),
    (subprocess.CalledProcessError, "subprocess exited unsuccessfully"),
    (subprocess.SubprocessError, "subprocess operation failed"),
    (OSError, "host operation failed"),
    (ValueError, "operation inputs or evidence were invalid"),
)
_INFRASTRUCTURE_ERRORS = tuple(category for category, _ in _EXCEPTION_REASONS)

# Only exact, fixed messages from runtime gates may refine the generic categories.
_SAFE_GATE_REASONS = frozenset(
    {
        "nonempty or unrecognized global credential inventory",
        "custom OpenCode kit shortcut",
        "unrecognized cached template inventory",
        "pinned offline image or built-in kit is absent from the local cache",
        "missing global network deny",
        "missing explicit offline sandbox deny-all",
        "unexpected offline verifier network allowance",
        "unexpected kit image",
        "unexpected built-in kit for offline verifier",
        "unexpected worker resources",
        "fresh verifier identity was not confirmed",
        "sandbox client cleanup could not be confirmed",
        "staged artifact and fixture digest does not match",
        "verifier lifecycle cleanup is unresolved",
        "verifier ownership or cleanup could not be confirmed",
        "verifier removal was not confirmed",
        "runtime settings staging failed",
        "configured launch admission is missing",
        *(
            f"bounded guest operation failed ({status})"
            for status in (
                "preflight_error",
                "launch_error",
                "io_error",
                "client_error",
                "passed",
                "mismatch",
            )
        ),
    }
)


@dataclass(frozen=True)
class InfrastructureFailure:
    phase: str
    operation: str
    category: str
    reason: str
    task_remaining_seconds: float
    operation_timeout_seconds: float | None = None


def _failure(
    phase: str,
    operation: str,
    category: str,
    reason: str,
    deadline: float,
    timeout_seconds: float | None = None,
) -> InfrastructureFailure:
    return InfrastructureFailure(
        phase,
        operation,
        category,
        reason,
        max(0.0, deadline - time.monotonic()),
        timeout_seconds,
    )


def _exception_failure(
    exc: BaseException,
    phase: str,
    operation: str,
    deadline: float,
    timeout_seconds: float | None = None,
) -> InfrastructureFailure:
    existing = getattr(exc, "_harness_infrastructure_failure", None)
    if isinstance(existing, InfrastructureFailure):
        return existing
    category, reason = next(
        (category.__name__, reason)
        for category, reason in _EXCEPTION_REASONS
        if isinstance(exc, category)
    )
    if isinstance(exc, PilotFailure) and phase == "journal_gate":
        reason = "lifecycle journal continuation blocked"
    elif isinstance(exc, PilotFailure) and len(exc.args) == 1:
        message = exc.args[0]
        if type(message) is str and message in _SAFE_GATE_REASONS:
            reason = message
    return _failure(phase, operation, category, reason, deadline, timeout_seconds)


@contextmanager
def _diagnose(
    phase: str,
    operation: str,
    deadline: float,
    timeout_seconds: float | None = None,
) -> Iterator[None]:
    try:
        yield
    except _INFRASTRUCTURE_ERRORS as exc:
        # Preserve the innermost phase without adding a lifecycle issue or
        # changing the exception type written to the journal.
        exc._harness_infrastructure_failure = _exception_failure(
            exc, phase, operation, deadline, timeout_seconds
        )
        raise
