"""Verify exact staged candidates and render evidence-bound correction feedback."""

import hashlib
import json
import math
import re
from dataclasses import asdict, dataclass, field
from threading import Event
from typing import Literal

from ._diagnostics import _diagnose
from .preflight import SANDBOX_NAME, valid_sandbox_id
from .process import (
    Cancelled,
    CleanupCapture,
    CleanupReceipt,
    DeadlineExpired,
    _SingleUseAdmission,
    remaining,
)
from .runner import RunnerConfig
from .sandbox import IMAGE_DIGEST
from .task import TaskDefinition, VerificationCommand
from .verification import VerificationResult, canonical_mismatch_fact, verify

type ExecutionOutcome = Literal[
    "passed", "mismatch", "timeout", "cancelled", "operational_failure"
]
type VerificationOutcome = ExecutionOutcome | Literal["cleanup_failed"]
type CompletionEvidence = Literal[
    "passed", "mismatch", "watchdog", "exception", "invalid", "unsupported"
]

MAX_FEEDBACK_BYTES = 16 * 1024
_SHA256 = re.compile(r"[0-9a-f]{64}")
_PROTOCOL = "requirement-v2"
_PASSED = "requirement:passed\n"
_MISMATCH = "requirement:mismatch\n"
_COMPLETED = "requirement:completed\n"
_EXCEPTION = "requirement:exception\n"
_WATCHDOG = "requirement:watchdog\n"
_MISMATCH_EXIT = 10
_EXCEPTION_EXIT = 11
_WATCHDOG_EXIT = 124
_PYTHON = ("/usr/local/bin/python3", "-I", "-B", "-c")

# The targeted benchmark runs the watchdog before loading the candidate and
# requires a separate marker for each terminal verdict.
_PYTHON_PROBE = f"""
import os
import signal
import sys
import traceback

def watchdog(*_):
    os.write(1, {_WATCHDOG.encode()!r})
    os._exit({_WATCHDOG_EXIT})

def probe():
    sys.path.insert(0, os.getcwd())
    namespace = {{"__name__": "__main__"}}
    exec(compile(sys.argv[2], "<probe setup>", "exec", optimize=0), namespace)
    try:
        exec(compile(sys.argv[3], "<probe body>", "exec", optimize=0), namespace)
    except AssertionError as exc:
        trace = exc.__traceback__
        while trace.tb_next is not None:
            trace = trace.tb_next
        if trace.tb_frame.f_code.co_filename not in ("<probe setup>", "<probe body>"):
            raise
        return {_MISMATCH!r}, {_MISMATCH_EXIT}
    return {_PASSED!r}, 0

signal.signal(signal.SIGALRM, watchdog)
signal.alarm(int(sys.argv[1]))
try:
    verdict, code = probe()
except BaseException:
    signal.alarm(0)
    traceback.print_exc()
    sys.stdout.write({_EXCEPTION!r})
    raise SystemExit({_EXCEPTION_EXIT}) from None
else:
    signal.alarm(0)
    sys.stdout.write(verdict + {_COMPLETED!r})
    raise SystemExit(code)
"""


def python_requirement_command(
    body: str,
    *,
    setup: str = "",
    watchdog_seconds: int = 3,
    timeout_seconds: float = 20,
) -> VerificationCommand:
    """Build a trusted Python-kit probe for a requirement or canonical check."""
    if type(watchdog_seconds) is not int or not 1 <= watchdog_seconds <= 86400:
        raise ValueError("watchdog_seconds must be an integer from 1 to 86400")
    return VerificationCommand(
        (
            *_PYTHON,
            _PYTHON_PROBE,
            str(watchdog_seconds),
            setup,
            body,
        ),
        timeout_seconds=timeout_seconds,
    )


def _is_sha256(value: object) -> bool:
    return isinstance(value, str) and _SHA256.fullmatch(value) is not None


@dataclass(frozen=True)
class VerifierEnvironment:
    """Pinned guest image and effective preparation settings from the staging owner."""

    image_digest: str
    workdir: str
    setup_sha256: str

    def __post_init__(self) -> None:
        if not isinstance(self.image_digest, str) or not IMAGE_DIGEST.fullmatch(
            self.image_digest
        ):
            raise ValueError("verification requires a pinned sandbox image digest")
        if not _is_sha256(self.setup_sha256):
            raise ValueError("verification requires a SHA-256 of the environment setup")
        if (
            not isinstance(self.workdir, str)
            or len(self.workdir) > 1024
            or not self.workdir.startswith("/")
            or not self.workdir.isprintable()
            or len(self.workdir.encode("utf-8")) > 1024
        ):
            raise ValueError("invalid verification workdir")


type _VerifierBinding = tuple[str, str, str, VerifierEnvironment]


class _VerifierAdmission(_SingleUseAdmission[_VerifierBinding]):
    def __init__(self, binding: _VerifierBinding, cleanup: CleanupReceipt) -> None:
        super().__init__("verifier staging admission", binding)
        self._cleanup = cleanup

    def _check_receipt(self, cleanup: CleanupReceipt) -> None:
        if self._cleanup is not cleanup:
            raise ValueError("verifier staging admission does not match the receipt")


@dataclass(frozen=True)
class StagedVerifier:
    """A staged sandbox description and, when issued by staging, its admission."""

    sandbox: str
    sandbox_id: str
    artifact_sha256: str
    environment: VerifierEnvironment
    cleanup: CleanupReceipt
    _admission: _VerifierAdmission | None = field(
        default=None, repr=False, compare=False
    )

    def __post_init__(self) -> None:
        if (
            not isinstance(self.sandbox, str)
            or not SANDBOX_NAME.fullmatch(self.sandbox)
            or not valid_sandbox_id(self.sandbox_id)
        ):
            raise ValueError("verification requires a recorded sandbox identity")
        if not _is_sha256(self.artifact_sha256):
            raise ValueError("verification requires a SHA-256 artifact identity")
        if not isinstance(self.environment, VerifierEnvironment):
            raise TypeError("verification requires a validated verifier environment")
        if not isinstance(self.cleanup, CleanupReceipt):
            raise TypeError("verification requires a staging cleanup receipt")
        if self._admission is not None:
            self._admission._check_process()
            self._admission._check_binding(self._binding())
            self._admission._check_receipt(self.cleanup)

    def _binding(self) -> _VerifierBinding:
        return self.sandbox, self.sandbox_id, self.artifact_sha256, self.environment

    def _consume(self) -> None:
        admission = self._admission
        if admission is None:
            raise ValueError("verification requires trusted verifier staging admission")
        admission._claim(
            self._binding(), lambda: admission._check_receipt(self.cleanup)
        )

    def _revoke(self) -> None:
        if self._admission is not None:
            self._admission._revoke()


def _issue_staged_verifier(
    *,
    sandbox: str,
    sandbox_id: str,
    artifact_sha256: str,
    environment: VerifierEnvironment,
    cleanup: CleanupReceipt,
) -> StagedVerifier:
    """Call once at successful staging, after confirming the bytes and environment.

    The staging owner retains exclusive use of the fresh sandbox in this process.
    """
    staged = StagedVerifier(sandbox, sandbox_id, artifact_sha256, environment, cleanup)
    if not cleanup.complete or cleanup.sandbox_id != sandbox_id:
        raise ValueError("staging cleanup could not be confirmed")
    admission = _VerifierAdmission(staged._binding(), cleanup)
    return StagedVerifier(
        sandbox, sandbox_id, artifact_sha256, environment, cleanup, admission
    )


def verification_fingerprint(
    task: TaskDefinition, environment: VerifierEnvironment
) -> str:
    encoded = json.dumps(
        {
            "protocol": _PROTOCOL,
            "environment": asdict(environment),
            "canonical": [asdict(command) for command in task.verification_commands],
            "requirements": [asdict(requirement) for requirement in task.requirements],
        },
        sort_keys=True,
        separators=(",", ":"),
    ).encode("ascii")
    return hashlib.sha256(encoded).hexdigest()


@dataclass(frozen=True)
class VerificationEvidence:
    requirement_id: str | None
    canonical_check: int | None
    artifact_sha256: str
    verification_sha256: str
    status: VerificationOutcome
    execution_outcome: ExecutionOutcome
    operation: VerificationResult
    cleanup: CleanupReceipt | None
    completion: CompletionEvidence | None = None
    cancelled: bool = False
    verification_level: Literal["shared_sandbox"] = field(
        default="shared_sandbox", init=False
    )
    independently_verified: Literal[False] = field(default=False, init=False)


def _probe_completion(check: VerificationResult) -> CompletionEvidence:
    if (
        check.stdout_truncated is False
        and check.stderr_truncated is False
        and type(check.returncode) is int
        and check.stdout_matched is None
    ):
        completion = (check.status, check.returncode, check.stdout)
        if completion == ("passed", 0, _PASSED + _COMPLETED) and check.error is None:
            return "passed"
        if completion == ("mismatch", _MISMATCH_EXIT, _MISMATCH + _COMPLETED):
            return "mismatch"
        if completion == ("mismatch", _WATCHDOG_EXIT, _WATCHDOG):
            return "watchdog"
        if (
            check.status == "mismatch"
            and check.returncode == _EXCEPTION_EXIT
            and (check.stdout == _EXCEPTION or check.stdout.endswith("\n" + _EXCEPTION))
        ):
            return "exception"
    return "invalid"


def _canonical_completion(
    command: VerificationCommand, check: VerificationResult
) -> CompletionEvidence:
    code = check.returncode
    if type(code) is not int or not 0 <= code <= 255 or code in (125, 126, 127):
        return "invalid"
    if command.expected_stdout is None:
        if check.stdout_matched is not None:
            return "invalid"
    elif type(check.stdout_matched) is not bool or (
        check.stdout_truncated and check.stdout_matched
    ):
        return "invalid"
    expected = (
        "passed"
        if code in command.expected_exit_codes and check.stdout_matched is not False
        else "mismatch"
    )
    if check.status != expected or (expected == "passed" and check.error is not None):
        return "invalid"
    # Arbitrary commands retain their acceptance criteria, but only the trusted
    # wrapper can attest that a rejected canonical check completed functionally.
    if (
        len(command.argv) != 8
        or command.argv[:5] != (*_PYTHON, _PYTHON_PROBE)
        or command.expected_stdout is not None
        or 0 not in command.expected_exit_codes
        or any(
            code in command.expected_exit_codes
            for code in (_MISMATCH_EXIT, _EXCEPTION_EXIT, _WATCHDOG_EXIT)
        )
    ):
        return "unsupported"
    return _probe_completion(check)


class RequirementVerifier:
    """One sequential assessment of one artifact identity under one check plan."""

    def __init__(
        self,
        task: TaskDefinition,
        artifact_sha256: str,
        environment: VerifierEnvironment,
        *,
        execution_deadline: float,
        cancel: Event | None = None,
    ) -> None:
        if not isinstance(task, TaskDefinition) or not isinstance(
            environment, VerifierEnvironment
        ):
            raise TypeError("verification requires a validated task and environment")
        if not _is_sha256(artifact_sha256) or not math.isfinite(execution_deadline):
            raise ValueError(
                "verification requires an artifact SHA-256 and finite deadline"
            )
        self._task = task
        self._artifact_sha256 = artifact_sha256
        self._environment = environment
        self._verification_sha256 = verification_fingerprint(task, environment)
        self._deadline = execution_deadline
        self._cancel = cancel
        self._requirements = {
            req.requirement_id: req.command for req in task.requirements
        }
        self._used_sandboxes: set[str] = set()
        self._confirmed: dict[int | str, Literal["passed", "mismatch"] | None] = {}
        self._canonical_facts: dict[int, str] = {}
        self._blocked = False
        self._cancelled = False

    def verify_requirement(
        self, requirement_id: str, staged: StagedVerifier
    ) -> VerificationEvidence:
        if requirement_id not in self._requirements:
            raise ValueError("unknown requirement ID")
        return self._verify(requirement_id, self._requirements[requirement_id], staged)

    def verify_canonical(
        self, index: int, staged: StagedVerifier
    ) -> VerificationEvidence:
        """Run a canonical check selected by its one-based task index."""
        if type(index) is not int or not 1 <= index <= len(
            self._task.verification_commands
        ):
            raise ValueError("unknown canonical check index")
        return self._verify(index, self._task.verification_commands[index - 1], staged)

    def _verify(
        self, key: int | str, command: VerificationCommand, staged: StagedVerifier
    ) -> VerificationEvidence:
        with _diagnose(
            "verifier_admission", "consume staging admission", self._deadline
        ):
            if self._blocked:
                raise ValueError("prior verification boundary lacks complete cleanup")
            if self._cancelled:
                raise ValueError("prior verification boundary was cancelled")
            if key in self._confirmed or staged.sandbox_id in self._used_sandboxes:
                raise ValueError(
                    "verification checks and staged sandboxes are single-use per assessment"
                )
            staged._consume()
        self._used_sandboxes.add(staged.sandbox_id)
        self._blocked = True
        canonical = isinstance(key, int)
        receipt = None
        cleanup_failed = False
        if (
            not staged.cleanup.complete
            or staged.cleanup.sandbox_id != staged.sandbox_id
        ):
            receipt = staged.cleanup
            cleanup_failed = True
            check = VerificationResult(error="staging cleanup could not be confirmed")
        elif (
            staged.artifact_sha256 != self._artifact_sha256
            or staged.environment != self._environment
        ):
            check = VerificationResult(
                error="staged artifact or verification environment differs"
            )
        else:
            capture = CleanupCapture()
            check = verify(
                command,
                RunnerConfig(
                    sandbox=staged.sandbox,
                    workdir=staged.environment.workdir,
                    sandbox_id=staged.sandbox_id,
                ),
                execution_deadline=self._deadline,
                cancel=self._cancel,
                _cleanup=capture,
                _expected_image=self._environment.image_digest,
            )
            receipt = capture.receipt
            complete = (
                receipt is not None
                and receipt.complete
                and receipt.sandbox_id == staged.sandbox_id == check.sandbox_id
                and check.sandbox_stop == "succeeded"
                and check.cleanup_error is None
            )
            must_have_receipt = (
                receipt is not None
                or check.sandbox_stop != "not_requested"
                or check.returncode is not None
                or check.status in ("passed", "mismatch", "io_error", "client_error")
            )
            cleanup_failed = check.cleanup_error is not None or (
                must_have_receipt and not complete
            )
            self._blocked = not complete

        primary: ExecutionOutcome
        completion = None
        if check.status in ("cancelled", "timeout"):
            primary = check.status
        elif check.status not in ("passed", "mismatch"):
            primary = "operational_failure"
        else:
            completion = (
                _canonical_completion(command, check)
                if canonical
                else _probe_completion(check)
            )
            if completion in ("passed", "mismatch"):
                primary = completion
            elif completion == "watchdog":
                primary = "timeout"
            elif completion == "unsupported" and check.status == "passed":
                primary = "passed"
            else:
                primary = "operational_failure"
        status: VerificationOutcome = primary
        try:
            remaining(self._deadline, self._cancel)
        except (Cancelled, KeyboardInterrupt):
            status = "cancelled"
        except DeadlineExpired:
            if primary in ("passed", "mismatch"):
                status = "timeout"
        self._cancelled = status == "cancelled" or (
            receipt is not None and receipt.interrupted is True
        )
        if cleanup_failed:
            status = "cleanup_failed"
        elif self._cancelled:
            status = "cancelled"

        self._confirmed[key] = None
        if (
            status in ("passed", "mismatch")
            and check.stdout_truncated is False
            and check.stderr_truncated is False
        ):
            self._confirmed[key] = status
            if isinstance(key, int) and status == "mismatch":
                self._canonical_facts[key] = canonical_mismatch_fact(
                    key, command, check
                )

        return VerificationEvidence(
            requirement_id=key if isinstance(key, str) else None,
            canonical_check=key if isinstance(key, int) else None,
            artifact_sha256=self._artifact_sha256,
            verification_sha256=self._verification_sha256,
            status=status,
            execution_outcome=primary,
            operation=check,
            cleanup=receipt,
            completion=completion,
            cancelled=self._cancelled,
        )

    def correction_feedback(
        self, *, artifact_sha256: str, verification_sha256: str
    ) -> str | None:
        """Render feedback only from this assessment's complete current evidence."""
        if (
            artifact_sha256 != self._artifact_sha256
            or verification_sha256 != self._verification_sha256
            or self._blocked
            or self._cancelled
            or not self._task.requirements
            or not self._canonical_facts
            or len(self._confirmed)
            != len(self._task.verification_commands) + len(self._requirements)
            or None in self._confirmed.values()
        ):
            return None
        lines = [
            "Correct the implementation using these functional check facts.",
            *(self._canonical_facts[index] for index in sorted(self._canonical_facts)),
            *(
                f"{req.requirement_id} — {req.description} — {self._confirmed[req.requirement_id]}"
                for req in self._task.requirements
            ),
        ]
        feedback = "\n".join(lines)
        try:
            remaining(self._deadline, self._cancel)
        except (Cancelled, DeadlineExpired):
            return None
        return feedback if len(feedback.encode("utf-8")) <= MAX_FEEDBACK_BYTES else None
