"""Recover a stopped agent's files and own a fresh verifier for one check."""

import math
import time
from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass, field
from threading import Event
from types import MappingProxyType

from ._diagnostics import _diagnose
from ._workers import sandbox
from ._workers.artifacts import (
    DIRECTORIES,
    MAX_BYTES,
    MAX_FILES,
    MAX_NAME,
    artifact_set_digest,
    digest,
    valid_artifact_name,
)
from ._workers.lifecycle import (
    ACTIVE,
    RUNTIME_VERIFIER_OPERATION,
    Operation,
    note_issue,
    operation,
    require,
)
from ._workers.transport import (
    ARTIFACT_CAPTURE,
    RECOVER_SET,
    STAGE_CHECKED,
    unpack_recovered_set,
)
from .artifact_transport import artifact_arguments
from .preflight import SANDBOX_NAME, VERSION, valid_sandbox_id
from .process import (
    _CLEANUP_TIMEOUT_SECONDS,
    Cancelled,
    CleanupCapture,
    CleanupReceipt,
    DeadlineExpired,
    remaining,
)
from .requirements import (
    RequirementVerifier,
    StagedVerifier,
    VerificationEvidence,
    VerifierEnvironment,
    _issue_staged_verifier,
)
from .runner import RunnerConfig, RunResult
from .sandbox import IMAGE_DIGEST, sandbox_stop_confirmed
from .task import VerificationCommand
from .verification import VerificationResult, verify

_CASE = "/" + "/".join(DIRECTORIES)
_WORKSPACE = _CASE.rsplit("/", 1)[0]
_PYTHON = ("/usr/local/bin/python3", "-I", "-B", "-c")


def _validate_paths(paths: frozenset[str]) -> None:
    if (
        not isinstance(paths, frozenset)
        or len(paths) > MAX_FILES
        or not all(valid_artifact_name(path) for path in paths)
    ):
        raise ValueError("invalid or excessive artifact paths")


def _freeze_files(files: Mapping[str, bytes]) -> Mapping[str, bytes]:
    if len(files) > MAX_FILES:
        raise ValueError("too many artifact files")
    copied = dict(files)
    _validate_paths(frozenset(copied))
    if any(type(raw) is not bytes or len(raw) > MAX_BYTES for raw in copied.values()):
        raise ValueError("invalid or oversized artifact bytes")
    return MappingProxyType(copied)


@dataclass(frozen=True)
class ArtifactSnapshot:
    files: Mapping[str, bytes]
    sha256: str = field(init=False)

    def __post_init__(self) -> None:
        files = _freeze_files(self.files)
        if not files:
            raise ValueError("artifact snapshot must contain at least one file")
        object.__setattr__(self, "files", files)
        object.__setattr__(self, "sha256", artifact_set_digest(files))


@dataclass(frozen=True)
class VerifierSetup:
    """Trusted fixtures and the effective environment of the pinned offline worker."""

    fixtures: Mapping[str, bytes]
    image_digest: str = sandbox.IMAGE
    environment: VerifierEnvironment = field(init=False)

    def __post_init__(self) -> None:
        if not isinstance(self.image_digest, str) or not IMAGE_DIGEST.fullmatch(
            self.image_digest
        ):
            raise ValueError("verifier image requires a full sha256 digest")
        fixtures = _freeze_files(self.fixtures)
        object.__setattr__(self, "fixtures", fixtures)
        setup = (
            VERSION,
            f"{sandbox.TEMPLATE_REPO}@{self.image_digest}",
            sandbox.BUILTIN_KIT,
            "network=deny-all",
            _CASE,
            digest(STAGE_CHECKED.encode()),
            artifact_set_digest(fixtures),
        )
        object.__setattr__(
            self,
            "environment",
            VerifierEnvironment(
                self.image_digest, _CASE, digest("\n".join(setup).encode())
            ),
        )


def _record_cleanup(
    sandbox_id: str,
    result: VerificationResult | RunResult,
    receipt: CleanupReceipt | None,
) -> bool:
    status = (
        result.status
        if isinstance(result, VerificationResult)
        else result.termination_reason
    )
    complete = (
        receipt is not None
        and receipt.complete
        and receipt.sandbox_id == sandbox_id == result.sandbox_id
        and result.sandbox_stop == "succeeded"
        and result.cleanup_error is None
        and type(result.returncode) is int
    )
    unstarted = (
        receipt is None
        and status
        in (
            "preflight_error",
            "launch_error",
            "timeout",
            "cancelled",
            "budget_unavailable",
        )
        and result.returncode is None
        and result.sandbox_stop == "not_requested"
        and result.cleanup_error is None
    )
    if not (complete or unstarted):
        detail = result.cleanup_error or "; ".join(receipt.errors if receipt else ())
        note_issue(f"strict sandbox client cleanup unconfirmed: {detail or status}")
    return complete


def _strict_guest(
    config: RunnerConfig,
    command: VerificationCommand,
    sandbox_id: str,
    image: str,
    deadline: float,
    cancel: Event | None,
    *,
    capture_limit: int,
    capture: CleanupCapture | None = None,
) -> tuple[VerificationResult, CleanupReceipt]:
    if capture is None:
        capture = CleanupCapture()
    try:
        check = verify(
            command,
            config,
            execution_deadline=deadline,
            cancel=cancel,
            capture_limit=capture_limit,
            _cleanup=capture,
            _expected_image=image,
        )
    except BaseException:
        note_issue("strict sandbox client did not return cleanup evidence")
        raise
    receipt = capture.receipt
    complete = _record_cleanup(sandbox_id, check, receipt)
    if check.status == "cancelled" or (receipt is not None and receipt.interrupted):
        raise Cancelled
    remaining(deadline, cancel)
    if check.status == "timeout":
        raise DeadlineExpired
    require(complete, "sandbox client cleanup could not be confirmed")
    if command.expected_stdout is not None and check.returncode == 0:
        require(
            check.stdout == command.expected_stdout and check.stdout_matched is True,
            "staged artifact and fixture digest does not match",
        )
    require(
        check.status == "passed"
        and check.returncode == 0
        and not check.stdout_truncated
        and not check.stderr_truncated,
        f"bounded guest operation failed ({check.status})",
    )
    assert receipt is not None
    return check, receipt


def _stage_command(files: Mapping[str, bytes]) -> VerificationCommand:
    files = _freeze_files(files)
    return VerificationCommand(
        (
            *_PYTHON,
            STAGE_CHECKED,
            "",
            *artifact_arguments(files, allowed_names=frozenset(files)),
        ),
        expected_stdout=artifact_set_digest(files) + "\n",
    )


def _stage_artifacts(
    config: RunnerConfig,
    command: VerificationCommand,
    image: str,
    deadline: float,
    cancel: Event | None,
    *,
    capture: CleanupCapture | None = None,
) -> CleanupReceipt:
    assert config.sandbox_id is not None
    _, receipt = _strict_guest(
        config,
        command,
        config.sandbox_id,
        image,
        deadline,
        cancel,
        capture_limit=MAX_BYTES,
        capture=capture,
    )
    return receipt


def recover_artifacts(
    worker: str,
    agent: RunResult,
    cleanup: CleanupReceipt,
    *,
    paths: frozenset[str],
    image_digest: str,
    execution_deadline: float,
    cancel: Event | None = None,
    _operations: list[Operation] | None = None,
    _cleanup: CleanupCapture | None = None,
) -> ArtifactSnapshot:
    """Read the exact allowlisted files after confirmed, uninterrupted agent cleanup.

    The caller selects an eligible agent outcome, supplies the recorded worker
    name and image, and holds exclusive use throughout. Files are relative to
    the existing benchmark-case directory, and every requested file is required.
    """
    _validate_paths(paths)
    if not paths or not math.isfinite(execution_deadline):
        raise ValueError("recovery requires artifact paths and a finite deadline")
    if not SANDBOX_NAME.fullmatch(worker) or not IMAGE_DIGEST.fullmatch(image_digest):
        raise ValueError("recovery requires a recorded worker name and image digest")
    sandbox_id = agent.sandbox_id
    require(
        valid_sandbox_id(sandbox_id)
        and isinstance(cleanup, CleanupReceipt)
        and cleanup.complete
        and cleanup.sandbox_id == sandbox_id
        and agent.termination_reason != "cancelled"
        and type(agent.returncode) is int
        and agent.sandbox_stop == "succeeded"
        and agent.cleanup_error is None,
        "agent lifecycle evidence is incomplete or interrupted",
    )
    assert sandbox_id is not None
    remaining(execution_deadline, cancel)
    names = tuple(sorted(paths))
    config = RunnerConfig(sandbox=worker, sandbox_id=sandbox_id, workdir=_WORKSPACE)
    command = VerificationCommand((*_PYTHON, RECOVER_SET, *names))
    workers = {
        worker: {
            "sandbox_id": sandbox_id,
            "expected_image": image_digest,
            "final_state": "stopped",
        }
    }
    with operation("runtime artifact recovery", evidence=_operations):
        sandbox.check_daemon(execution_deadline, cancel)
        report = sandbox.inspect_identity(
            execution_deadline, worker, sandbox_id, cancel=cancel
        )
        require(
            sandbox_stop_confirmed(report, sandbox_id, expected_image=image_digest),
            "agent sandbox stop was not confirmed before recovery",
        )
        with sandbox.stop_after(worker, workers):
            check, _ = _strict_guest(
                config,
                command,
                sandbox_id,
                image_digest,
                execution_deadline,
                cancel,
                capture_limit=len(names) * (MAX_NAME + 1 + ARTIFACT_CAPTURE),
                capture=_cleanup,
            )
            snapshot = ArtifactSnapshot(unpack_recovered_set(check.stdout, names))
    remaining(execution_deadline, cancel)
    return snapshot


class _PreparedVerifier:
    """A scoped handoff to the strict canonical or requirement interface."""

    def __init__(
        self,
        staged: StagedVerifier,
        owner: Operation,
        deadline: float,
        cancel: Event | None,
    ) -> None:
        self._staged = staged
        self._owner = owner
        self._deadline = deadline
        self._cancel = cancel

    def verify_canonical(
        self, assessment: RequirementVerifier, index: int
    ) -> VerificationEvidence:
        return self._verify(
            assessment, lambda staged: assessment.verify_canonical(index, staged)
        )

    def verify_requirement(
        self, assessment: RequirementVerifier, requirement_id: str
    ) -> VerificationEvidence:
        return self._verify(
            assessment,
            lambda staged: assessment.verify_requirement(requirement_id, staged),
        )

    def _verify(
        self,
        assessment: RequirementVerifier,
        check: Callable[[StagedVerifier], VerificationEvidence],
    ) -> VerificationEvidence:
        with _diagnose(
            "verifier_admission", "validate verifier handoff", self._deadline
        ):
            require(
                ACTIVE.get() is self._owner and not self._owner.issues,
                "verifier ownership or cleanup could not be confirmed",
            )
            if (assessment._deadline, assessment._cancel) != (
                self._deadline,
                self._cancel,
            ):
                raise ValueError(
                    "verification must share the provisioning deadline and cancellation"
                )
        admission = self._staged._admission
        assert admission is not None
        previously_used = admission._used
        try:
            result = check(self._staged)
        except BaseException as exc:
            if not isinstance(exc, ValueError) or (
                not previously_used and admission._used
            ):
                note_issue("verification did not return cleanup evidence")
            raise
        _record_cleanup(self._staged.sandbox_id, result.operation, result.cleanup)
        return result


def _dispose(
    worker: str, workers: dict[str, dict], primary: BaseException | None
) -> None:
    """Stop, remove, and confirm absence of an exclusively owned fresh verifier."""
    try:
        sandbox.stop(worker, workers)
        deadline = time.monotonic() + _CLEANUP_TIMEOUT_SECONDS
        sandbox.sbx(deadline, "rm", "--force", worker, cancel=None)
        require(
            sandbox.inventory_id(
                deadline, worker, None, expected_id=workers[worker]["sandbox_id"]
            )
            is None,
            "verifier removal was not confirmed",
        )
        workers[worker]["final_state"] = "removed"
    except BaseException as exc:
        workers[worker]["cleanup_unresolved"] = True
        message = f"verifier disposal: {exc or type(exc).__name__}"[:512]
        note_issue(message)
        if primary is None:
            raise
        primary.add_note(message)


@contextmanager
def provision_verifier(
    snapshot: ArtifactSnapshot,
    setup: VerifierSetup,
    *,
    execution_deadline: float,
    cancel: Event | None = None,
    _operations: list[Operation] | None = None,
) -> Iterator[_PreparedVerifier]:
    """Own a pinned offline worker from creation through one check and removal.

    Consume the handoff within this scope in the staging process. The journal
    stays locked through disposal and blocks later work on unresolved cleanup.
    """
    if not math.isfinite(execution_deadline):
        raise ValueError("provisioning requires a finite deadline")
    if snapshot.files.keys() & setup.fixtures.keys():
        raise ValueError("trusted fixtures overlap recovered artifact paths")
    with _diagnose(
        "verifier_staging", "prepare artifact transport", execution_deadline
    ):
        command = _stage_command({**snapshot.files, **setup.fixtures})
    with _diagnose(
        "verifier_provisioning", "enter offline verifier scope", execution_deadline
    ):
        remaining(execution_deadline, cancel)
    workers: dict[str, dict] = {}
    with (
        _diagnose("verifier_lifecycle", "journal offline verifier", execution_deadline),
        operation(
            RUNTIME_VERIFIER_OPERATION,
            worker_completion="removed",
            evidence=_operations,
        ),
    ):
        primary = None
        try:
            with _diagnose(
                "verifier_provisioning", "provision offline worker", execution_deadline
            ):
                worker = sandbox.provision(
                    execution_deadline,
                    workers,
                    "verify",
                    False,
                    image_digest=setup.image_digest,
                    cancel=cancel,
                )
                sandbox_id = workers[worker]["sandbox_id"]
                require(
                    valid_sandbox_id(sandbox_id)
                    and workers[worker].get("created") is True,
                    "fresh verifier identity was not confirmed",
                )
            with _diagnose(
                "verifier_staging",
                "stage files and validate digest",
                execution_deadline,
                command.timeout_seconds,
            ):
                cleanup = _stage_artifacts(
                    RunnerConfig(
                        sandbox=worker, sandbox_id=sandbox_id, workdir=_WORKSPACE
                    ),
                    command,
                    setup.environment.image_digest,
                    execution_deadline,
                    cancel,
                )
            with _diagnose(
                "verifier_admission", "issue staging admission", execution_deadline
            ):
                remaining(execution_deadline, cancel)
                owner = ACTIVE.get()
                assert owner is not None
                require(not owner.issues, "verifier lifecycle cleanup is unresolved")
                staged = _issue_staged_verifier(
                    sandbox=worker,
                    sandbox_id=sandbox_id,
                    artifact_sha256=snapshot.sha256,
                    environment=setup.environment,
                    cleanup=cleanup,
                )
            try:
                yield _PreparedVerifier(staged, owner, execution_deadline, cancel)
            finally:
                staged._revoke()
        except BaseException as exc:
            primary = exc
            raise
        finally:
            for worker, state in workers.items():
                if state.get("created") is True and not state.get(
                    "creation_unconfirmed"
                ):
                    with _diagnose(
                        "verifier_cleanup", "remove offline worker", execution_deadline
                    ):
                        _dispose(worker, workers, primary)
