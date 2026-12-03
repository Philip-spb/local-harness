"""Sequential agent execution with functional checks in the shared sandbox."""

import signal
import time
from collections.abc import Mapping
from contextlib import ExitStack
from dataclasses import dataclass, field, fields, replace
from threading import Event
from typing import Literal

from ._diagnostics import (
    _INFRASTRUCTURE_ERRORS,
    InfrastructureFailure,
    _diagnose,
    _exception_failure,
    _failure,
)
from ._workers import sandbox
from ._workers.artifacts import MAX_FILES
from ._workers.lifecycle import (
    Operation,
    note_issue,
    operation,
    require,
    workers_complete,
)
from ._workers.output import benchmark_lock
from .artifact_runtime import (
    _CASE,
    _WORKSPACE,
    ArtifactSnapshot,
    VerifierSetup,
    _freeze_files,
    _record_cleanup,
    _stage_artifacts,
    _stage_command,
    _validate_paths,
    provision_verifier,
    recover_artifacts,
)
from .budget import (
    GENERATION_METRIC,
    BudgetLimits,
    BudgetUsage,
    ExhaustedBudget,
    UnavailableBudget,
    exhausted_budget,
)
from .events import TokenUsage, ToolCall
from .preflight import SANDBOX_NAME, valid_sandbox_id
from .process import (
    Cancelled,
    CleanupCapture,
    CleanupReceipt,
    DeadlineExpired,
    remaining,
)
from .requirements import (
    RequirementVerifier,
    VerificationEvidence,
    verification_fingerprint,
)
from .runner import RunnerConfig, RunResult, run
from .runtime_settings import RuntimeSettings, run_configured, stage_runtime_settings
from .sandbox import IMAGE_DIGEST, sandbox_stop_confirmed
from .task import TaskDefinition, VerificationCommand
from .verification import VerificationResult, canonical_mismatch_fact, verify

MAX_HISTORY_BYTES = 128 * 1024
MAX_HISTORY_TOOL_CALLS = 256
_DEFAULT_ADAPTIVE_SETTINGS = RuntimeSettings()

type TaskStatus = Literal[
    "functional_checks_passed",
    "attempts_exhausted",
    "budget_exhausted",
    "budget_unavailable",
    "agent_failed",
    "verification_error",
    "timeout",
    "cancelled",
    "cleanup_failed",
]
type AdaptiveStatus = (
    TaskStatus
    | Literal[
        "recovered_artifacts_passed",
        "admission_failed",
        "staging_failed",
        "recovery_failed",
    ]
)


@dataclass(frozen=True)
class AdaptiveWorker:
    """A fresh stopped agent sandbox, held exclusively by the caller."""

    name: str
    sandbox_id: str
    image_digest: str = sandbox.IMAGE

    def __post_init__(self) -> None:
        if (
            not isinstance(self.name, str)
            or not SANDBOX_NAME.fullmatch(self.name)
            or not valid_sandbox_id(self.sandbox_id)
            or not isinstance(self.image_digest, str)
            or not IMAGE_DIGEST.fullmatch(self.image_digest)
        ):
            raise ValueError(
                "adaptive workers require a recorded name, ID and image digest"
            )


@dataclass
class AdaptiveAttempt:
    worker: AdaptiveWorker
    agent: RunResult | None = None
    agent_cleanup: CleanupReceipt | None = None
    starter_cleanup: CleanupReceipt | None = None
    settings_staging: VerificationResult | None = None
    settings_cleanup: CleanupReceipt | None = None
    recovery_cleanup: CleanupReceipt | None = None
    artifact_sha256: str | None = None
    canonical: list[VerificationEvidence] = field(default_factory=list)
    requirements: list[VerificationEvidence] = field(default_factory=list)


@dataclass(frozen=True)
class AdaptiveLifecycle:
    operation: str
    journal_id: str
    worker_completion: Literal["stopped", "removed"]
    workers: dict[str, dict]
    issues: tuple[str, ...]
    resolved: bool


@dataclass
class AdaptiveResult:
    task_id: str
    budgets: BudgetLimits
    status: AdaptiveStatus = "admission_failed"
    attempts: list[AdaptiveAttempt] = field(default_factory=list)
    accepted_artifacts: ArtifactSnapshot | None = None
    tokens: TokenUsage = field(default_factory=TokenUsage)
    observed_tokens: TokenUsage = field(default_factory=TokenUsage)
    budget_usage: BudgetUsage = field(default_factory=BudgetUsage)
    usage_partial: bool = False
    exhausted_budget: ExhaustedBudget | None = None
    unavailable_budget: UnavailableBudget | None = None
    lifecycle: tuple[AdaptiveLifecycle, ...] = ()
    primary_status: AdaptiveStatus | None = None
    cancelled: bool = False
    duration_seconds: float = 0.0
    history_truncated: bool = False
    error: str | None = None
    failure: InfrastructureFailure | None = field(default=None, kw_only=True)
    correction_blocked: str | None = None
    verification_level: Literal["shared_sandbox"] = field(
        default="shared_sandbox", init=False
    )
    independently_verified: Literal[False] = field(default=False, init=False)

    @property
    def recovery_occurred(self) -> bool:
        return any(attempt.artifact_sha256 is not None for attempt in self.attempts)

    @property
    def correction_occurred(self) -> bool:
        if len(self.attempts) != 2:
            return False
        attempt = self.attempts[1]
        return attempt.agent_cleanup is not None or (
            attempt.agent is not None and attempt.agent.returncode is not None
        )

    @property
    def artifact_sha256(self) -> str | None:
        return self.attempts[-1].artifact_sha256 if self.attempts else None


@dataclass
class AttemptResult:
    number: int
    agent: RunResult
    verification: list[VerificationResult] = field(default_factory=list)


@dataclass
class TaskResult:
    task_id: str
    status: TaskStatus = "attempts_exhausted"
    functional_checks_passed: bool = False
    verification_level: Literal["shared_sandbox"] = field(
        default="shared_sandbox", init=False
    )
    independently_verified: Literal[False] = field(default=False, init=False)
    attempts: list[AttemptResult] = field(default_factory=list)
    session_ids: list[str] = field(default_factory=list)
    tokens: TokenUsage = field(default_factory=TokenUsage)
    observed_tokens: TokenUsage = field(default_factory=TokenUsage)
    duration_seconds: float = 0.0
    history_truncated: bool = False
    error: str | None = None
    budgets: BudgetLimits = field(default_factory=BudgetLimits)
    budget_usage: BudgetUsage = field(default_factory=BudgetUsage)
    exhausted_budget: ExhaustedBudget | None = None
    unavailable_budget: UnavailableBudget | None = None


@dataclass
class _HistoryBudget:
    bytes_left: int = MAX_HISTORY_BYTES
    tools_left: int = MAX_HISTORY_TOOL_CALLS

    def text(self, value: str, *, tail: bool = False) -> tuple[str, bool]:
        data = value.encode("utf-8", errors="surrogatepass")
        if len(data) <= self.bytes_left:
            self.bytes_left -= len(data)
            return value, False
        # The input field is already bounded by the runner or verifier.
        size = self.bytes_left
        self.bytes_left = 0
        if not size:
            return "", True
        part = data[-size:] if tail else data[:size]
        return part.decode("utf-8", errors="ignore"), True

    def agent(self, agent: RunResult) -> bool:
        agent.stderr_tail, stderr_cut = self.text(agent.stderr_tail, tail=True)
        agent.stderr_truncated |= stderr_cut
        events = agent.events
        events.text_tail, text_cut = self.text(events.text_tail, tail=True)
        events.text_truncated |= text_cut
        retained: list[ToolCall] = []
        for tool in events.tool_calls:
            size = sum(
                len(value.encode("utf-8", errors="surrogatepass"))
                for value in (tool.name, tool.call_id, tool.status)
                if value is not None
            )
            if not self.tools_left or size > self.bytes_left:
                break
            self.bytes_left -= size
            self.tools_left -= 1
            retained.append(tool)
        events.omitted_tool_calls += len(events.tool_calls) - len(retained)
        events.tool_calls = retained
        return (
            agent.stderr_truncated
            or events.text_truncated
            or bool(events.omitted_tool_calls)
        )

    def check(self, check: VerificationResult) -> bool:
        check.stdout, stdout_cut = self.text(check.stdout)
        check.stderr, stderr_cut = self.text(check.stderr)
        check.stdout_truncated |= stdout_cut
        check.stderr_truncated |= stderr_cut
        return check.stdout_truncated or check.stderr_truncated


def _merge_tokens(result: TaskResult | AdaptiveResult, agent: RunResult) -> None:
    for counter in fields(TokenUsage):
        name = counter.name
        before = getattr(result.tokens, name)
        current = getattr(agent.events.tokens, name)
        setattr(
            result.tokens,
            name,
            None if before is None or current is None else before + current,
        )
        observed = getattr(result.observed_tokens, name)
        setattr(
            result.observed_tokens,
            name,
            observed + getattr(agent.events.observed_tokens, name),
        )


def _retry_prompt(
    original: str, task: TaskDefinition, checks: list[VerificationResult]
) -> str:
    lines = [
        canonical_mismatch_fact(index, command, check)
        for index, (command, check) in enumerate(
            zip(task.verification_commands, checks, strict=True), 1
        )
        if check.status == "mismatch"
    ]
    return (
        original
        + "\n\nCorrect the implementation using these functional check facts.\n"
        "BEGIN VERIFICATION DIAGNOSTICS\n"
        + "\n".join(lines)
        + "\nEND VERIFICATION DIAGNOSTICS"
    )


class TaskExecutor:
    def __init__(self, config: RunnerConfig | None = None) -> None:
        self.config = config if config is not None else RunnerConfig()

    def execute_adaptive(
        self,
        task: TaskDefinition,
        *,
        artifact_paths: frozenset[str],
        starters: Mapping[str, bytes],
        verifier_setup: VerifierSetup,
        initial_worker: AdaptiveWorker,
        correction_worker: AdaptiveWorker | None = None,
        settings: RuntimeSettings = _DEFAULT_ADAPTIVE_SETTINGS,
        cancel: Event | None = None,
    ) -> AdaptiveResult:
        """Check exact recovered files and optionally run one targeted correction.

        The executor config supplies the model and budgets. The task supplies both
        timeouts and can prohibit correction with max_attempts=1. The caller owns
        removal of the supplied workers and holds them exclusively throughout.
        Attempted workers are journaled and stopped, with recovery separately
        journaled. An unused worker remains under the caller's ownership.
        """
        start = time.monotonic()
        if not isinstance(task, TaskDefinition):
            raise TypeError("expected a validated TaskDefinition")
        deadline = start + task.task_timeout_seconds
        _validate_paths(artifact_paths)
        if not isinstance(initial_worker, AdaptiveWorker) or (
            correction_worker is not None
            and not isinstance(correction_worker, AdaptiveWorker)
        ):
            raise TypeError("adaptive execution requires validated worker identities")
        if correction_worker is not None and (
            correction_worker.name == initial_worker.name
            or correction_worker.sandbox_id == initial_worker.sandbox_id
        ):
            raise ValueError("correction requires a distinct worker name and ID")
        if not isinstance(verifier_setup, VerifierSetup) or not isinstance(
            settings, RuntimeSettings
        ):
            raise TypeError(
                "adaptive execution requires validated verifier and runtime settings"
            )
        if settings.thinking == "off" and self.config.model != "ollama/ornith-1.5:9b":
            raise ValueError("thinking off requires ollama/ornith-1.5:9b")
        if not artifact_paths or artifact_paths & verifier_setup.fixtures.keys():
            raise ValueError(
                "provide a nonempty allowlist disjoint from verifier fixtures"
            )
        # A recovered file must not become an OpenCode instruction or config layer.
        reserved = {
            "agents.md",
            "claude.md",
            "context.md",
            "opencode.json",
            "opencode.jsonc",
        }
        starters = _freeze_files(starters)
        if any(
            name.casefold() in reserved for name in artifact_paths | starters.keys()
        ):
            raise ValueError(
                "OpenCode instructions and configuration must use runtime settings"
            )
        if (
            len(artifact_paths | verifier_setup.fixtures.keys()) > MAX_FILES
            or len(artifact_paths | starters.keys()) > MAX_FILES
        ):
            raise ValueError(
                "combined artifact and fixture or starter file count exceeds the limit"
            )
        initial_stage = _stage_command(starters)
        result = AdaptiveResult(task.task_id, self.config.budgets)
        execution = _AdaptiveExecution(
            task,
            self.config,
            settings,
            artifact_paths,
            verifier_setup,
            deadline,
            cancel,
            result,
        )
        return execution.run(
            start, initial_worker, correction_worker, starters, initial_stage
        )

    def execute(
        self, task: TaskDefinition, *, cancel: Event | None = None
    ) -> TaskResult:
        if not isinstance(task, TaskDefinition):
            raise TypeError("expected a validated TaskDefinition")
        start = time.monotonic()
        deadline = start + task.task_timeout_seconds
        result = TaskResult(task.task_id, budgets=self.config.budgets)
        try:
            self._execute(task, result, deadline, cancel)
        except (Cancelled, KeyboardInterrupt):
            result.status = "cancelled"
        except DeadlineExpired:
            result.status = "timeout"
        end = time.monotonic()
        if cancel is not None and cancel.is_set():
            result.status = "cancelled"
        elif end >= deadline and result.status in (
            "functional_checks_passed",
            "attempts_exhausted",
        ):
            result.status = "timeout"
            result.error = None
        result.functional_checks_passed = result.status == "functional_checks_passed"
        result.duration_seconds = end - start
        return result

    def _execute(
        self,
        task: TaskDefinition,
        result: TaskResult,
        deadline: float,
        cancel: Event | None,
    ) -> None:
        config = replace(self.config, timeout_seconds=task.agent_timeout_seconds)
        original = f"{task.description}\n\n{task.implementation_prompt}"
        prompt = original
        history = _HistoryBudget()
        prior_generated = 0
        for number in range(1, task.max_attempts + 1):
            remaining(deadline, cancel)
            agent = run(
                prompt,
                config,
                cancel=cancel,
                execution_deadline=deadline,
                prior_task_generated_tokens=prior_generated,
            )
            result.budget_usage.merge(agent.events.budget_usage)
            result.exhausted_budget = agent.exhausted_budget
            result.unavailable_budget = agent.unavailable_budget
            result.history_truncated |= history.agent(agent)
            if config.sandbox_id is None and agent.sandbox_id is not None:
                config = replace(config, sandbox_id=agent.sandbox_id)
            attempt = AttemptResult(number, agent)
            result.attempts.append(attempt)
            session = agent.events.session_id
            fresh = bool(session) and session not in result.session_ids
            if session:
                result.session_ids.append(session)
            _merge_tokens(result, agent)
            if agent.cleanup_error or agent.sandbox_stop == "failed":
                result.status = "cleanup_failed"
                return
            if agent.termination_reason in (
                "timeout",
                "cancelled",
                "budget_exhausted",
                "budget_unavailable",
            ):
                result.status = agent.termination_reason
                return
            if (
                agent.termination_reason != "completed"
                or agent.returncode != 0
                or not agent.protocol_complete
                or agent.events.finish_reason != "stop"
                or agent.events.protocol_error is not None
                or agent.events.agent_error is not None
                or not fresh
            ):
                result.status = "agent_failed"
                if agent.termination_reason == "completed":
                    result.error = "agent completion lacked consistent evidence or a fresh session ID"
                return
            for command in task.verification_commands:
                remaining(deadline, cancel)
                check = verify(
                    command, config, cancel=cancel, execution_deadline=deadline
                )
                result.history_truncated |= history.check(check)
                attempt.verification.append(check)
                if check.cleanup_error or check.sandbox_stop == "failed":
                    result.status = "cleanup_failed"
                    return
                if check.status in ("timeout", "cancelled"):
                    result.status = check.status
                    return
                if check.status not in ("passed", "mismatch"):
                    result.status = "verification_error"
                    return
            remaining(deadline, cancel)
            if all(check.status == "passed" for check in attempt.verification):
                result.status = "functional_checks_passed"
                return
            if number < task.max_attempts:
                usage = result.budget_usage
                limit = config.budgets.max_task_generated_tokens
                if usage.generated_tokens is None:
                    result.unavailable_budget = UnavailableBudget(
                        ("max_task_generated_tokens",),
                        (GENERATION_METRIC,),
                        "missing_or_malformed_usage",
                        tuple(agent.events.missing_token_fields),
                        tuple(agent.events.malformed_token_fields),
                    )
                    result.status = "budget_unavailable"
                    result.error = "remaining task token allowance is unknown"
                    return
                if usage.generated_tokens >= limit:
                    result.exhausted_budget = ExhaustedBudget(
                        "max_task_generated_tokens",
                        limit,
                        usage.generated_tokens,
                        "further_execution_blocked",
                    )
                    result.status = "budget_exhausted"
                    return
                prior_generated = usage.generated_tokens
                prompt = _retry_prompt(original, task, attempt.verification)
        result.error = "verification mismatches exhausted the attempt limit"


@dataclass
class _AdaptiveExecution:
    task: TaskDefinition
    config: RunnerConfig
    settings: RuntimeSettings
    paths: frozenset[str]
    setup: VerifierSetup
    deadline: float
    cancel: Event | None
    result: AdaptiveResult
    operations: list[Operation] = field(default_factory=list)
    history: _HistoryBudget = field(default_factory=_HistoryBudget)

    def run(
        self,
        start: float,
        initial: AdaptiveWorker,
        correction: AdaptiveWorker | None,
        starters: Mapping[str, bytes],
        stage: VerificationCommand,
    ) -> AdaptiveResult:
        result = self.result
        try:
            self.boundary()
            with ExitStack() as stack:
                with _diagnose(
                    "journal_gate", "check lifecycle journal", self.deadline
                ):
                    stack.enter_context(benchmark_lock())
                self.execute(initial, correction, starters, stage)
                if result.accepted_artifacts is not None:
                    self.boundary()
        except _INFRASTRUCTURE_ERRORS as exc:
            phase, name = {
                "admission_failed": ("agent_admission", "admit agent worker"),
                "staging_failed": ("agent_staging", "stage agent workspace"),
                "agent_failed": ("agent_execution", "run configured agent"),
            }.get(result.status, ("adaptive_execution", "advance adaptive execution"))
            failure = _exception_failure(exc, phase, name, self.deadline)
            result.failure = result.failure or failure
            if isinstance(exc, (Cancelled, KeyboardInterrupt)):
                result.status = "cancelled"
            elif isinstance(exc, DeadlineExpired):
                result.status = "timeout"
            else:
                result.error = failure.reason

        result.lifecycle = tuple(
            AdaptiveLifecycle(
                entry.label,
                entry.prefix,
                entry.worker_completion,
                entry.snapshot(),
                tuple(entry.issues),
                not entry.issues
                and workers_complete(
                    entry.workers,
                    completion=entry.worker_completion,
                    allow_unstarted=True,
                ),
            )
            for entry in self.operations
        )
        end = time.monotonic()
        result.cancelled |= result.status == "cancelled" or (
            self.cancel is not None and self.cancel.is_set()
        )
        if result.cancelled:
            result.status = "cancelled"
        elif end >= self.deadline and result.accepted_artifacts is not None:
            result.status = "timeout"
        if any(not entry.resolved for entry in result.lifecycle):
            if result.status != "cleanup_failed":
                result.primary_status = result.status
            result.status = "cleanup_failed"
        if result.status not in (
            "functional_checks_passed",
            "recovered_artifacts_passed",
        ):
            result.accepted_artifacts = None
        result.duration_seconds = end - start
        return result

    def boundary(self) -> None:
        remaining(self.deadline, self.cancel)

    def execute(
        self,
        initial: AdaptiveWorker,
        correction: AdaptiveWorker | None,
        starters: Mapping[str, bytes],
        stage: VerificationCommand,
    ) -> None:
        result = self.result
        original = f"{self.task.description}\n\n{self.task.implementation_prompt}"
        attempt = AdaptiveAttempt(initial)
        snapshot = self.candidate(attempt, stage, original, 0)
        if snapshot is None:
            return
        assessment, verdict = self.canonical(attempt, snapshot)
        if verdict == "passed":
            self.accept(attempt, snapshot)
            return
        if verdict != "mismatch":
            return

        result.status = "attempts_exhausted"
        if self.task.max_attempts < 2:
            result.correction_blocked = "attempt_limit"
            return
        if correction is None:
            result.correction_blocked = "missing_worker"
            return
        if not self.task.requirements:
            result.correction_blocked = "requirement_evidence"
            return
        agent = attempt.agent
        assert agent is not None
        generated = result.budget_usage.generated_tokens
        if generated is None:
            result.unavailable_budget = UnavailableBudget(
                ("max_task_generated_tokens",),
                (GENERATION_METRIC,),
                "missing_or_malformed_usage",
                tuple(agent.events.missing_token_fields),
                tuple(agent.events.malformed_token_fields),
            )
            result.status = "budget_unavailable"
            return
        limit = result.budgets.max_task_generated_tokens
        if generated >= limit:
            result.exhausted_budget = ExhaustedBudget(
                "max_task_generated_tokens",
                limit,
                generated,
                "further_execution_blocked",
            )
            result.status = "budget_exhausted"
            return
        if agent.termination_reason == "timeout" and (
            agent.events.accepted_steps == 0 or generated <= 0
        ):
            result.correction_blocked = "insufficient_timeout_evidence"
            return

        fingerprint = verification_fingerprint(self.task, self.setup.environment)
        for requirement in self.task.requirements:
            evidence = self.check(
                attempt,
                snapshot,
                assessment,
                requirement.requirement_id,
                fingerprint,
                requirement.command.timeout_seconds,
            )
            if evidence not in ("passed", "mismatch"):
                result.correction_blocked = "requirement_evidence"
                return
        feedback = assessment.correction_feedback(
            artifact_sha256=snapshot.sha256, verification_sha256=fingerprint
        )
        self.boundary()
        if feedback is None:
            result.status = "attempts_exhausted"
            result.correction_blocked = "requirement_evidence"
            return

        result.status = "staging_failed"
        stage = _stage_command({**starters, **snapshot.files})
        attempt = AdaptiveAttempt(correction)
        snapshot = self.candidate(
            attempt, stage, original + "\n\n" + feedback, generated
        )
        if snapshot is not None:
            _, verdict = self.canonical(attempt, snapshot)
            if verdict == "passed":
                self.accept(attempt, snapshot)
            elif verdict == "mismatch":
                result.status = "attempts_exhausted"

    def candidate(
        self,
        attempt: AdaptiveAttempt,
        stage: VerificationCommand,
        prompt: str,
        prior: int,
    ) -> ArtifactSnapshot | None:
        self.boundary()
        result = self.result
        worker = attempt.worker
        prior_sessions = {
            previous.agent.events.session_id
            for previous in result.attempts
            if previous.agent is not None
        }
        result.attempts.append(attempt)
        result.status = "admission_failed"
        config = replace(
            self.config,
            sandbox=worker.name,
            sandbox_id=worker.sandbox_id,
            workdir=_WORKSPACE,
            timeout_seconds=self.task.agent_timeout_seconds,
        )
        workers = {
            worker.name: {
                "sandbox_id": worker.sandbox_id,
                "expected_image": worker.image_digest,
            }
        }
        with operation("runtime agent attempt", evidence=self.operations):
            sandbox.check_daemon(self.deadline, self.cancel)
            report = sandbox.inspect_identity(
                self.deadline, worker.name, worker.sandbox_id, cancel=self.cancel
            )
            require(
                sandbox_stop_confirmed(
                    report, worker.sandbox_id, expected_image=worker.image_digest
                ),
                "adaptive agent must be the recorded stopped worker",
            )
            self.boundary()
            sandbox.enroll(
                worker.name, workers[worker.name], phase="operator-provisioned"
            )
            with sandbox.stop_after(worker.name, workers):
                self.launch(attempt, config, stage, prompt, prior)

        agent = attempt.agent
        if agent is None:
            return None
        if not self.eligible(agent, prior_sessions):
            return None
        self.boundary()
        result.status = "recovery_failed"
        capture = CleanupCapture()
        assert attempt.agent_cleanup is not None
        with _diagnose("artifact_recovery", "recover allowlisted files", self.deadline):
            try:
                snapshot = recover_artifacts(
                    worker.name,
                    agent,
                    attempt.agent_cleanup,
                    paths=self.paths,
                    image_digest=worker.image_digest,
                    execution_deadline=self.deadline,
                    cancel=self.cancel,
                    _operations=self.operations,
                    _cleanup=capture,
                )
            finally:
                attempt.recovery_cleanup = capture.receipt
        attempt.artifact_sha256 = snapshot.sha256
        return snapshot

    def launch(
        self,
        attempt: AdaptiveAttempt,
        config: RunnerConfig,
        stage: VerificationCommand,
        prompt: str,
        prior: int,
    ) -> None:
        result = self.result
        worker = attempt.worker
        result.status = "staging_failed"
        capture = CleanupCapture()
        try:
            _stage_artifacts(
                config,
                stage,
                worker.image_digest,
                self.deadline,
                self.cancel,
                capture=capture,
            )
        finally:
            attempt.starter_cleanup = capture.receipt
        self.boundary()
        capture = CleanupCapture()
        case_config = replace(config, workdir=_CASE)
        try:
            staging = stage_runtime_settings(
                case_config,
                self.settings,
                execution_deadline=self.deadline,
                cancel=self.cancel,
                _cleanup=capture,
                _require_admission=True,
            )
        except BaseException:
            note_issue("runtime settings staging did not return cleanup evidence")
            raise
        finally:
            attempt.settings_cleanup = capture.receipt
        check = staging.operation
        attempt.settings_staging = check
        if check is not None:
            complete = _record_cleanup(worker.sandbox_id, check, capture.receipt)
            result.history_truncated |= self.history.check(check)
            if check.status == "cancelled" or (
                capture.receipt and capture.receipt.interrupted
            ):
                raise Cancelled
            if check.status == "timeout":
                raise DeadlineExpired
            require(
                complete and check.status == "passed", "runtime settings staging failed"
            )
        require(
            check is not None and staging.ready,
            "configured launch admission is missing",
        )
        self.boundary()
        result.status = "agent_failed"
        capture = CleanupCapture()
        try:
            agent = run_configured(
                prompt,
                case_config,
                self.settings,
                staging=staging,
                execution_deadline=self.deadline,
                cancel=self.cancel,
                prior_task_generated_tokens=prior,
                _cleanup=capture,
            )
        except BaseException:
            note_issue("agent did not return cleanup evidence")
            raise
        finally:
            attempt.agent_cleanup = capture.receipt
        attempt.agent = agent
        self.account(agent)
        complete = _record_cleanup(worker.sandbox_id, agent, capture.receipt)
        if agent.termination_reason in (
            "timeout",
            "cancelled",
            "budget_exhausted",
            "budget_unavailable",
        ):
            result.status = agent.termination_reason
        if capture.receipt is not None and capture.receipt.interrupted:
            raise Cancelled
        if not complete and agent.termination_reason == "completed":
            result.error = "agent completion lacked strict cleanup evidence"

    def account(self, agent: RunResult) -> None:
        result = self.result
        events = agent.events
        result.budget_usage.merge(events.budget_usage)
        result.exhausted_budget = agent.exhausted_budget
        result.unavailable_budget = agent.unavailable_budget
        result.usage_partial |= (
            agent.returncode is not None and agent.termination_reason != "completed"
        ) or bool(events.missing_token_fields or events.malformed_token_fields)
        result.history_truncated |= self.history.agent(agent)
        _merge_tokens(result, agent)

    def eligible(self, agent: RunResult, prior_sessions: set[str | None]) -> bool:
        result = self.result
        events = agent.events
        normal = (
            agent.termination_reason == "completed"
            and agent.returncode == 0
            and agent.protocol_complete
            and events.finish_reason == "stop"
        )
        timed_out = (
            agent.termination_reason == "timeout"
            and agent.returncode in (0, -signal.SIGKILL)
            and events.finish_reason in (None, "tool-calls", "stop")
            # The runner can retain an incomplete EOF diagnostic with a timeout.
            and agent.error is None
        )
        if not (normal or timed_out):
            if agent.termination_reason == "timeout":
                result.error = agent.error or (
                    "agent timeout lacked eligible client or protocol evidence"
                )
            return False
        if (
            not events.session_id
            or events.session_id in prior_sessions
            or events.invalid_records
            or events.protocol_error is not None
            or events.agent_error is not None
        ):
            result.error = (
                "agent lacked consistent protocol evidence or a fresh session ID"
            )
            return False

        # A deadline can interrupt the runner immediately after parsing a finish,
        # before its reactive budget check. Reuse the same accounting on that evidence.
        if timed_out and events.accepted_steps:
            result.unavailable_budget = (
                agent.unavailable_budget
                or events.budget_usage.unavailable(
                    events.missing_token_fields, events.malformed_token_fields
                )
            )
            result.exhausted_budget = agent.exhausted_budget or exhausted_budget(
                result.budgets,
                events.budget_usage,
                agent.prior_task_generated_tokens,
                continuing=events.finish_reason != "stop",
            )
        if result.unavailable_budget is not None:
            result.status = "budget_unavailable"
            return False
        if result.exhausted_budget is not None:
            result.status = "budget_exhausted"
            return False
        return True

    def canonical(
        self, attempt: AdaptiveAttempt, snapshot: ArtifactSnapshot
    ) -> tuple[RequirementVerifier, Literal["passed", "mismatch"] | None]:
        assessment = RequirementVerifier(
            self.task,
            snapshot.sha256,
            self.setup.environment,
            execution_deadline=self.deadline,
            cancel=self.cancel,
        )
        fingerprint = verification_fingerprint(self.task, self.setup.environment)
        mismatched = False
        for index, command in enumerate(self.task.verification_commands, 1):
            verdict = self.check(
                attempt,
                snapshot,
                assessment,
                index,
                fingerprint,
                command.timeout_seconds,
            )
            if verdict is None:
                return assessment, None
            mismatched |= verdict == "mismatch"
        return assessment, "mismatch" if mismatched else "passed"

    def check(
        self,
        attempt: AdaptiveAttempt,
        snapshot: ArtifactSnapshot,
        assessment: RequirementVerifier,
        key: int | str,
        fingerprint: str,
        timeout_seconds: float,
    ) -> Literal["passed", "mismatch"] | None:
        self.boundary()
        result = self.result
        result.status = "verification_error"
        name = (
            "run canonical check" if isinstance(key, int) else "run requirement check"
        )
        with (
            provision_verifier(
                snapshot,
                self.setup,
                execution_deadline=self.deadline,
                cancel=self.cancel,
                _operations=self.operations,
            ) as staged,
            _diagnose("verifier_check", name, self.deadline, timeout_seconds),
        ):
            self.boundary()
            if isinstance(key, int):
                evidence = staged.verify_canonical(assessment, key)
                attempt.canonical.append(evidence)
                current = (evidence.canonical_check, evidence.requirement_id) == (
                    key,
                    None,
                )
            else:
                evidence = staged.verify_requirement(assessment, key)
                attempt.requirements.append(evidence)
                current = (evidence.canonical_check, evidence.requirement_id) == (
                    None,
                    key,
                )
            result.history_truncated |= self.history.check(evidence.operation)
            result.cancelled |= evidence.cancelled or evidence.status == "cancelled"
            if evidence.status in ("timeout", "cancelled", "cleanup_failed"):
                result.status = evidence.status
            reason = {
                "timeout": "verification deadline expired",
                "cancelled": "verification was interrupted",
                "cleanup_failed": "verification cleanup could not be confirmed",
                "operational_failure": {
                    "preflight_error": "verification preflight failed",
                    "launch_error": "verification client could not be launched",
                    "io_error": "verification client stream failed",
                    "client_error": "verification client exit was ambiguous",
                }.get(
                    evidence.operation.status,
                    "verification completion could not be confirmed",
                ),
            }.get(evidence.status)
            if (
                evidence.status == "operational_failure"
                and evidence.completion == "exception"
            ):
                reason = "verification probe raised an exception"
            elif evidence.status == "timeout" and evidence.completion == "watchdog":
                reason = "verification probe watchdog expired"
            if reason is not None:
                result.failure = _failure(
                    "verifier_check",
                    name,
                    "VerificationResult",
                    reason,
                    self.deadline,
                    timeout_seconds,
                )
        try:
            with _diagnose(
                "verifier_cleanup", "check after verifier removal", self.deadline
            ):
                self.boundary()
        except (Cancelled, KeyboardInterrupt, DeadlineExpired):
            if evidence.status != "cleanup_failed":
                # Let run() report the terminal boundary failure.
                result.failure = None
            raise
        if (
            current
            and evidence.artifact_sha256 == snapshot.sha256
            and evidence.verification_sha256 == fingerprint
            and evidence.status in ("passed", "mismatch")
            and not result.cancelled
        ):
            return evidence.status
        if result.failure is None:
            result.failure = _failure(
                "verifier_check",
                name,
                "VerificationResult",
                "verification evidence did not match the current assessment",
                self.deadline,
                timeout_seconds,
            )
        return None

    def accept(self, attempt: AdaptiveAttempt, snapshot: ArtifactSnapshot) -> None:
        self.boundary()
        assert attempt.agent is not None
        self.result.status = (
            "recovered_artifacts_passed"
            if attempt.agent.termination_reason == "timeout"
            else "functional_checks_passed"
        )
        self.result.accepted_artifacts = snapshot
