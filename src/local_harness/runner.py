"""Run one OpenCode session in an exclusively owned local Docker Sandbox."""

import math
import os
import subprocess
import time
from contextlib import closing
from dataclasses import dataclass, field
from threading import Event
from typing import Literal, Protocol

from .budget import (
    CONTEXT_BUDGETS,
    CONTEXT_METRIC,
    GENERATION_BUDGETS,
    GENERATION_METRIC,
    BudgetLimits,
    ExhaustedBudget,
    UnavailableBudget,
    exhausted_budget,
)
from .events import MALFORMED_USAGE, EventParser, RunEvents
from .preflight import (
    PreflightError,
    check_sandbox_identity,
    client_env,
    inspect_sandbox,
)
from .process import (
    _CLEANUP_TIMEOUT_SECONDS,
    Cancelled,
    CleanupCapture,
    CleanupReceipt,
    DeadlineExpired,
    SandboxStop,
    _defer_cleanup_sigint,
    chunks,
    cleanup_detail,
    close_pipes,
    collect_stop_receipt,
    remaining,
)
from .sandbox import stop_execution

type TerminationReason = Literal[
    "completed",
    "budget_exhausted",
    "budget_unavailable",
    "timeout",
    "cancelled",
    "nonzero_exit",
    "launch_error",
    "agent_error",
    "invalid_output",
    "truncated",
    "content_filter",
    "io_error",
    "preflight_error",
]


@dataclass(frozen=True)
class RunnerConfig:
    sandbox: str = "local-worker"
    workdir: str = "/home/agent/workspace"
    model: str = "ollama/ornith-1.5:9b"
    timeout_seconds: float = 300.0
    budgets: BudgetLimits = field(default_factory=BudgetLimits)
    sandbox_id: str | None = None

    def __post_init__(self) -> None:
        if not math.isfinite(self.timeout_seconds) or self.timeout_seconds <= 0:
            raise ValueError("timeout must be positive and finite")
        for value in (self.sandbox, self.model, self.workdir):
            if not value.strip() or value.startswith("-") or "\0" in value:
                raise ValueError("invalid sandbox, model or working directory")
        if not self.workdir.startswith("/"):
            raise ValueError("working directory must be an absolute sandbox path")


@dataclass
class RunResult:
    events: RunEvents = field(default_factory=RunEvents)
    termination_reason: TerminationReason = "invalid_output"
    returncode: int | None = None
    protocol_complete: bool = False
    duration_seconds: float = 0.0
    stderr_tail: str = ""
    error: str | None = None
    sandbox_stop: SandboxStop = "not_requested"
    cleanup_error: str | None = None
    stderr_truncated: bool = False
    budgets: BudgetLimits = field(default_factory=BudgetLimits)
    prior_task_generated_tokens: int = 0
    exhausted_budget: ExhaustedBudget | None = None
    unavailable_budget: UnavailableBudget | None = None
    budget_enforcement_seconds: float | None = None
    sandbox_id: str | None = None


class _BudgetStop(Exception):
    pass


class SessionObserver(Protocol):
    """Trusted benchmark instrumentation started after sandbox preflight.

    Record observers must treat the parser state as read-only and return promptly.
    The benchmark owns observer cleanup.
    """

    def start(self, deadline: float) -> None: ...

    def observe(self, events: RunEvents) -> None: ...

    def stop_collecting(self) -> None: ...


def _protocol_failure(events: RunEvents) -> TerminationReason | None:
    if events.protocol_error is not None:
        return "invalid_output"
    if events.agent_error is not None or events.finish_reason == "error":
        return "agent_error"
    if events.finish_reason == "length":
        return "truncated"
    if events.finish_reason == "content-filter":
        return "content_filter"
    return None


def _stderr_tail(
    proc: subprocess.Popen[bytes], tail: bytearray, result: RunResult
) -> None:
    """Recover buffered diagnostics after interruption without waiting for descendants."""
    if proc.stderr is None:
        return
    fd = proc.stderr.fileno()
    os.set_blocking(fd, False)
    for _ in range(16):
        try:
            block = os.read(fd, 65536)
        except BlockingIOError:
            return
        if not block:
            return
        result.stderr_truncated |= len(tail) + len(block) > 8192
        tail.extend(block)
        del tail[:-8192]
    result.stderr_truncated = True  # Bounded drain ended before EOF.


def run(
    prompt: str,
    config: RunnerConfig = RunnerConfig(),
    *,
    cancel: Event | None = None,
    execution_deadline: float | None = None,
    prior_task_generated_tokens: int = 0,
    observe_only: bool = False,
    session_observer: SessionObserver | None = None,
    _cleanup: CleanupCapture | None = None,
    _opencode_command: tuple[str, ...] = ("opencode",),
) -> RunResult:
    """Run one session. Observation mode leaves protocol and budget enforcement off."""
    if _cleanup is not None:
        _cleanup._reset()
    if not prompt.strip() or "\0" in prompt:
        raise ValueError("prompt must be nonempty and contain no NUL")
    if type(prior_task_generated_tokens) is not int or not (
        0 <= prior_task_generated_tokens < config.budgets.max_task_generated_tokens
    ):
        raise ValueError("prior task usage must be below the configured task limit")
    result = RunResult(
        budgets=config.budgets, prior_task_generated_tokens=prior_task_generated_tokens
    )
    start = time.monotonic()
    deadline = start + config.timeout_seconds
    if execution_deadline is not None:
        deadline = min(deadline, execution_deadline)
    env = client_env()

    def stop_client(
        client: "subprocess.Popen[bytes]", cleanup_deadline: float | None = None
    ) -> CleanupReceipt:
        return collect_stop_receipt(
            lambda: stop_execution(
                client,
                config.sandbox,
                result.sandbox_id,
                env,
                deadline=cleanup_deadline,
            ),
            client,
            result.sandbox_id,
            cleanup_deadline,
        )

    proc = None
    abort = True
    stderr = bytearray()
    checked_steps = 0

    def enforce_after_record() -> None:
        nonlocal checked_steps
        remaining(deadline, cancel)
        events = result.events
        if observe_only or events.accepted_steps == checked_steps:
            return
        checked_steps = events.accepted_steps
        if (
            events.protocol_error not in (None, MALFORMED_USAGE)
            or events.agent_error is not None
            or events.finish_reason not in ("stop", "tool-calls")
        ):
            return
        result.unavailable_budget = events.budget_usage.unavailable(
            events.missing_token_fields, events.malformed_token_fields
        )
        if result.unavailable_budget is not None:
            result.budget_enforcement_seconds = time.monotonic() - start
            raise _BudgetStop
        exhausted = exhausted_budget(
            config.budgets,
            events.budget_usage,
            prior_task_generated_tokens,
            continuing=events.finish_reason == "tool-calls",
        )
        if exhausted is not None:
            result.exhausted_budget = exhausted
            result.budget_enforcement_seconds = time.monotonic() - start
            raise _BudgetStop

    def after_record() -> None:
        enforce_after_record()
        if session_observer is not None:
            session_observer.observe(result.events)

    parser = EventParser(
        result.events,
        enforce_after_record if session_observer is None else after_record,
    )
    stage: TerminationReason = "preflight_error"
    try:
        remaining(deadline, cancel)
        provider, _, model = config.model.partition("/")
        if provider != "ollama" or not model.strip():
            result.events.budget_usage.metric_basis = "unsupported_provider"
            result.events.budget_usage.generated_tokens = None
            result.unavailable_budget = UnavailableBudget(
                CONTEXT_BUDGETS + GENERATION_BUDGETS,
                (CONTEXT_METRIC, GENERATION_METRIC),
                "unsupported_provider",
            )
            result.budget_enforcement_seconds = time.monotonic() - start
            raise _BudgetStop
        result.sandbox_id = inspect_sandbox(
            config.sandbox, deadline, cancel, env, config.sandbox_id
        )
        remaining(deadline, cancel)
        stage = "launch_error"
        if session_observer is not None:
            session_observer.start(deadline)
            check_sandbox_identity(
                config.sandbox, result.sandbox_id, deadline, env, cancel
            )
            remaining(deadline, cancel)
        proc = subprocess.Popen(
            [
                "sbx",
                "--no-input",
                "exec",
                "-w",
                config.workdir,
                config.sandbox,
                *_opencode_command,
                "run",
                "--standalone",
                "--model",
                config.model,
                "--format",
                "json",
                "--",
                prompt,
            ],
            env=env,
            start_new_session=True,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        stage = "io_error"
        with closing(chunks(proc, deadline, cancel, _cleanup=_cleanup)) as stream:
            for stdout, chunk in stream:
                if not stdout:
                    result.stderr_truncated |= len(stderr) + len(chunk) > 8192
                    stderr.extend(chunk)
                    del stderr[:-8192]
                    continue
                if chunk:
                    parser.feed(chunk)
                else:
                    try:
                        parser.finish()
                    finally:
                        # The reader observed stdout EOF before cleanup. Keep
                        # that evidence even if the final record or the next
                        # deadline check interrupts the run.
                        result.protocol_complete = parser.complete
                        if (
                            not observe_only
                            and not result.protocol_complete
                            and _protocol_failure(result.events) is None
                        ):
                            result.error = (
                                "stdout ended without a complete OpenCode session"
                            )
                remaining(deadline, cancel)
                failure = _protocol_failure(result.events)
                if not observe_only and failure is not None:
                    result.termination_reason = failure
                    break
                if not observe_only and not chunk and not result.protocol_complete:
                    if proc.poll() not in (0, None):
                        result.termination_reason = "nonzero_exit"
                    break
            else:
                remaining(deadline, cancel)
                abort = False
                result.termination_reason = (
                    "completed" if proc.returncode == 0 else "nonzero_exit"
                )
    except _BudgetStop:
        result.termination_reason = (
            "budget_unavailable"
            if result.unavailable_budget is not None
            else "budget_exhausted"
        )
    except (Cancelled, KeyboardInterrupt) as exc:
        result.cleanup_error = "; ".join(getattr(exc, "__notes__", ())) or None
        result.termination_reason = "cancelled"
    except DeadlineExpired as exc:
        result.cleanup_error = "; ".join(getattr(exc, "__notes__", ())) or None
        result.termination_reason = "timeout"
    except (
        OSError,
        ValueError,
        RecursionError,
        KeyError,
        PreflightError,
        subprocess.SubprocessError,
    ) as exc:
        result.cleanup_error = "; ".join(getattr(exc, "__notes__", ())) or None
        result.error = str(exc)[:1024]
        result.termination_reason = (
            "cancelled" if cancel is not None and cancel.is_set() else stage
        )
    finally:
        with _defer_cleanup_sigint(_cleanup if proc is not None else None):
            receipt = None
            cleanup_deadline = None
            if proc is not None:
                if _cleanup is not None:
                    cleanup_deadline = time.monotonic() + _CLEANUP_TIMEOUT_SECONDS
                observer_error = None
                if session_observer is not None:
                    try:
                        session_observer.stop_collecting()
                    except (
                        OSError,
                        RuntimeError,
                        ValueError,
                        KeyboardInterrupt,
                    ) as exc:
                        observer_error = exc
                errors = []
                if _cleanup is not None and result.cleanup_error:
                    errors.append(result.cleanup_error[:1024])
                if abort or cleanup_deadline is not None:
                    receipt = stop_client(proc, cleanup_deadline)
                if abort:
                    try:
                        _stderr_tail(proc, stderr, result)
                    except (OSError, ValueError, KeyboardInterrupt) as exc:
                        if receipt is not None:
                            receipt._mark_interrupt(exc)
                        errors.append(f"stderr drain: {cleanup_detail(exc)}")
                close_errors = close_pipes(
                    proc, receipt._mark_interrupt if receipt is not None else None
                )
                if not abort and cleanup_deadline is None:
                    if close_errors:
                        result.termination_reason = "io_error"
                    elif execution_deadline is not None:
                        try:
                            remaining(deadline, cancel)
                        except (Cancelled, DeadlineExpired) as exc:
                            result.termination_reason = (
                                "cancelled" if isinstance(exc, Cancelled) else "timeout"
                            )
                    if close_errors or result.termination_reason in (
                        "timeout",
                        "cancelled",
                    ):
                        receipt = stop_client(proc)
                errors.extend(close_errors)
                if observer_error is not None:
                    errors.append(
                        f"observer shutdown: {(str(observer_error) or type(observer_error).__name__)[:256]}"
                    )
                if receipt is not None:
                    if observer_error is not None:
                        receipt._mark_interrupt(observer_error)
                    result.sandbox_stop = receipt.legacy_stop
                    receipt.errors.extend(errors)
                    errors = receipt.errors
                    if _cleanup is not None:
                        _cleanup._record_readers(receipt, proc, close_errors)
                result.returncode = proc.returncode
            if (
                result.termination_reason in ("budget_exhausted", "budget_unavailable")
                and cancel is not None
                and cancel.is_set()
            ):
                result.termination_reason = "cancelled"
            result.stderr_tail = stderr.decode("utf-8", errors="replace")
            result.duration_seconds = time.monotonic() - start
            if (
                _cleanup is not None
                and receipt is not None
                and cleanup_deadline is not None
            ):
                _cleanup._publish(receipt, cleanup_deadline)
        if proc is not None:
            result.cleanup_error = "; ".join(errors) or None
    return result
