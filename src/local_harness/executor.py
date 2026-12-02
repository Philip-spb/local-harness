"""Sequential agent execution with functional checks in the shared sandbox."""

import time
from dataclasses import dataclass, field, fields, replace
from threading import Event
from typing import Literal

from .budget import (
    GENERATION_METRIC,
    BudgetLimits,
    BudgetUsage,
    ExhaustedBudget,
    UnavailableBudget,
)
from .events import TokenUsage, ToolCall
from .process import Cancelled, DeadlineExpired, remaining
from .runner import RunnerConfig, RunResult, run
from .task import TaskDefinition
from .verification import VerificationResult, verify

MAX_HISTORY_BYTES = 128 * 1024
MAX_HISTORY_TOOL_CALLS = 256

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


def _retry_prompt(
    original: str, task: TaskDefinition, checks: list[VerificationResult]
) -> str:
    lines = []
    for index, (command, check) in enumerate(
        zip(task.verification_commands, checks, strict=True), 1
    ):
        if check.status != "mismatch":
            continue
        actual = check.returncode
        if type(actual) is not int or not 0 <= actual <= 255:
            actual = None
        category = (
            "exit_code" if actual not in command.expected_exit_codes else "stdout"
        )
        expected = ",".join(str(code) for code in sorted(command.expected_exit_codes))
        stdout_match = {True: "yes", False: "no", None: "not_checked"}[
            check.stdout_matched if type(check.stdout_matched) is bool else None
        ]
        lines.append(
            f"Check {index}: mismatch={category}; expected_exit_codes=[{expected}]; "
            f"actual_exit_code={actual}; stdout_matched={stdout_match}"
        )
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
            for counter in fields(TokenUsage):
                before = getattr(result.tokens, counter.name)
                current = getattr(agent.events.tokens, counter.name)
                total = None if before is None or current is None else before + current
                setattr(result.tokens, counter.name, total)
                observed = getattr(result.observed_tokens, counter.name)
                current_observed = getattr(agent.events.observed_tokens, counter.name)
                setattr(
                    result.observed_tokens, counter.name, observed + current_observed
                )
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
