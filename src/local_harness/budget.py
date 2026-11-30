"""Reactive limits over usage reported by accepted OpenCode steps."""

from dataclasses import dataclass, fields
from typing import Literal


@dataclass(frozen=True)
class BudgetLimits:
    context_window: int = 49152
    context_soft_limit: int = 29000
    max_steps: int = 12
    max_attempt_generated_tokens: int = 8192
    max_task_generated_tokens: int = 24576

    def __post_init__(self) -> None:
        for field in fields(self):
            value = getattr(self, field.name)
            if type(value) is not int or not 1 <= value <= 2**63 - 1:
                raise ValueError(f"{field.name} must be a positive 64-bit integer")


@dataclass(frozen=True)
class ExhaustedBudget:
    budget_type: str
    limit: int
    observed: int
    boundary: Literal["completed_step_over_limit", "further_execution_blocked"]
    observation_is_lower_bound: bool = False


CONTEXT_BUDGETS = ("context_window", "context_soft_limit")
GENERATION_BUDGETS = ("max_attempt_generated_tokens", "max_task_generated_tokens")
CONTEXT_METRIC = "latest_context_estimate"
GENERATION_METRIC = "generated_tokens"


@dataclass(frozen=True)
class UnavailableBudget:
    budget_types: tuple[str, ...]
    unavailable_metrics: tuple[str, ...]
    reason: Literal["missing_or_malformed_usage", "unsupported_provider"]
    missing_token_fields: tuple[str, ...] = ()
    malformed_token_fields: tuple[str, ...] = ()


@dataclass
class BudgetUsage:
    observed_steps: int = 0
    latest_context_estimate: int | None = None
    peak_context_estimate: int | None = None
    steps_with_context_estimate: int = 0
    generated_tokens: int | None = 0
    observed_generated_tokens: int = 0
    metric_basis: Literal["opencode_ollama_chat_usage", "unsupported_provider"] = (
        "opencode_ollama_chat_usage"
    )

    def unavailable(
        self, missing: list[str], malformed: list[str]
    ) -> UnavailableBudget | None:
        budgets = ()
        metrics = ()
        if self.latest_context_estimate is None:
            budgets += CONTEXT_BUDGETS
            metrics += (CONTEXT_METRIC,)
        if self.generated_tokens is None:
            budgets += GENERATION_BUDGETS
            metrics += (GENERATION_METRIC,)
        if not budgets:
            return None
        return UnavailableBudget(
            budgets,
            metrics,
            "missing_or_malformed_usage",
            tuple(missing),
            tuple(malformed),
        )

    def record(
        self,
        input_tokens: int | None,
        output: int | None,
        reasoning: int | None,
        cache_read: int | None,
        cache_write: int | None,
    ) -> None:
        counters = (input_tokens, output, reasoning, cache_read, cache_write)
        estimate = (
            None
            if None in counters
            else sum(value for value in counters if value is not None)
        )
        self.merge(
            BudgetUsage(
                observed_steps=1,
                latest_context_estimate=estimate,
                peak_context_estimate=estimate,
                steps_with_context_estimate=int(estimate is not None),
                generated_tokens=None
                if output is None or reasoning is None
                else output + reasoning,
                observed_generated_tokens=sum(
                    value for value in (output, reasoning) if value is not None
                ),
            )
        )

    def merge(self, usage: "BudgetUsage") -> None:
        if usage.metric_basis == "unsupported_provider":
            self.metric_basis = usage.metric_basis
        if usage.observed_steps:
            self.latest_context_estimate = usage.latest_context_estimate
        if usage.peak_context_estimate is not None:
            self.peak_context_estimate = max(
                self.peak_context_estimate or 0, usage.peak_context_estimate
            )
        self.steps_with_context_estimate += usage.steps_with_context_estimate
        self.observed_steps += usage.observed_steps
        self.observed_generated_tokens += usage.observed_generated_tokens
        if self.generated_tokens is None or usage.generated_tokens is None:
            self.generated_tokens = None
        else:
            self.generated_tokens += usage.generated_tokens


def exhausted_budget(
    limits: BudgetLimits, usage: BudgetUsage, prior_generated: int, *, continuing: bool
) -> ExhaustedBudget | None:
    generated = usage.generated_tokens
    for kind, observed in (
        ("context_window", usage.latest_context_estimate),
        ("context_soft_limit", usage.latest_context_estimate),
        ("max_steps", usage.observed_steps),
        ("max_attempt_generated_tokens", generated),
        (
            "max_task_generated_tokens",
            None if generated is None else prior_generated + generated,
        ),
    ):
        limit = getattr(limits, kind)
        if observed is not None and (
            observed > limit or (continuing and observed == limit)
        ):
            return ExhaustedBudget(
                kind,
                limit,
                observed,
                "completed_step_over_limit"
                if observed > limit
                else "further_execution_blocked",
            )
    return None
