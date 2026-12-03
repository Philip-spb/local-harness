"""Run the adaptive calculator example on the supported local sbx daemon."""

import sys
import time
from dataclasses import replace
from pathlib import Path

from local_harness._workers import sandbox
from local_harness._workers.lifecycle import Operation, operation
from local_harness.artifact_runtime import VerifierSetup
from local_harness.executor import AdaptiveResult, AdaptiveWorker, TaskExecutor
from local_harness.preflight import valid_sandbox_id
from local_harness.process import CleanupReceipt
from local_harness.requirements import python_requirement_command
from local_harness.runtime_settings import RuntimeSettings
from local_harness.task import RequirementDefinition, load_task

CASE = Path(__file__).resolve().parents[1] / "benchmarks" / "cases" / "calculator"
IMPORTS = "import os, sys\nsys.path.insert(0, os.getcwd())\nfrom calculator import add, divide, mean"
VALUES = """
assert add(-3, 0.5) == -2.5
assert divide(-7, 2) == -3.5
assert mean(iter([2, -3, 5.5])) == 1.5
assert mean(iter([0])) == 0
"""
ERRORS = """
try:
    divide(7, 0)
except ZeroDivisionError:
    pass
else:
    assert False
try:
    mean(iter(()))
except ValueError:
    pass
else:
    assert False
"""


def known(value: str | int | None) -> str:
    return "unavailable" if value is None else str(value)


def print_workers(workers: dict[str, dict]) -> None:
    for name, state in workers.items():
        sandbox_id = state.get("sandbox_id")
        sandbox_id = sandbox_id if valid_sandbox_id(sandbox_id) else None
        final_state = state.get("final_state") if sandbox_id is not None else None
        print(
            f"  Worker {name}, ID {known(sandbox_id)}, state {known(final_state)}, "
            f"creation_issue_recorded={bool(state.get('creation_unconfirmed'))}, "
            f"cleanup_issue_recorded={bool(state.get('cleanup_unresolved'))}, "
            f"cleanup_errors={len(state.get('cleanup_errors', ()))}",
            flush=True,
        )


def print_provisioning(entry: Operation | None) -> None:
    if entry is None:
        print("Provisioning journal unavailable", flush=True)
        return
    print(
        f"Provisioning journal {entry.prefix}, issues={len(entry.issues)}",
        flush=True,
    )
    print_workers(entry.snapshot())


def provision_agents() -> tuple[AdaptiveWorker, AdaptiveWorker]:
    workers: dict[str, dict] = {}
    journal: list[Operation] = []
    deadline = time.monotonic() + 300
    names: list[str] = []
    try:
        with operation("adaptive Ornith example agent provisioning", evidence=journal):
            sandbox.check_daemon(deadline)
            sandbox.offline_create_args(deadline)
            try:
                for role in ("initial", "correction"):
                    name = sandbox.provision(deadline, workers, role, True)
                    names.append(name)
                    sandbox.stop(name, workers)
            finally:
                sandbox.cleanup_workers({"workers": workers})
    except BaseException as exc:
        try:
            print_provisioning(journal[0] if journal else None)
        except (OSError, KeyboardInterrupt, ValueError) as error:
            if isinstance(error, ValueError) and not getattr(
                sys.stdout, "closed", False
            ):
                raise
            exc.add_note(
                f"provisioning diagnostics interrupted: {type(error).__name__}"
            )
        raise

    print_provisioning(journal[0])
    initial, correction = (
        AdaptiveWorker(
            name, workers[name]["sandbox_id"], workers[name]["expected_image"]
        )
        for name in names
    )
    return initial, correction


def cleanup_summary(receipt: CleanupReceipt | None) -> str:
    if receipt is None:
        return "unavailable"
    if receipt.complete:
        return "confirmed"
    return (
        f"unconfirmed (identity={receipt.identity_confirmed_before_stop}, "
        f"stop={receipt.stop_command}, stopped={receipt.stopped_confirmed}, "
        f"zero_sessions={receipt.zero_sessions_confirmed}, termination={receipt.termination_confirmed}, "
        f"client_reaped={receipt.client_reaped}, readers_closed={receipt.readers_closed}, "
        f"deadline_met={receipt.deadline_met}, interrupted={receipt.interrupted}, "
        f"errors={len(receipt.errors)})"
    )


def print_result(result: AdaptiveResult) -> None:
    print(f"Outcome {result.status}, elapsed {result.duration_seconds:.2f} seconds")
    print(
        f"Primary outcome {known(result.primary_status)}, cancelled={result.cancelled}, "
        f"verification_level={result.verification_level}, "
        f"independently_verified={result.independently_verified}"
    )
    usage = result.budget_usage
    print(
        f"Budget usage generated={known(usage.generated_tokens)}/{result.budgets.max_task_generated_tokens}, "
        f"observed_generated={usage.observed_generated_tokens}, observed_steps={usage.observed_steps}, "
        f"peak_context={known(usage.peak_context_estimate)}, partial={result.usage_partial}"
    )
    if exhausted := result.exhausted_budget:
        print(
            f"Budget exhausted {exhausted.budget_type}, observed={exhausted.observed}, "
            f"limit={exhausted.limit}, boundary={exhausted.boundary}, "
            f"lower_bound={exhausted.observation_is_lower_bound}"
        )
    if unavailable := result.unavailable_budget:
        print(
            f"Budget unavailable {', '.join(unavailable.budget_types)}, "
            f"metrics={', '.join(unavailable.unavailable_metrics)}, reason={unavailable.reason}"
        )

    for index, attempt in enumerate(result.attempts, start=1):
        print(
            f"Attempt {index} worker {attempt.worker.name}, ID {attempt.worker.sandbox_id}"
        )
        if (agent := attempt.agent) is not None:
            session = agent.events.session_id
            print(
                f"  Agent outcome {agent.termination_reason}, session={known(ascii(session) if session is not None else None)}, "
                f"returncode={known(agent.returncode)}, protocol_complete={agent.protocol_complete}, "
                f"protocol_error={known(agent.events.protocol_error)}, runner_error_recorded={agent.error is not None}"
            )
            agent_usage = agent.events.budget_usage
            print(
                f"  Agent usage generated={known(agent_usage.generated_tokens)}/{agent.budgets.max_attempt_generated_tokens}, "
                f"steps={agent_usage.observed_steps}/{agent.budgets.max_steps}, "
                f"peak_context={known(agent_usage.peak_context_estimate)}"
            )
        else:
            print("  Agent outcome unavailable, session=unavailable")
        if (staging := attempt.settings_staging) is not None:
            print(
                f"  Runtime settings {staging.status}, returncode={known(staging.returncode)}"
            )
        print(f"  Artifact set SHA-256 {known(attempt.artifact_sha256)}")
        print(
            f"  Cleanup starter={cleanup_summary(attempt.starter_cleanup)}, "
            f"settings={cleanup_summary(attempt.settings_cleanup)}, "
            f"agent={cleanup_summary(attempt.agent_cleanup)}, recovery={cleanup_summary(attempt.recovery_cleanup)}"
        )
        for check in (*attempt.canonical, *attempt.requirements):
            label = (
                f"canonical check {check.canonical_check}"
                if check.canonical_check is not None
                else f"requirement {known(check.requirement_id)}"
            )
            probe = check.operation
            print(
                f"  Verification {label}, status={check.status}, execution={check.execution_outcome}, "
                f"operation={probe.status}, returncode={known(probe.returncode)}, "
                f"completion={known(check.completion)}, artifact={check.artifact_sha256}, "
                f"worker_id={known(probe.sandbox_id)}, cleanup={cleanup_summary(check.cleanup)}"
            )

    for entry in result.lifecycle:
        print(
            f"Journal {entry.journal_id} {entry.operation}, required_state={entry.worker_completion}, "
            f"resolved={entry.resolved}, issues={len(entry.issues)}"
        )
        print_workers(entry.workers)
    if (failure := result.failure) is not None:
        timeout = (
            f", operation_timeout={failure.operation_timeout_seconds:.2f}s"
            if failure.operation_timeout_seconds is not None
            else ""
        )
        print(
            f"Execution failure phase={failure.phase}, operation={failure.operation}, "
            f"category={failure.category}, reason={failure.reason}, "
            f"task_remaining={failure.task_remaining_seconds:.2f}s{timeout}"
        )
    elif result.error is not None:
        print("Execution error recorded")
    if result.correction_blocked is not None:
        print(f"Correction blocked {result.correction_blocked}")
    if result.accepted_artifacts is not None:
        print(f"Accepted artifact set SHA-256 {result.accepted_artifacts.sha256}")


def main() -> int:
    task = replace(
        load_task(CASE / "task.json"),
        verification_commands=(
            python_requirement_command(VALUES + ERRORS, setup=IMPORTS),
        ),
        requirements=(
            RequirementDefinition(
                "values",
                "Handle negative and fractional values and one-shot iterators.",
                python_requirement_command(VALUES, setup=IMPORTS),
            ),
            RequirementDefinition(
                "errors",
                "Reject division by zero and empty input.",
                python_requirement_command(ERRORS, setup=IMPORTS),
            ),
        ),
        agent_timeout_seconds=150,
        task_timeout_seconds=420,
    )
    starters = {
        name: (CASE / "start" / name).read_bytes()
        for name in ("calculator.py", "smoke.py")
    }
    initial, correction = provision_agents()
    result = TaskExecutor().execute_adaptive(
        task,
        artifact_paths=frozenset({"calculator.py"}),
        starters=starters,
        verifier_setup=VerifierSetup({}),
        initial_worker=initial,
        correction_worker=correction,
        settings=RuntimeSettings(thinking="off", profile="python-lightweight"),
    )
    print_result(result)
    return 1 if result.accepted_artifacts is None else 0


if __name__ == "__main__":
    raise SystemExit(main())
