"""Run one case against a fresh, operator-provisioned Python kit sandbox."""

import argparse
import hashlib
import json
import signal
import subprocess
import sys
import time
from dataclasses import asdict, replace
from pathlib import Path
from threading import Event

from local_harness.budget import BudgetLimits, BudgetUsage
from local_harness.events import TokenUsage
from local_harness.executor import AttemptResult, TaskExecutor
from local_harness.preflight import PreflightError, valid_sandbox_id
from local_harness.process import Cancelled, DeadlineExpired, remaining
from local_harness.runner import RunnerConfig, run
from local_harness.task import TaskDefinition, VerificationCommand, load_task
from local_harness.verification import VerificationResult, verify

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "benchmark-results"))
from benchmark_support.lifecycle import (
    ACTIVE,
    case_clients_finished,
    client_finished,
    enroll,
    invoke_client,
    note_issue,
    operation,
    publish_record,
)
from benchmark_support.output import OutputDirectory, benchmark_lock
from benchmark_support.sandbox import (
    CANCEL,
    check_daemon,
    inspect_identity,
    inventory_id,
)
from benchmark_support.sandbox import stop as stop_worker

CASES = Path(__file__).resolve().parent / "cases"
PROFILES = Path(__file__).resolve().parents[1] / "profiles"
PROFILE_NAMES = ("python-lightweight",)
MODELS = {"ornith": "ollama/ornith-1.5:9b", "qwen": "ollama/qwen3.5:9b"}
ROOT = "/home/agent/workspace"
WORKDIR = f"{ROOT}/benchmark-case"
LIMITS = BudgetLimits(max_task_generated_tokens=8192)
SETUP = """
import json
import sys
from pathlib import Path

workspace = Path("benchmark-case")
workspace.mkdir()
for name, contents in json.loads(sys.argv[1]).items():
    (workspace / name).write_text(contents, encoding="utf-8")
"""


def standalone(
    task: TaskDefinition, config: RunnerConfig, cancel: Event | None
) -> tuple[str, list[AttemptResult]]:
    deadline = time.monotonic() + task.task_timeout_seconds
    agent = invoke_client(
        run,
        f"{task.description}\n\n{task.implementation_prompt}",
        replace(config, timeout_seconds=task.agent_timeout_seconds),
        execution_deadline=deadline,
        cancel=cancel,
        observe_only=True,
    )
    attempt = AttemptResult(1, agent)
    if not client_finished(vars(agent)):
        return "cleanup_failed", [attempt]
    if agent.termination_reason in ("timeout", "cancelled"):
        return agent.termination_reason, [attempt]
    if agent.termination_reason != "completed" or agent.events.finish_reason != "stop":
        return "agent_failed", [attempt]

    for command in task.verification_commands:
        check = invoke_client(
            verify, command, config, execution_deadline=deadline, cancel=cancel
        )
        attempt.verification.append(check)
        if not client_finished(vars(check)):
            return "cleanup_failed", [attempt]
        if check.status in ("timeout", "cancelled"):
            return check.status, [attempt]
        if check.status not in ("passed", "mismatch"):
            return "verification_error", [attempt]
    try:
        remaining(deadline, cancel)
    except Cancelled:
        return "cancelled", [attempt]
    except DeadlineExpired:
        return "timeout", [attempt]
    passed = all(check.status == "passed" for check in attempt.verification)
    return ("functional_checks_passed" if passed else "attempts_exhausted"), [attempt]


def outcome(status: str, attempts: list[AttemptResult]) -> str:
    if status == "functional_checks_passed":
        return "success"
    if status == "attempts_exhausted":
        return "functional_mismatch"
    if status in ("timeout", "cancelled", "budget_exhausted"):
        return status
    if status == "agent_failed" and attempts:
        agent = attempts[-1].agent
        if agent.termination_reason in ("truncated", "content_filter") or (
            agent.events.finish_reason in ("length", "content-filter")
        ):
            return "agent_limit"
        if agent.termination_reason in ("preflight_error", "launch_error", "io_error"):
            return "infrastructure_error"
        if agent.termination_reason == "invalid_output":
            return "protocol_error"
        return "agent_or_provider_error"
    return "infrastructure_or_accounting_error"


def metrics(attempts: list[AttemptResult]) -> dict[str, object]:
    usage = BudgetUsage()
    counters = tuple(asdict(TokenUsage()))
    totals: dict[str, int | None] = {key: None for key in counters}
    observed = dict.fromkeys(counters, 0)
    for index, attempt in enumerate(attempts):
        events = attempt.agent.events
        usage.merge(events.budget_usage)
        for key in counters:
            observed[key] += getattr(events.observed_tokens, key)
            before = totals[key]
            current = getattr(events.tokens, key) if events.accepted_steps else None
            if index == 0:
                totals[key] = current
            else:
                totals[key] = (
                    None if before is None or current is None else before + current
                )
    return {
        "attempt_count": len(attempts),
        "agent_steps": sum(a.agent.events.accepted_steps for a in attempts),
        "tool_calls": sum(
            len(a.agent.events.tool_calls) + a.agent.events.omitted_tool_calls
            for a in attempts
        ),
        "tool_errors": sum(a.agent.events.tool_errors for a in attempts),
        "tool_errors_in_completed_sessions": sum(
            a.agent.events.tool_errors
            for a in attempts
            if a.agent.termination_reason == "completed" and a.agent.protocol_complete
        ),
        "tokens": totals,
        "observed_tokens": observed,
        "budget_usage": asdict(usage) if usage.observed_steps else None,
        "execution_seconds": sum(a.agent.duration_seconds for a in attempts),
        "verification_seconds": sum(
            c.duration_seconds for a in attempts for c in a.verification
        ),
    }


def stop(name: str, sandbox_id: str | None) -> dict[str, object]:
    active = ACTIVE.get()
    state = active.workers.get(name) if active is not None else None
    if state is None:
        state = {"sandbox_id": sandbox_id}
    try:
        if state.get("sandbox_id") != sandbox_id:
            raise PreflightError("benchmark case cleanup identity changed")
        stop_worker(name, {name: state})
    except (
        RuntimeError,
        PreflightError,
        DeadlineExpired,
        OSError,
        ValueError,
        RecursionError,
        subprocess.SubprocessError,
        KeyboardInterrupt,
    ) as exc:
        note_issue("benchmark case sandbox stop could not be confirmed")
        return {
            "status": "failed",
            "identity_unresolved": True,
            "error": (str(exc) or type(exc).__name__)[:1024],
        }
    return {"status": "succeeded", "returncode": 0}


def owns_guest(setup: VerificationResult) -> bool:
    # A rejected preflight can identify an unrelated or unsafe sandbox.
    return setup.status in ("passed", "mismatch", "io_error", "client_error") or (
        setup.sandbox_stop != "not_requested"
    )


def run_case(
    case: Path,
    model: str,
    mode: str,
    sandbox: str,
    *,
    cancel: Event | None = None,
    profile: str | None = None,
    sandbox_id: str | None = None,
) -> dict[str, object]:
    task_path = case / "task.json"
    task = load_task(task_path)
    files = {
        file.name: file.read_text(encoding="utf-8")
        for file in sorted((case / "start").glob("*.py"))
    }
    payload = json.dumps(files, ensure_ascii=True)
    staged = files.copy()
    profile_hash = None
    if profile is not None:
        if profile not in PROFILE_NAMES:
            raise ValueError(f"unknown benchmark profile: {profile}")
        content = (PROFILES / profile / "AGENTS.md").read_bytes()
        staged["AGENTS.md"] = content.decode("utf-8")
        profile_hash = hashlib.sha256(content).hexdigest()
    config = RunnerConfig(
        sandbox=sandbox,
        sandbox_id=sandbox_id,
        model=model,
        workdir=WORKDIR,
        budgets=LIMITS,
    )
    start = time.monotonic()
    setup = invoke_client(
        verify,
        VerificationCommand(
            (
                "/usr/local/bin/python3",
                "-I",
                "-B",
                "-c",
                SETUP,
                json.dumps(staged, ensure_ascii=True),
            )
        ),
        replace(config, workdir=ROOT),
        cancel=cancel,
    )
    if sandbox_id is None:
        sandbox_id = setup.sandbox_id
        config = replace(config, sandbox_id=sandbox_id)
    attempts: list[AttemptResult] = []
    status = setup.status if setup.status in ("timeout", "cancelled") else "setup_error"
    error = None
    exhausted = None
    unavailable = None
    cleanup: dict[str, object] = {"status": "not_requested"}
    try:
        if setup.status == "passed" and client_finished(vars(setup)):
            if mode == "standalone":
                status, attempts = standalone(task, config, cancel)
            else:
                result = TaskExecutor(config).execute(task, cancel=cancel)
                status, attempts, error = result.status, result.attempts, result.error
                exhausted, unavailable = (
                    result.exhausted_budget,
                    result.unavailable_budget,
                )
    except KeyboardInterrupt:
        status = "cancelled"
    finally:
        if owns_guest(setup):
            cleanup = stop(sandbox, sandbox_id)

    passed = status == "functional_checks_passed"
    scored = {"functional_checks_passed": True, "attempts_exhausted": False}
    record = {
        "schema_version": 1,
        "case": task.task_id,
        "sandbox": sandbox,
        "sandbox_id": sandbox_id,
        "model": model,
        "mode": mode,
        "profile": profile,
        "profile_sha256": profile_hash,
        "task_sha256": hashlib.sha256(task_path.read_bytes()).hexdigest(),
        "starting_files_sha256": hashlib.sha256(payload.encode()).hexdigest(),
        "status": status,
        "outcome": outcome(status, attempts),
        "error": error,
        "functional_pass": scored.get(status),
        "first_attempt_success": (
            True
            if passed and len(attempts) == 1
            else False
            if attempts
            and any(c.status == "mismatch" for c in attempts[0].verification)
            else None
        ),
        "final_success": passed,
        "verification_level": "shared_sandbox",
        "independently_verified": False,
        "limits": {
            "task_timeout_seconds": task.task_timeout_seconds,
            "agent_timeout_seconds": task.agent_timeout_seconds,
            "attempt_limit": task.max_attempts if mode == "harness" else 1,
            "reactive_budgets_enforced": mode == "harness",
            "reactive_budget_targets": asdict(LIMITS),
        },
        "exhausted_budget": asdict(exhausted) if exhausted is not None else None,
        "unavailable_budget": asdict(unavailable) if unavailable is not None else None,
        "duration_seconds": time.monotonic() - start,
        "setup": asdict(setup),
        "cleanup": cleanup,
        "attempts": [asdict(attempt) for attempt in attempts],
        **metrics(attempts),
    }
    if not case_clients_finished(record):
        note_issue("benchmark case has unconfirmed local client cleanup")
    return record


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("case", choices=sorted(path.name for path in CASES.iterdir()))
    parser.add_argument("--model", required=True, choices=MODELS)
    parser.add_argument("--mode", required=True, choices=("standalone", "harness"))
    parser.add_argument(
        "--fresh-sandbox", required=True, help="dedicated unused sandbox"
    )
    parser.add_argument(
        "--output", required=True, type=Path, help="new JSON result file"
    )
    parser.add_argument("--profile", choices=PROFILE_NAMES)
    parser.add_argument("--sandbox-id", help=argparse.SUPPRESS)
    args = parser.parse_args()
    from benchmark_support.output import state_directory

    state = state_directory()
    state.mkdir(mode=0o700, exist_ok=True)
    name_hash = hashlib.sha256(args.fresh_sandbox.encode()).hexdigest()
    claim = state / name_hash
    cancel = CANCEL
    cancel.clear()
    previous = {
        sig: signal.signal(sig, lambda *_: cancel.set())
        for sig in (signal.SIGINT, signal.SIGTERM)
    }
    try:
        with (
            OutputDirectory(args.output.absolute().parent) as output,
            benchmark_lock(output),
        ):
            if claim.exists():
                parser.error("sandbox name already used by the benchmark")
            if output.exists(args.output.name):
                parser.error("benchmark output already exists")
            with operation(f"benchmark case {args.case}"):
                deadline = time.monotonic() + 15
                check_daemon(deadline, cancel)
                sandbox_id = inventory_id(deadline, args.fresh_sandbox, cancel)
                if not valid_sandbox_id(sandbox_id) or args.sandbox_id not in (
                    None,
                    sandbox_id,
                ):
                    parser.error("sandbox identity is unconfirmed")
                report = inspect_identity(
                    deadline, args.fresh_sandbox, sandbox_id, cancel=cancel
                )
                worker_state = {
                    "sandbox_id": sandbox_id,
                    "expected_image": report["image_digest"],
                }
                enroll(args.fresh_sandbox, worker_state, phase="operator-provisioned")
                claim.touch(mode=0o600, exist_ok=False)
                result = run_case(
                    CASES / args.case,
                    MODELS[args.model],
                    args.mode,
                    args.fresh_sandbox,
                    cancel=cancel,
                    profile=args.profile,
                    sandbox_id=sandbox_id,
                )
                publish_record(output, args.output.name, result)
    finally:
        for sig, handler in previous.items():
            signal.signal(sig, handler)
    print(f"{result['status']} → {args.output}")
    return (
        0
        if result["final_success"] and result["cleanup"]["status"] == "succeeded"
        else 1
    )


if __name__ == "__main__":
    raise SystemExit(main())
