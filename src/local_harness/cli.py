"""Command-line entry point."""

import argparse
import json
import os
import signal
import stat
import sys
from dataclasses import asdict, fields
from threading import Event

from ._workers.artifacts import MAX_BYTES, MAX_FILES, valid_artifact_name
from .artifact_runtime import VerifierSetup, _stage_command
from .budget import BudgetLimits
from .executor import AdaptiveAttempt, AdaptiveResult, AdaptiveWorker, TaskExecutor
from .process import CleanupReceipt
from .requirements import VerificationEvidence
from .runner import RunnerConfig, RunResult, run
from .runtime_settings import RuntimeSettings
from .task import load_task
from .verification import VerificationResult

_ADAPTIVE_EXIT_CODES = {
    "functional_checks_passed": 0,
    "recovered_artifacts_passed": 0,
    "attempts_exhausted": 3,
    "budget_exhausted": 4,
    "timeout": 124,
    "cancelled": 130,
}


def _adaptive_arguments(parser: argparse.ArgumentParser) -> None:
    group = parser.add_argument_group("adaptive execution")
    group.add_argument(
        "--adaptive", action="store_true", help="use adaptive execution with --task"
    )
    group.add_argument(
        "--initial-worker",
        action="append",
        nargs=2,
        metavar=("NAME", "ID"),
        help="recorded initial worker",
    )
    group.add_argument(
        "--correction-worker",
        action="append",
        nargs=2,
        metavar=("NAME", "ID"),
        help="recorded correction worker",
    )
    group.add_argument(
        "--artifact",
        action="append",
        metavar="NAME",
        help="required guest file to recover (repeatable)",
    )
    group.add_argument(
        "--starter",
        action="append",
        nargs=2,
        metavar=("NAME", "PATH"),
        help="trusted host file to stage for the agent (repeatable)",
    )
    group.add_argument(
        "--verifier-fixture",
        action="append",
        nargs=2,
        metavar=("NAME", "PATH"),
        help="trusted host file to stage for verification (repeatable)",
    )
    group.add_argument(
        "--verifier-image-digest",
        metavar="SHA256",
        help="operator-audited cached image digest for the verifier and recorded workers",
    )
    group.add_argument("--thinking", choices=("default", "off"))
    group.add_argument("--profile", choices=("none", "python-lightweight"))


def _parse_args(parser: argparse.ArgumentParser) -> argparse.Namespace:
    argv = sys.argv[1:]
    options = argv[: argv.index("--")] if "--" in argv else argv
    # Keep the existing unique abbreviations of --adaptive, starting at --ad.
    if not any(
        arg.startswith("--ad") and "--adaptive".startswith(arg.partition("=")[0])
        for arg in options
    ):
        parser.set_defaults(adaptive=False)
        parser.epilog = "Use --adaptive --help to see adaptive execution options."
        args, extra = parser.parse_known_args(argv)
        if not extra:
            return args
        # Diagnose adaptive options supplied without the mode switch.
    _adaptive_arguments(parser)
    return parser.parse_args(argv)


def _validate_mode(args: argparse.Namespace, parser: argparse.ArgumentParser) -> None:
    if args.adaptive:
        for option, workers in (
            ("--initial-worker", args.initial_worker),
            ("--correction-worker", args.correction_worker),
        ):
            if workers and len(workers) > 1:
                parser.error(f"{option} may only be specified once")
        if args.task is None:
            parser.error("--adaptive requires --task")
        if args.initial_worker is None or not args.artifact:
            parser.error(
                "--adaptive requires --initial-worker and at least one --artifact"
            )
        if args.sandbox is not None or args.workdir is not None:
            parser.error(
                "--adaptive uses recorded workers and a fixed workspace; omit --sandbox and --workdir"
            )
    elif any(
        getattr(args, name, None) is not None
        for name in (
            "initial_worker",
            "correction_worker",
            "artifact",
            "starter",
            "verifier_fixture",
            "verifier_image_digest",
            "thinking",
            "profile",
        )
    ):
        parser.error(
            "adaptive worker, artifact, fixture and settings options require --adaptive"
        )
    if args.task is not None and args.timeout is not None:
        parser.error(
            "--timeout applies to prompt mode; set agent_timeout_seconds in the task"
        )


def _trusted_files(entries: list[list[str]], option: str) -> dict[str, bytes]:
    names = {name for name, _ in entries}
    if (
        len(entries) > MAX_FILES
        or len(names) != len(entries)
        or not all(valid_artifact_name(name) for name in names)
    ):
        raise ValueError(f"{option} requires unique flat filenames (up to {MAX_FILES})")
    files = {}
    for name, path in entries:
        try:
            # Opening nonblocking lets us reject a FIFO without waiting for a writer.
            fd = os.open(path, os.O_RDONLY | os.O_NONBLOCK)
            try:
                if not stat.S_ISREG(os.fstat(fd).st_mode):
                    raise ValueError(f"{option} requires a regular host file")
                with os.fdopen(fd, "rb", closefd=False) as file:
                    data = file.read(MAX_BYTES + 1)
            finally:
                os.close(fd)
        except OSError as exc:
            raise ValueError(f"{option} could not read a trusted host file") from exc
        if len(data) > MAX_BYTES:
            raise ValueError(f"{option} files may contain at most {MAX_BYTES} bytes")
        files[name] = data
    return files


def _execute_adaptive(
    args: argparse.Namespace, config: RunnerConfig, cancel: Event
) -> AdaptiveResult:
    task = load_task(args.task, require_regular=True)
    if args.correction_worker and (task.max_attempts < 2 or not task.requirements):
        raise ValueError(
            "--correction-worker requires max_attempts >= 2 and task requirements"
        )
    artifact_paths = frozenset(args.artifact)
    if len(artifact_paths) != len(args.artifact):
        raise ValueError("--artifact names must be unique")
    defaults = RuntimeSettings()
    settings = RuntimeSettings(
        thinking=args.thinking or defaults.thinking,
        profile=args.profile or defaults.profile,
    )
    fixtures = _trusted_files(args.verifier_fixture or [], "--verifier-fixture")
    setup = (
        VerifierSetup(fixtures)
        if args.verifier_image_digest is None
        else VerifierSetup(fixtures, image_digest=args.verifier_image_digest)
    )
    initial = AdaptiveWorker(*args.initial_worker[0], image_digest=setup.image_digest)
    correction = (
        AdaptiveWorker(*args.correction_worker[0], image_digest=setup.image_digest)
        if args.correction_worker
        else None
    )
    # Check the smallest possible verifier payload before running any worker.
    _stage_command(dict.fromkeys(artifact_paths, b"") | fixtures)
    return TaskExecutor(config).execute_adaptive(
        task,
        artifact_paths=artifact_paths,
        starters=_trusted_files(args.starter or [], "--starter"),
        verifier_setup=setup,
        initial_worker=initial,
        correction_worker=correction,
        settings=settings,
        cancel=cancel,
    )


def _cleanup_summary(receipt: CleanupReceipt | None) -> dict[str, object] | None:
    if receipt is None:
        return None
    return {
        "sandbox_id": receipt.sandbox_id,
        "complete": receipt.complete,
        "identity_confirmed_before_stop": receipt.identity_confirmed_before_stop,
        "stop_command": receipt.stop_command,
        "stopped_confirmed": receipt.stopped_confirmed,
        "zero_sessions_confirmed": receipt.zero_sessions_confirmed,
        "termination_confirmed": receipt.termination_confirmed,
        "client_reaped": receipt.client_reaped,
        "readers_closed": receipt.readers_closed,
        "deadline_met": receipt.deadline_met,
        "interrupted": receipt.interrupted,
        "error_count": len(receipt.errors),
    }


def _operation_summary(result: VerificationResult | RunResult) -> dict[str, object]:
    return {
        "returncode": result.returncode,
        "duration_seconds": result.duration_seconds,
        "sandbox_id": result.sandbox_id,
        "sandbox_stop": result.sandbox_stop,
        "error_recorded": result.error is not None,
        "cleanup_error_recorded": result.cleanup_error is not None,
    }


def _check_summary(check: VerificationResult | None) -> dict[str, object] | None:
    if check is None:
        return None
    return {
        **_operation_summary(check),
        "status": check.status,
        "stdout_matched": check.stdout_matched,
    }


def _evidence_summary(evidence: VerificationEvidence) -> dict[str, object]:
    return {
        "canonical_check": evidence.canonical_check,
        "requirement_id": evidence.requirement_id,
        "artifact_sha256": evidence.artifact_sha256,
        "verification_sha256": evidence.verification_sha256,
        "status": evidence.status,
        "execution_outcome": evidence.execution_outcome,
        "completion": evidence.completion,
        "cancelled": evidence.cancelled,
        "operation": _check_summary(evidence.operation),
        "cleanup": _cleanup_summary(evidence.cleanup),
        "verification_level": evidence.verification_level,
        "independently_verified": evidence.independently_verified,
    }


def _agent_summary(agent: RunResult | None) -> dict[str, object] | None:
    if agent is None:
        return None
    events = agent.events
    return {
        **_operation_summary(agent),
        "termination_reason": agent.termination_reason,
        "protocol_complete": agent.protocol_complete,
        "session_id_recorded": events.session_id is not None,
        "protocol_error_recorded": events.protocol_error is not None,
        "agent_error_recorded": events.agent_error is not None,
        "invalid_records": events.invalid_records,
        "accepted_steps": events.accepted_steps,
        "tokens": asdict(events.tokens),
        "observed_tokens": asdict(events.observed_tokens),
        "missing_token_fields": events.missing_token_fields,
        "malformed_token_fields": events.malformed_token_fields,
        "budget_usage": asdict(events.budget_usage),
        "prior_task_generated_tokens": agent.prior_task_generated_tokens,
        "budget_enforcement_seconds": agent.budget_enforcement_seconds,
    }


def _attempt_summary(attempt: AdaptiveAttempt, number: int) -> dict[str, object]:
    return {
        "number": number,
        "worker": asdict(attempt.worker),
        "agent": _agent_summary(attempt.agent),
        "settings_staging": _check_summary(attempt.settings_staging),
        "starter_cleanup": _cleanup_summary(attempt.starter_cleanup),
        "settings_cleanup": _cleanup_summary(attempt.settings_cleanup),
        "agent_cleanup": _cleanup_summary(attempt.agent_cleanup),
        "recovery_cleanup": _cleanup_summary(attempt.recovery_cleanup),
        "artifact_sha256": attempt.artifact_sha256,
        "canonical": [_evidence_summary(check) for check in attempt.canonical],
        "requirements": [_evidence_summary(check) for check in attempt.requirements],
    }


def _adaptive_summary(result: AdaptiveResult) -> dict[str, object]:
    # Allowlist fields. The runtime keeps raw guest data for API callers and
    # journal resolution, including within nested cleanup diagnostics.
    return {
        "task_id": result.task_id,
        "status": result.status,
        "primary_status": result.primary_status,
        "cancelled": result.cancelled,
        "verification_level": result.verification_level,
        "independently_verified": result.independently_verified,
        "artifact_sha256": result.artifact_sha256,
        "accepted_artifact_sha256": (
            result.accepted_artifacts.sha256 if result.accepted_artifacts else None
        ),
        "recovery_occurred": result.recovery_occurred,
        "correction_occurred": result.correction_occurred,
        "correction_blocked": result.correction_blocked,
        "duration_seconds": result.duration_seconds,
        "tokens": asdict(result.tokens),
        "observed_tokens": asdict(result.observed_tokens),
        "budgets": asdict(result.budgets),
        "budget_usage": asdict(result.budget_usage),
        "usage_partial": result.usage_partial,
        "history_truncated": result.history_truncated,
        "exhausted_budget": asdict(result.exhausted_budget)
        if result.exhausted_budget
        else None,
        "unavailable_budget": asdict(result.unavailable_budget)
        if result.unavailable_budget
        else None,
        "failure": asdict(result.failure) if result.failure else None,
        "error_recorded": result.error is not None,
        "attempts": [
            _attempt_summary(attempt, number)
            for number, attempt in enumerate(result.attempts, 1)
        ],
        "lifecycle": [
            {
                "operation": entry.operation,
                "journal_id": entry.journal_id,
                "worker_completion": entry.worker_completion,
                "resolved": entry.resolved,
                "issue_count": len(entry.issues),
                "workers": {
                    name: {
                        "sandbox_id": state.get("sandbox_id"),
                        "expected_image": state.get("expected_image"),
                        "final_state": state.get("final_state"),
                        "creation_attempted": bool(state.get("creation_attempted")),
                        "creation_unconfirmed": bool(state.get("creation_unconfirmed")),
                        "cleanup_unresolved": bool(state.get("cleanup_unresolved")),
                        "cleanup_error_count": len(state.get("cleanup_errors", ())),
                    }
                    for name, state in entry.workers.items()
                },
            }
            for entry in result.lifecycle
        ],
    }


def main() -> int:
    defaults = RunnerConfig()
    parser = argparse.ArgumentParser(
        description="Run an OpenCode prompt or verify a task in a sandbox."
    )
    parser.add_argument("--sandbox")
    parser.add_argument("--workdir")
    parser.add_argument("--model", default=defaults.model)
    parser.add_argument("--timeout", type=float, metavar="SECONDS")
    for field in fields(BudgetLimits):
        parser.add_argument(
            "--" + field.name.replace("_", "-"),
            type=int,
            default=getattr(defaults.budgets, field.name),
        )
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("prompt", nargs="?")
    mode.add_argument("--task", metavar="FILE", help="execute a trusted JSON task")
    args = _parse_args(parser)
    _validate_mode(args, parser)
    cancel = Event()
    previous = {
        sig: signal.signal(sig, lambda *_: cancel.set())
        for sig in (signal.SIGINT, signal.SIGTERM)
    }
    try:
        config = RunnerConfig(
            defaults.sandbox if args.sandbox is None else args.sandbox,
            defaults.workdir if args.workdir is None else args.workdir,
            args.model,
            defaults.timeout_seconds if args.timeout is None else args.timeout,
            BudgetLimits(
                **{
                    field.name: getattr(args, field.name)
                    for field in fields(BudgetLimits)
                }
            ),
        )
        if args.adaptive:
            adaptive = _execute_adaptive(args, config, cancel)
            print(json.dumps(_adaptive_summary(adaptive), ensure_ascii=True))
            return _ADAPTIVE_EXIT_CODES.get(adaptive.status, 1)
        if args.task is None:
            result = run(args.prompt, config, cancel=cancel)
            status = result.termination_reason
        else:
            result = TaskExecutor(config).execute(load_task(args.task), cancel=cancel)
            status = result.status
    except ValueError as exc:
        parser.error(str(exc))
    finally:
        for sig, handler in previous.items():
            signal.signal(sig, handler)
    print(json.dumps(asdict(result), ensure_ascii=True))
    return {
        "completed": 0,
        "functional_checks_passed": 0,
        "timeout": 124,
        "cancelled": 130,
    }.get(status, 1)
