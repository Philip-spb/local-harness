"""Run benchmark-only adaptive arms with the existing standalone client."""

import argparse
import hashlib
import json
import signal
import subprocess
import sys
import time
from dataclasses import asdict
from pathlib import Path

OUT = Path(__file__).resolve().parent
sys.path[:0] = [str(OUT.parent), str(OUT.parent / "ornith-execution-analysis")]
from benchmark_support.artifacts import decode_artifact
from benchmark_support.lifecycle import invoke_client, journaled, publish_record, seal
from benchmark_support.output import OutputDirectory, benchmark_lock
from benchmark_support.sandbox import (  # noqa: F401 - shared sibling entry points
    CANCEL,
    IMAGE,
    PilotFailure,
    checked_workload,
    cleanup_confirmed,
    cleanup_workers,
    command,
    provision,
    require,
    stop,
    stop_after,
)
from benchmark_support.transport import (
    ARTIFACT_CAPTURE,
    ARTIFACT_SOURCE,
    RECOVER,
    STAGE,
    TRACE_CAPTURE,
    packed_script,
    stage_args,
    unpack_recovery,
)
from decode_trace import decode_trace
from pilot import bench, now

from local_harness.budget import BudgetLimits
from local_harness.preflight import PreflightError
from local_harness.process import Cancelled, DeadlineExpired
from local_harness.runner import RunnerConfig, run
from local_harness.task import MAX_OUTPUT_BYTES, VerificationCommand, load_task
from local_harness.verification import verify

PLAN = {
    "calculator": (
        "calculator.py",
        "operations and whitespace, malformed input, and division by zero",
    ),
    "csv-parser": (
        "inventory.py",
        "strict CSV, exact header, and invalid or duplicate records, including whitespace and ASCII-only quantities",
    ),
    "async-rate-limiter": (
        "limiter.py",
        "sliding-window expiry, rechecking after early wake, cancellation, concurrent waiters, and constructor validation",
    ),
}
LIMITS = BudgetLimits(
    context_soft_limit=49152, max_steps=64, max_task_generated_tokens=8192
)
TASK_SECONDS = 600
INITIAL_SECONDS = 180
VERIFY_RESERVE = 45
PROFILE = bench.PROFILES / "python-lightweight" / "AGENTS.md"
OVERLAY = (OUT.parent / "ornith-no-thinking/opencode.json").read_text()
TRACE = (
    ARTIFACT_SOURCE
    + "\n"
    + (OUT.parent / "ornith-execution-analysis/trace_guest.py").read_text()
)


def cmd(deadline, *argv, timeout=30):
    return command(deadline, argv, timeout=timeout).decode()


def config(worker, sandbox_id, workdir=bench.WORKDIR, timeout=TASK_SECONDS):
    return RunnerConfig(
        sandbox=worker,
        sandbox_id=sandbox_id,
        workdir=workdir,
        timeout_seconds=timeout,
        budgets=LIMITS,
    )


def guest(
    worker,
    deadline,
    code,
    *args,
    sandbox_id,
    workdir=bench.ROOT,
    timeout=30,
    capture=MAX_OUTPUT_BYTES,
):
    return invoke_client(
        verify,
        VerificationCommand(
            ("/usr/local/bin/python3", "-I", "-B", "-c", code, *args),
            timeout_seconds=timeout,
        ),
        config(worker, sandbox_id, workdir),
        capture_limit=capture,
        execution_deadline=deadline,
        cancel=CANCEL,
    )


def facts(check):
    return {
        key: value
        for key, value in asdict(check).items()
        if key not in {"stdout", "stderr"}
    }


def check_outcome(check):
    if check.status == "cancelled":
        raise Cancelled
    return (
        not check.cleanup_error
        and check.sandbox_stop != "failed"
        and not check.stdout_truncated
        and not check.stderr_truncated
    )


def stage(worker, deadline, files, overlay, evidence, *, sandbox_id):
    check = guest(
        worker, deadline, STAGE, *stage_args(files, overlay), sandbox_id=sandbox_id
    )
    evidence["setup"] = facts(check)
    require(
        check_outcome(check) and check.status == "passed", f"staging {check.status}"
    )


def recover(worker, deadline, module, evidence, *, sandbox_id):
    check = guest(
        worker,
        deadline,
        RECOVER,
        module,
        sandbox_id=sandbox_id,
        capture=ARTIFACT_CAPTURE,
    )
    evidence.update(facts(check))
    require(
        check_outcome(check) and check.status == "passed",
        "bounded artifact recovery failed",
    )
    return unpack_recovery(check.stdout)


def trace_source(worker, deadline, module, session, *, sandbox_id, timeout=30):
    check = guest(
        worker,
        deadline,
        *packed_script(TRACE, module, session, "source"),
        sandbox_id=sandbox_id,
        workdir=bench.WORKDIR,
        timeout=timeout,
        capture=TRACE_CAPTURE,
    )
    require(
        check_outcome(check) and check.status == "passed",
        "artifact or evidence recovery rejected",
    )
    return check


def candidate(worker, deadline, module, session, row, profile_hash, *, sandbox_id):
    check = trace_source(worker, deadline, module, session, sandbox_id=sandbox_id)
    row["recovery"] = facts(check)
    trace = decode_trace(check.stdout)
    source = trace.pop("source")
    require(
        trace["workspace_instruction_hashes"] == [profile_hash], "instruction mismatch"
    )
    require(source is not None, "artifact recovery rejected")
    raw = decode_artifact(source)
    require(
        hashlib.sha256(raw).hexdigest() == trace["source_sha256"],
        "artifact length or digest mismatch",
    )
    row["trace"] = {
        key: trace[key]
        for key in (
            "first_direct_edit_s",
            "last_direct_edit_s",
            "source_mtime_s",
            "source_sha256",
            "source_syntax_valid",
            "truncated",
        )
    }
    row["reasoning_parts"] = sum(part["type"] == "reasoning" for part in trace["parts"])
    row["shell_failures"] = sum(
        tool["shell_exit"] not in (0, None) for tool in trace["tools"]
    )
    return raw


def verify_candidate(deadline, workers, command, module, raw, row):
    worker = provision(deadline, workers, "verify", False)
    evidence = {"worker": worker, "independently_verified": False}
    row["verification"] = evidence
    sandbox_id = workers[worker]["sandbox_id"]
    with stop_after(worker, workers):
        stage(worker, deadline, {module: raw}, "", evidence, sandbox_id=sandbox_id)
        check = invoke_client(
            verify,
            command,
            config(worker, sandbox_id),
            execution_deadline=deadline,
            cancel=CANCEL,
        )
        evidence.update(facts(check))
        if check.status in {"passed", "mismatch"}:
            row["functional_acceptance"] = check.status
        require(check_outcome(check), "verification cleanup failed")
        require(check.status in {"passed", "mismatch"}, f"verification {check.status}")
        return check.status


def require_agent(agent, *, recovery_outcomes=frozenset({"timeout"})):
    if agent.termination_reason == "cancelled":
        raise Cancelled
    events = agent.events
    normal = (
        agent.termination_reason == "completed"
        and agent.protocol_complete
        and events.finish_reason == "stop"
        and agent.returncode == 0
    )
    interrupted = (
        agent.termination_reason in recovery_outcomes
        and agent.sandbox_stop == "succeeded"
    )
    require(
        (normal or interrupted)
        and agent.returncode is not None
        and agent.sandbox_stop != "failed"
        and not agent.cleanup_error
        and not events.protocol_error
        and not events.invalid_records
        and not events.agent_error
        and bool(events.session_id),
        f"ineligible agent outcome or cleanup: {agent.termination_reason}",
    )


def run_session(
    deadline,
    data,
    task,
    files,
    module,
    *,
    correction=False,
    thinking=False,
    prior=0,
    initial_cap=TASK_SECONDS,
    feedback="",
):
    workers = data["workers"]
    worker = provision(deadline, workers, "fix" if correction else "initial", True)
    row = {"worker": worker, "thinking": thinking, "correction": correction}
    data["sessions"].append(row)
    sandbox_id = workers[worker]["sandbox_id"]
    with stop_after(worker, workers):
        stage(
            worker,
            deadline,
            files,
            "" if thinking else OVERLAY,
            row,
            sandbox_id=sandbox_id,
        )
        load = json.loads(
            cmd(
                deadline,
                "curl",
                "--noproxy",
                "*",
                "-fsS",
                "--max-time",
                "75",
                "-H",
                "Content-Type: application/json",
                "--data",
                '{"model":"ornith-1.5:9b","keep_alive":"5m","options":{"num_ctx":49152}}',
                "http://127.0.0.1:11434/api/generate",
                timeout=76,
            )
        )
        require(
            load.get("done") is True
            and not load.get("response")
            and not load.get("eval_count"),
            "unexpected Ollama preload response",
        )
        row["model_residency"] = cmd(deadline, "ollama", "ps")
        require(
            any(
                "ornith-1.5:9b" in line and "49152" in line
                for line in row["model_residency"].splitlines()
            ),
            "unexpected Ollama context",
        )
        prompt = f"{task.description}\n\n{task.implementation_prompt}{feedback}"
        started = time.monotonic()
        agent = invoke_client(
            run,
            prompt,
            config(worker, sandbox_id, timeout=initial_cap),
            cancel=CANCEL,
            execution_deadline=deadline - VERIFY_RESERVE,
            prior_task_generated_tokens=prior,
        )
        events = agent.events
        normal = (
            agent.termination_reason == "completed"
            and agent.protocol_complete
            and events.finish_reason == "stop"
            and agent.returncode == 0
        )
        row.update(
            task_start_offset_s=started - (deadline - TASK_SECONDS),
            normal_protocol_completion=normal,
            duration_seconds=agent.duration_seconds,
            termination_reason=agent.termination_reason,
            returncode=agent.returncode,
            protocol_complete=agent.protocol_complete,
            protocol_error=events.protocol_error,
            invalid_records=events.invalid_records,
            agent_steps=events.accepted_steps,
            tool_calls=len(events.tool_calls) + events.omitted_tool_calls,
            tool_errors=events.tool_errors,
            generated_tokens=events.budget_usage.generated_tokens
            if events.accepted_steps
            else None,
            budget_exhausted=asdict(agent.exhausted_budget)
            if agent.exhausted_budget
            else None,
            budget_unavailable=asdict(agent.unavailable_budget)
            if agent.unavailable_budget
            else None,
            cleanup_error=agent.cleanup_error,
            sandbox_stop=agent.sandbox_stop,
            error=agent.error,
        )
        require_agent(agent, recovery_outcomes={"timeout", "budget_exhausted"})
    if agent.termination_reason == "budget_exhausted":
        return None, "budget_exhausted"
    checked_workload(deadline, worker, workers[worker], stopped=True)
    with stop_after(worker, workers):
        raw = candidate(
            worker,
            deadline,
            module,
            events.session_id,
            row,
            data["profile_sha256"],
            sandbox_id=sandbox_id,
        )
    row["artifact_changed"] = raw != files[module]
    status = verify_candidate(
        deadline, workers, task.verification_commands[0], module, raw, row
    )
    row["functional_acceptance"] = status
    return raw, status


@journaled("adaptive arm")
def run_arm(case, arm, output):
    module, requirements = PLAN[case]
    case_dir = bench.CASES / case
    task_path = case_dir / "task.json"
    task = load_task(task_path)
    files = {
        path.name: path.read_bytes()
        for path in sorted((case_dir / "start").glob("*.py"))
    }
    profile = PROFILE.read_bytes()
    data = {
        "case": case,
        "arm": arm,
        "started_at": now(),
        "sessions": [],
        "workers": {},
        "independently_verified": False,
        "task_sha256": hashlib.sha256(task_path.read_bytes()).hexdigest(),
        "profile_sha256": hashlib.sha256(profile).hexdigest(),
        "starting_files_sha256": hashlib.sha256(
            json.dumps(
                {name: raw.decode() for name, raw in files.items()}, ensure_ascii=True
            ).encode()
        ).hexdigest(),
        "limits": asdict(LIMITS),
        "task_seconds": TASK_SECONDS,
        "initial_cap": TASK_SECONDS - VERIFY_RESERVE if arm == "A" else INITIAL_SECONDS,
        "verification_reserve_seconds": VERIFY_RESERVE,
    }
    historical = json.loads(
        (OUT.parent / "ornith-lightweight" / f"{case}-B.json").read_text()
    )
    for key in ("task_sha256", "profile_sha256", "starting_files_sha256"):
        require(historical[key] == data[key], f"{key} differs from historical case")
    require(len(task.verification_commands) == 1, "unexpected canonical check count")
    start = time.monotonic()
    deadline = start + TASK_SECONDS
    try:
        base = {**files, "AGENTS.md": profile}
        raw, status = run_session(
            deadline, data, task, base, module, initial_cap=data["initial_cap"]
        )
        data["first_attempt_acceptance"] = status
        data["status"] = status
        if status == "mismatch" and arm in {"B", "C"}:
            prior = data["sessions"][0]["generated_tokens"]
            if prior is None or prior >= LIMITS.max_task_generated_tokens:
                data["correction_skipped"] = (
                    "generation_allowance_unavailable_or_exhausted"
                )
            elif time.monotonic() >= deadline - VERIFY_RESERVE:
                data["correction_skipped"] = "insufficient_task_time"
            else:
                check_id = f"{case}.canonical"
                feedback = (
                    f"\n\nThe current {module} failed check {check_id}. "
                    f"Review these requirements from the task: {requirements}. "
                    "Correct the implementation and stop after the public smoke check."
                )
                data["correction_check_id"] = check_id
                _, data["status"] = run_session(
                    deadline,
                    data,
                    task,
                    {**base, module: raw},
                    module,
                    correction=True,
                    thinking=arm == "C",
                    prior=prior,
                    feedback=feedback,
                )
                data["correction_acceptance"] = data["status"]
    except (Cancelled, KeyboardInterrupt):
        data["status"] = "cancelled"
    except DeadlineExpired:
        data["status"] = "deadline"
    except (
        PilotFailure,
        PreflightError,
        AssertionError,
        OSError,
        ValueError,
        TypeError,
        KeyError,
        RecursionError,
        subprocess.SubprocessError,
    ) as exc:
        data.update(status="operational_failure", error=str(exc)[:512])
    finally:
        cleanup_workers(data)
        data["total_seconds"] = time.monotonic() - start
        data["finished_at"] = now()
        verdict = data.get("status")
        if data["sessions"]:
            verdict = data["sessions"][-1].get("functional_acceptance", verdict)
        data["final_functional_acceptance"] = {"passed": True, "mismatch": False}.get(
            verdict
        )
        seal(data)
        publish_record(output, f"{case}-{arm}.json", data)
    return data


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--phase", choices=("regression", "pilot", "all"), default="all"
    )
    parser.add_argument("--output-dir", type=Path, required=True)
    args = parser.parse_args()
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: CANCEL.set())
    with OutputDirectory(args.output_dir) as output, benchmark_lock(output):
        for case in PLAN:
            for arm in "ABC":
                name = f"{case}-{arm}.json"
                if output.exists(name):
                    require(
                        cleanup_confirmed(output.read_json(name)),
                        f"sandbox cleanup unresolved for {name}",
                    )
        for case in PLAN:
            if (args.phase == "regression" and case != "calculator") or (
                args.phase == "pilot" and case == "calculator"
            ):
                continue
            for arm in "ABC":
                if CANCEL.is_set():
                    return
                name = f"{case}-{arm}.json"
                if output.exists(name):
                    result = output.read_json(name)
                    require(
                        result.get("status")
                        in {"passed", "mismatch", "budget_exhausted"},
                        f"review incomplete or failed record {name}",
                    )
                else:
                    print(now(), "starting", case, arm, flush=True)
                    result = run_arm(case, arm, output)
                    print(now(), case, arm, result["status"], flush=True)
                require(
                    cleanup_confirmed(result), f"sandbox cleanup unresolved for {name}"
                )
                if case == "calculator":
                    require(
                        result["status"] == "passed",
                        f"calculator regression {arm} failed",
                    )


if __name__ == "__main__":
    main()
