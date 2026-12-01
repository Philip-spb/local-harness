"""Run benchmark-only adaptive arms with the existing standalone client."""

import argparse
import base64
import fcntl
import hashlib
import json
import os
import signal
import subprocess
import sys
import time
import uuid
import zlib
from dataclasses import asdict
from pathlib import Path

OUT = Path(__file__).resolve().parent
sys.path.insert(0, str(OUT.parent / "ornith-execution-analysis"))
from decode_trace import decode_trace
from pilot import CANCEL, HTTP, IMAGE, SBX, bench, confirmed_stop, now

from local_harness.budget import BudgetLimits
from local_harness.preflight import PreflightError, client_env, inspect_sandbox
from local_harness.process import Cancelled, DeadlineExpired, remaining
from local_harness.runner import RunnerConfig, run
from local_harness.task import VerificationCommand, load_task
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
TRACE = (OUT.parent / "ornith-execution-analysis/trace_guest.py").read_bytes()
READER = """
import base64, os, stat, sys, zlib
flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
fd = os.open('/', flags)
for component in ('home', 'agent', 'workspace', 'benchmark-case'):
    parent = fd
    try:
        fd = os.open(component, flags, dir_fd=parent)
    finally:
        os.close(parent)
os.fchdir(fd)
os.close(fd)
script = zlib.decompress(base64.b64decode(sys.argv.pop(1)))
with os.fdopen(os.open(sys.argv[1], os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), 'rb') as f:
    s = os.fstat(f.fileno())
    if not stat.S_ISREG(s.st_mode) or s.st_nlink != 1 or s.st_size > 8192:
        raise ValueError('artifact type or size rejected')
exec(compile(script, '<operator trace>', 'exec'))
"""
STAGE = """
import base64, json, pathlib, sys
root = pathlib.Path('benchmark-case')
root.mkdir()
for name, data in json.loads(sys.argv[1]).items():
    (root / name).write_bytes(base64.b64decode(data, validate=True))
if sys.argv[2]:
    p = pathlib.Path.home() / '.config/opencode/opencode.json'
    with p.open('x') as out:
        out.write(sys.argv[2])
"""


class PilotFailure(RuntimeError):
    """Stop the arm after a failed operational check."""


def require(condition, reason):
    if not condition:
        raise PilotFailure(reason)


def json_write(path, data):
    temporary = path.with_suffix(".tmp")
    temporary.write_text(json.dumps(data, indent=2) + "\n")
    temporary.replace(path)


def cmd(deadline, *argv, timeout=30, env=None):
    return subprocess.run(
        argv,
        check=True,
        capture_output=True,
        text=True,
        stdin=subprocess.DEVNULL,
        timeout=min(timeout, remaining(deadline, CANCEL)),
        env=env,
    ).stdout


def config(worker, workdir=bench.WORKDIR, timeout=TASK_SECONDS):
    return RunnerConfig(
        sandbox=worker, workdir=workdir, timeout_seconds=timeout, budgets=LIMITS
    )


def guest(worker, deadline, code, *args):
    return verify(
        VerificationCommand(("/usr/local/bin/python3", "-I", "-B", "-c", code, *args)),
        config(worker, bench.ROOT),
        execution_deadline=deadline,
        cancel=CANCEL,
    )


def facts(check):
    return {
        key: value
        for key, value in asdict(check).items()
        if key not in {"stdout", "stderr"}
    }


def audit(deadline, worker, expected):
    rules = json.loads(cmd(deadline, *SBX, "policy", "ls", worker, "--json"))["rules"]
    require(
        any(
            rule["id"] == "default-deny-all"
            and rule["decision"] == "deny"
            and rule["status"] == "active"
            and rule["resources"] == ["**"]
            for rule in rules
        ),
        "missing global network deny",
    )
    allows = [
        rule
        for rule in rules
        if rule["decision"] == "allow"
        and not rule["resource_type"].startswith("filesystem:")
    ]
    require(len(allows) == len(expected), "unexpected egress allowance")
    for method, path in expected:
        require(
            sum(
                rule["resource_type"] == "http"
                and rule["scope"] == f"sandbox:{worker}"
                and rule["status"] == "active"
                and rule["methods"] == [method]
                and rule["http_targets"] == [{"host": "localhost:11434", "path": path}]
                and rule["resources"] == ["localhost:11434"]
                for rule in allows
            )
            == 1,
            "unexpected Ollama route policy",
        )


def provision(deadline, workers, role, network):
    worker = f"orn-adapt-{role}-{uuid.uuid4().hex[:8]}"
    workers[worker] = {"role": role}
    cmd(
        deadline,
        *SBX,
        "create",
        "--name",
        worker,
        "--cpus",
        "2",
        "--memory",
        "2g",
        "--skills",
        "off",
        "--static-mcp",
        "none",
        "./kits/opencode",
        timeout=120,
        env={**os.environ, "SBX_KIT_BUILDER": "sandbox"},
    )
    workers[worker]["created"] = True
    audit(deadline, worker, ())
    if network:
        for method, path in HTTP:
            cmd(
                deadline,
                *SBX,
                "policy",
                "allow",
                "network",
                "--sandbox",
                worker,
                "--method",
                method,
                "--path",
                path,
                "localhost:11434",
            )
    audit(deadline, worker, HTTP if network else ())
    info = json.loads(cmd(deadline, *SBX, "inspect", worker, "--json"))
    if info.get("mcp_mode") is None:
        cmd(deadline, *SBX, "exec", worker, "--", "/bin/true")
    inspect_sandbox(worker, deadline, CANCEL, client_env())
    require(info["image_digest"] == IMAGE, "unexpected kit image")
    require((info["cpus"], info["memory"]) == (2, "2g"), "unexpected worker resources")
    return worker


def stage(worker, deadline, files, overlay, evidence):
    payload = json.dumps(
        {name: base64.b64encode(raw).decode() for name, raw in files.items()}
    )
    check = guest(worker, deadline, STAGE, payload, overlay)
    evidence["setup"] = facts(check)
    require(
        check.status == "passed" and not check.cleanup_error, f"staging {check.status}"
    )


def stop(worker, workers):
    try:
        confirmed_stop(worker)
        workers[worker]["final_state"] = "stopped"
    except (RuntimeError, ValueError, OSError, subprocess.SubprocessError) as exc:
        workers[worker].pop("final_state", None)
        workers[worker]["cleanup_error"] = str(exc)[:512]
        raise


def candidate(worker, deadline, module, session, row, profile_hash):
    script = base64.b64encode(zlib.compress(TRACE)).decode()
    check = guest(worker, deadline, READER, script, module, session, "source")
    row["recovery"] = facts(check)
    require(
        check.status == "passed"
        and not check.stdout_truncated
        and not check.cleanup_error,
        "artifact or evidence recovery rejected",
    )
    trace = decode_trace(check.stdout)
    source = trace.pop("source")
    require(
        trace["workspace_instruction_hashes"] == [profile_hash], "instruction mismatch"
    )
    require(source is not None, "artifact recovery rejected")
    raw = base64.b64decode(source, validate=True)
    require(
        len(raw) <= 8192 and hashlib.sha256(raw).hexdigest() == trace["source_sha256"],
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
    try:
        stage(worker, deadline, {module: raw}, "", evidence)
        check = verify(
            command, config(worker), execution_deadline=deadline, cancel=CANCEL
        )
        evidence.update(facts(check))
        require(
            not check.cleanup_error and check.sandbox_stop != "failed",
            "verification cleanup failed",
        )
        require(check.status in {"passed", "mismatch"}, f"verification {check.status}")
        require(
            not check.stdout_truncated and not check.stderr_truncated,
            "verification output exceeded bounds",
        )
        return check.status
    finally:
        stop(worker, workers)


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
    try:
        stage(worker, deadline, files, "" if thinking else OVERLAY, row)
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
        agent = run(
            prompt,
            config(worker, timeout=initial_cap),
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
        require(
            not agent.cleanup_error and agent.sandbox_stop != "failed",
            "agent cleanup failed",
        )
        require(
            not events.protocol_error
            and not events.invalid_records
            and not events.agent_error,
            "agent stream integrity or provider error",
        )
        if agent.termination_reason == "cancelled":
            raise Cancelled
        if not normal and agent.termination_reason not in {
            "timeout",
            "budget_exhausted",
        }:
            raise PilotFailure(f"agent {agent.termination_reason}")
        require(
            normal or agent.sandbox_stop == "succeeded", "missing interruption cleanup"
        )
        require(events.session_id is not None, "missing bound session")
    finally:
        stop(worker, workers)
    if agent.termination_reason == "budget_exhausted":
        return None, "budget_exhausted"
    workers[worker].pop("final_state", None)
    try:
        raw = candidate(
            worker, deadline, module, events.session_id, row, data["profile_sha256"]
        )
    finally:
        stop(worker, workers)
    row["artifact_changed"] = raw != files[module]
    status = verify_candidate(
        deadline, workers, task.verification_commands[0], module, raw, row
    )
    row["functional_acceptance"] = status
    return raw, status


def run_arm(case, arm):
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
    except Cancelled:
        data["status"] = "cancelled"
    except DeadlineExpired:
        data["status"] = "deadline"
    except (
        PilotFailure,
        PreflightError,
        AssertionError,
        ValueError,
        OSError,
        subprocess.SubprocessError,
    ) as exc:
        data.update(status="operational_failure", error=str(exc)[:512])
    finally:
        for worker, state in data["workers"].items():
            if state.get("created") and state.get("final_state") != "stopped":
                try:
                    stop(worker, data["workers"])
                except (RuntimeError, ValueError, OSError, subprocess.SubprocessError):
                    data["status"] = "cleanup_failure"
        data["total_seconds"] = time.monotonic() - start
        data["finished_at"] = now()
        data["final_functional_acceptance"] = (
            True
            if data.get("status") == "passed"
            else False
            if data.get("status") == "mismatch"
            else None
        )
        json_write(OUT / f"{case}-{arm}.json", data)
    return data


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--phase", choices=("regression", "pilot", "all"), default="all"
    )
    args = parser.parse_args()
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: CANCEL.set())
    lock_path = Path.home() / ".local-harness-benchmark/lock"
    with lock_path.open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        for case in PLAN:
            if (args.phase == "regression" and case != "calculator") or (
                args.phase == "pilot" and case == "calculator"
            ):
                continue
            for arm in "ABC":
                if CANCEL.is_set():
                    return
                path = OUT / f"{case}-{arm}.json"
                if path.exists():
                    result = json.loads(path.read_text())
                else:
                    print(now(), "starting", case, arm, flush=True)
                    result = run_arm(case, arm)
                    print(now(), case, arm, result["status"], flush=True)
                if case == "calculator":
                    require(
                        result["status"] == "passed",
                        f"calculator regression {arm} failed",
                    )


if __name__ == "__main__":
    main()
