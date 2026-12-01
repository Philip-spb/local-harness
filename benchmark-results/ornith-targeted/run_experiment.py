"""Recheck fixed historical snapshots and run the paired correction experiment."""

import argparse
import base64
import fcntl
import hashlib
import json
import signal
import subprocess
import sys
import time
import zlib
from collections.abc import Callable
from dataclasses import asdict
from pathlib import Path

OUT = Path(__file__).resolve().parent
HISTORY = OUT.parent / "ornith-adaptive"
sys.path.insert(0, str(HISTORY))
import run_pilot as pilot
from requirements import CHECKS

from local_harness.process import Cancelled, DeadlineExpired, remaining
from local_harness.runner import run
from local_harness.task import TaskDefinition, VerificationCommand, load_task
from local_harness.verification import verify

CORRECTION_SECONDS = 300
PROBE_GUARD = """\
import os, signal, sys
sys.path.insert(0, os.getcwd())
signal.signal(signal.SIGALRM, lambda *_: os._exit(1))
signal.alarm(3)
"""
# Read from the same open descriptor that was checked by the historical reader.
READ_BYTES = base64.b64encode(
    zlib.compress(b"""
with os.fdopen(os.open(sys.argv[1], os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), 'rb') as stream:
    info = os.fstat(stream.fileno())
    if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or info.st_size > 8192:
        raise ValueError('artifact type or size rejected')
    data = stream.read(8193)
    if len(data) > 8192:
        raise ValueError('artifact size rejected')
    print(base64.b64encode(zlib.compress(data)).decode('ascii'))
""")
).decode("ascii")


def sha(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def probe_sha(case: str) -> str:
    return sha(json.dumps(CHECKS[case]).encode())


def starter_sha(task_path: Path) -> str:
    return sha(
        json.dumps(
            {
                file.name: file.read_text()
                for file in sorted((task_path.parent / "start").glob("*.py"))
            },
            ensure_ascii=True,
        ).encode()
    )


def recover(worker: str, deadline: float, module: str, evidence: dict) -> bytes:
    check = pilot.guest(worker, deadline, pilot.READER, READ_BYTES, module)
    evidence.update(pilot.facts(check))
    pilot.require(
        check.status == "passed"
        and not check.stdout_truncated
        and not check.cleanup_error,
        "bounded artifact recovery failed",
    )
    decoder = zlib.decompressobj()
    raw = decoder.decompress(
        base64.b64decode(check.stdout.strip(), validate=True), 8193
    )
    pilot.require(
        len(raw) <= 8192 and decoder.eof and not decoder.unused_data,
        "invalid artifact envelope",
    )
    return raw


def stage_candidate(
    worker: str, deadline: float, module: str, raw: bytes, evidence: dict
) -> None:
    # Keep each encoded argument below the harness argv limit.
    payload = json.dumps({module: base64.b64encode(raw).decode()})
    chunks = [payload[index : index + 4096] for index in range(0, len(payload), 4096)]
    script = "import sys\nsys.argv[1:] = [''.join(sys.argv[1:]), '']\n" + pilot.STAGE
    result = pilot.guest(worker, deadline, script, *chunks)
    evidence["setup"] = pilot.facts(result)
    pilot.require(
        result.status == "passed" and not result.cleanup_error, "staging failed"
    )


def assess(
    case: str,
    task: TaskDefinition,
    module: str,
    raw: bytes,
    workers: dict,
    evidence: dict,
    *,
    continue_after_canonical_timeout: bool = False,
) -> None:
    deadline = time.monotonic() + 180
    worker = pilot.provision(deadline, workers, "verify", False)
    canonical = {"worker": worker, "independently_verified": False}
    evidence["verification"] = canonical
    try:
        stage_candidate(worker, deadline, module, raw, canonical)
        check = verify(
            task.verification_commands[0],
            pilot.config(worker),
            execution_deadline=deadline,
            cancel=pilot.CANCEL,
        )
        canonical.update(pilot.facts(check))
        pilot.require(
            (
                check.status in {"passed", "mismatch"}
                or (
                    continue_after_canonical_timeout
                    and check.status == "timeout"
                    and check.sandbox_stop == "succeeded"
                )
            )
            and not check.cleanup_error
            and not check.stdout_truncated
            and not check.stderr_truncated,
            f"canonical verification {check.status}",
        )
        evidence["canonical"] = check.status
    finally:
        pilot.stop(worker, workers)
    remaining(deadline, pilot.CANCEL)
    worker = pilot.provision(deadline, workers, "requirements", False)
    evidence["requirement_worker"] = worker
    evidence["probe_sha256"] = probe_sha(case)
    evidence["requirements"] = results = {}
    evidence["requirement_checks"] = details = {}
    try:
        stage_candidate(worker, deadline, module, raw, evidence)
        setup, probes = CHECKS[case]
        for check_id, (_, body) in probes.items():
            command = VerificationCommand(
                (
                    "/usr/local/bin/python3",
                    "-I",
                    "-B",
                    "-c",
                    PROBE_GUARD + setup + body,
                ),
                timeout_seconds=20,
            )
            check = verify(
                command,
                pilot.config(worker),
                execution_deadline=deadline,
                cancel=pilot.CANCEL,
            )
            details[check_id] = pilot.facts(check)
            pilot.require(
                check.status in {"passed", "mismatch"}
                and not check.cleanup_error
                and not check.stdout_truncated
                and not check.stderr_truncated,
                f"probe {check_id} had an operational failure",
            )
            results[check_id] = "pass" if check.status == "passed" else "fail"
    finally:
        pilot.stop(worker, workers)


def feedback(case: str, arm: str, outcomes: dict) -> str:
    module, summary = pilot.PLAN[case]
    message = (
        f"\n\nThe current {module} failed check {case}.canonical. "
        f"Review these requirements from the task: {summary}. "
    )
    if arm != "A":
        message += (
            "\n"
            + "\n".join(
                f"{check_id} — {description} — {outcomes[check_id]}"
                for check_id, (description, _) in CHECKS[case][1].items()
            )
            + "\n"
        )
    return message + "Correct the implementation and stop after the public smoke check."


def correction_prompt(case: str, arm: str, task: TaskDefinition, baseline: dict) -> str:
    return f"{task.description}\n\n{task.implementation_prompt}" + feedback(
        case, arm, baseline["requirements"]
    )


def snapshot(
    case: str, source: str, task: TaskDefinition, path: Path, evidence: dict
) -> bytes:
    module, _ = pilot.PLAN[case]
    origin = HISTORY / f"{case}-{source}.json"
    history = json.loads(origin.read_text())
    row = history["sessions"][0]
    worker = row["verification"]["worker"]
    expected = row["trace"]["source_sha256"]
    task_path = pilot.bench.CASES / case / "task.json"
    hashes = {
        "task_sha256": sha(task_path.read_bytes()),
        "profile_sha256": sha(pilot.PROFILE.read_bytes()),
        "starting_files_sha256": starter_sha(task_path),
    }
    pilot.require(
        all(history[key] == digest for key, digest in hashes.items()),
        "task, profile or starter differs from historical experiment",
    )
    pilot.require(row["functional_acceptance"] == "mismatch", "origin did not fail")
    evidence.update(
        case=case,
        origin=str(origin.relative_to(OUT.parent.parent)),
        origin_session=0,
        origin_worker=row["worker"],
        recovery_worker=worker,
        sha256=expected,
        **hashes,
    )
    if path.exists():
        raw = path.read_bytes()
    else:
        deadline = time.monotonic() + 45
        workers = {worker: {"role": "historical-verifier"}}
        evidence["historical_worker"] = workers[worker]
        pilot.confirmed_stop(worker)
        pilot.audit(deadline, worker, ())
        try:
            raw = recover(worker, deadline, module, evidence.setdefault("recovery", {}))
        finally:
            pilot.stop(worker, workers)
        pilot.require(sha(raw) == expected, "historical artifact digest mismatch")
        with path.open("xb") as file:
            file.write(raw)
    pilot.require(sha(raw) == expected, "snapshot digest mismatch")
    assess(case, task, module, raw, evidence["workers"], evidence["before"])
    pilot.require(
        evidence["before"]["canonical"] == "mismatch", "snapshot did not fail"
    )
    return raw


def preload(deadline: float) -> None:
    load = json.loads(
        pilot.cmd(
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
    pilot.require(
        load.get("done") is True
        and not load.get("response")
        and not load.get("eval_count"),
        "unexpected Ollama preload response",
    )
    pilot.require(
        any(
            "ornith-1.5:9b" in line and "49152" in line
            for line in pilot.cmd(deadline, "ollama", "ps").splitlines()
        ),
        "unexpected Ollama model context",
    )


def correct(
    case: str, arm: str, task: TaskDefinition, raw: bytes, baseline: dict, row: dict
) -> None:
    module, _ = pilot.PLAN[case]
    root = pilot.bench.CASES / case / "start"
    profile = pilot.PROFILE.read_bytes()
    files = {path.name: path.read_bytes() for path in sorted(root.glob("*.py"))}
    files.update({module: raw, "AGENTS.md": profile})
    row.update(
        snapshot_sha256=sha(raw),
        before=baseline,
        thinking=arm == "C",
        correction_seconds=CORRECTION_SECONDS,
        limits=asdict(pilot.LIMITS),
    )
    workers = row["workers"]
    deadline = time.monotonic() + 180
    worker = pilot.provision(deadline, workers, "targeted", True)
    row["agent_worker"] = worker
    try:
        pilot.stage(worker, deadline, files, "" if arm == "C" else pilot.OVERLAY, row)
        preload(deadline)
        prompt = correction_prompt(case, arm, task, baseline)
        row["prompt_sha256"] = sha(prompt.encode())
        started = time.monotonic()
        agent = run(
            prompt,
            pilot.config(worker, timeout=CORRECTION_SECONDS),
            execution_deadline=started + CORRECTION_SECONDS,
            cancel=pilot.CANCEL,
        )
        events = agent.events
        row.update(
            termination_reason=agent.termination_reason,
            timeout=agent.termination_reason == "timeout",
            normal_protocol_completion=(
                agent.termination_reason == "completed"
                and agent.protocol_complete
                and events.finish_reason == "stop"
                and agent.returncode == 0
            ),
            protocol_complete=agent.protocol_complete,
            returncode=agent.returncode,
            agent_seconds=agent.duration_seconds,
            agent_steps=events.accepted_steps,
            usage=asdict(events.budget_usage),
            finish_reason=events.finish_reason,
            tool_errors=events.tool_errors,
            tool_calls=len(events.tool_calls) + events.omitted_tool_calls,
            generated_tokens=events.budget_usage.generated_tokens
            if events.accepted_steps
            else None,
            budget_unavailable=asdict(agent.unavailable_budget)
            if agent.unavailable_budget
            else None,
            budget_exhausted=asdict(agent.exhausted_budget)
            if agent.exhausted_budget
            else None,
            sandbox_stop=agent.sandbox_stop,
            cleanup_error=agent.cleanup_error,
            protocol_error=events.protocol_error,
            invalid_records=events.invalid_records,
        )
    finally:
        pilot.stop(worker, workers)
    if agent.termination_reason == "cancelled":
        raise Cancelled
    deadline = time.monotonic() + 45
    workers[worker].pop("final_state")
    try:
        corrected = recover(worker, deadline, module, row.setdefault("recovery", {}))
        row["first_edit_seconds"] = None
        row["first_edit_basis"] = "completed OpenCode write/edit tool timestamp"
        if events.session_id:
            try:
                traced = pilot.candidate(
                    worker,
                    deadline,
                    module,
                    events.session_id,
                    row.setdefault("edit_evidence", {}),
                    sha(profile),
                )
                pilot.require(
                    traced == corrected, "trace and recovered artifact disagree"
                )
                row["first_edit_seconds"] = row["edit_evidence"]["trace"][
                    "first_direct_edit_s"
                ]
            except (ValueError, KeyError, pilot.PilotFailure):
                row["edit_trace_unavailable"] = True
    finally:
        pilot.stop(worker, workers)
    row.update(artifact_changed=corrected != raw, artifact_sha256=sha(corrected))
    score(case, task, module, corrected, row)


def score(
    case: str, task: TaskDefinition, module: str, corrected: bytes, row: dict
) -> None:
    after = row["after"] = {}
    assess(case, task, module, corrected, row["workers"], after)
    row["successful_correction"] = after["canonical"] == "passed"
    row["regressions"] = [
        check_id
        for check_id, outcome in row["before"]["requirements"].items()
        if outcome == "pass" and after["requirements"][check_id] == "fail"
    ]


def rescore(case: str, task: TaskDefinition, path: Path, row: dict) -> None:
    start = time.monotonic()
    module, _ = pilot.PLAN[case]
    worker = row["agent_worker"]
    workers = row["workers"]
    pilot.confirmed_stop(worker)
    workers[worker].pop("final_state")
    try:
        corrected = recover(
            worker, start + 45, module, row.setdefault("rescoring_recovery", {})
        )
    finally:
        pilot.stop(worker, workers)
    pilot.require(
        sha(corrected) == row["artifact_sha256"], "recovered artifact changed"
    )
    row["prior_assessment"] = {
        key: row.pop(key)
        for key in ("status", "error", "error_type", "after", "prior_assessment")
        if key in row
    }
    row["prior_assessment"]["elapsed_seconds"] = row["elapsed_seconds"]
    try:
        score(case, task, module, corrected, row)
        row["status"] = "scored"
    except (RuntimeError, ValueError, OSError, subprocess.SubprocessError) as exc:
        row.update(status="operational_failure", error_type=type(exc).__name__)
        raise
    finally:
        row["rescoring_seconds"] = time.monotonic() - start
        row["elapsed_seconds"] += row["rescoring_seconds"]
        row["finished_at"] = pilot.now()
        pilot.json_write(path, row)


def record[RecordResult](
    path: Path, data: dict, action: Callable[..., RecordResult], *args: object
) -> RecordResult:
    start = time.monotonic()
    data.update(started_at=pilot.now(), independently_verified=False, workers={})
    try:
        result = action(*args, data)
        data["status"] = "scored"
        return result
    except Cancelled:
        data["status"] = "cancelled"
        raise
    except DeadlineExpired:
        data["status"] = "operator_deadline"
        raise
    except (
        pilot.PilotFailure,
        pilot.PreflightError,
        OSError,
        ValueError,
        subprocess.SubprocessError,
    ) as exc:
        data.update(status="operational_failure", error_type=type(exc).__name__)
        if isinstance(exc, pilot.PilotFailure):
            data["error"] = str(exc)
        raise
    finally:
        for worker, state in data["workers"].items():
            if state.get("final_state") != "stopped":
                try:
                    pilot.stop(worker, data["workers"])
                except (RuntimeError, ValueError, OSError, subprocess.SubprocessError):
                    data["status"] = "cleanup_failure"
        data.update(elapsed_seconds=time.monotonic() - start, finished_at=pilot.now())
        pilot.json_write(path, data)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--phase", choices=("initial", "remaining"), default="initial")
    parser.add_argument(
        "--rescore", action="store_true", help="retry artifact assessment only"
    )
    args = parser.parse_args()
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: pilot.CANCEL.set())
    lock_path = Path.home() / ".local-harness-benchmark/lock"
    lock_path.parent.mkdir(mode=0o700, exist_ok=True)
    with lock_path.open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        snapshots = {}
        for case in CHECKS:
            task = load_task(pilot.bench.CASES / case / "task.json")
            for source in "BC":
                key = f"{case}-{source}"
                path = OUT / f"{key}.snapshot.json"
                artifact = OUT / f"{key}.snapshot"
                if (
                    not path.exists()
                    or json.loads(path.read_text())
                    .get("before", {})
                    .get("probe_sha256")
                    != probe_sha(case)
                    or json.loads(path.read_text())["status"] != "scored"
                ):
                    print(pilot.now(), "confirming", key, flush=True)
                    record(path, {"before": {}}, snapshot, case, source, task, artifact)
                data = json.loads(path.read_text())
                raw = artifact.read_bytes()
                pilot.require(sha(raw) == data["sha256"], "snapshot changed")
                pilot.require(
                    len(task.verification_commands) == 1, "unexpected canonical count"
                )
                task_path = pilot.bench.CASES / case / "task.json"
                pilot.require(
                    sha(task_path.read_bytes()) == data["task_sha256"]
                    and sha(pilot.PROFILE.read_bytes()) == data["profile_sha256"]
                    and starter_sha(task_path) == data["starting_files_sha256"],
                    "task, profile or starter changed since snapshot confirmation",
                )
                snapshots[case, source] = raw, data["before"], task
        source = "B" if args.phase == "initial" else "C"
        for index, case in enumerate(CHECKS):
            order = "ABC" if (index == 0) == (source == "B") else "CBA"
            raw, baseline, task = snapshots[case, source]
            for position, arm in enumerate(order, 1):
                path = OUT / f"{case}-{source}-{arm}.json"
                if path.exists():
                    recorded = json.loads(path.read_text())
                    pilot.require(
                        recorded["snapshot_sha256"] == sha(raw)
                        and recorded["before"] == baseline
                        and recorded["order"] == position
                        and recorded["thinking"] == (arm == "C")
                        and recorded["correction_seconds"] == CORRECTION_SECONDS
                        and recorded["limits"] == asdict(pilot.LIMITS)
                        and recorded["prompt_sha256"]
                        == sha(correction_prompt(case, arm, task, baseline).encode()),
                        f"recorded conditions differ in {path.name}",
                    )
                    if recorded["status"] != "scored":
                        pilot.require(
                            args.rescore
                            and recorded["status"] == "operational_failure"
                            and "artifact_sha256" in recorded,
                            f"review prior operational failure in {path.name}",
                        )
                        print(pilot.now(), "rescoring", path.name, flush=True)
                        rescore(case, task, path, recorded)
                    continue
                print(pilot.now(), "starting", case, source, arm, flush=True)
                row = {"case": case, "snapshot": source, "arm": arm, "order": position}
                record(path, row, correct, case, arm, task, raw, baseline)
                print(
                    pilot.now(),
                    case,
                    arm,
                    row["termination_reason"],
                    row["after"]["canonical"],
                    flush=True,
                )


if __name__ == "__main__":
    main()
