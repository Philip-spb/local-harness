"""Collect stopped-run traces and score isolated historical candidate snapshots."""

import base64
import fcntl
import hashlib
import json
import uuid
from pathlib import Path

from pilot import (
    CANCEL,
    OUT,
    TraceExtractionError,
    audit,
    bench,
    collect,
    confirmed_stop,
    inspect,
    provision,
    record,
)

from local_harness.runner import RunnerConfig
from local_harness.task import VerificationCommand, load_task
from local_harness.verification import verify

HISTORY = OUT.parent / "ornith-lightweight"
EARLIER = OUT.parent / "ornith-2026-12-01"
CASE_MODULES = {"csv-parser": "inventory.py", "async-rate-limiter": "limiter.py"}


def failure_kind(stderr):
    lines = stderr.rstrip("\n").splitlines()
    if not lines:
        return None
    final_line = lines[-1]
    if final_line == "AssertionError: ValueError not raised : ":
        return "missing_value_error_on_empty_input"
    if final_line.startswith("AssertionError: ValueError not raised"):
        return "missing_value_error"
    for name in (
        "AssertionError",
        "NotImplementedError",
        "TimeoutError",
        "SyntaxError",
        "ModuleNotFoundError",
        "TypeError",
        "ValueError",
    ):
        if final_line == name or final_line.startswith(f"{name}:"):
            return name
    return None


def score(worker, task_path, module, source):
    task = load_task(task_path)
    try:
        provision(worker)
        audit(worker, ())
        confirmed_stop(worker)
        config = RunnerConfig(sandbox=worker, workdir=bench.ROOT)
        staged = verify(
            VerificationCommand(
                (
                    "/usr/local/bin/python3",
                    "-I",
                    "-B",
                    "-c",
                    (
                        "import base64, pathlib, sys; "
                        "p = pathlib.Path('benchmark-case'); p.mkdir(); "
                        "raw = base64.b64decode(''.join(sys.argv[2:]), validate=True); "
                        "(p / sys.argv[1]).write_bytes(raw)"
                    ),
                    module,
                    source[:8192],
                    source[8192:],
                )
            ),
            config,
            cancel=CANCEL,
        )
        if staged.status != "passed" or staged.cleanup_error:
            raise RuntimeError(f"candidate staging failed: {staged.status}")
        # Stop after staging and confirm before starting the canonical command.
        confirmed_stop(worker)
        assert len(task.verification_commands) == 1
        check = verify(
            task.verification_commands[0],
            RunnerConfig(sandbox=worker, workdir=bench.WORKDIR),
            cancel=CANCEL,
        )
        return {
            "status": check.status,
            "verification_level": "fresh_sandbox",
            "independently_verified": False,
            "returncode": check.returncode,
            "seconds": check.duration_seconds,
            "stdout_matched": check.stdout_matched,
            "failure_kind": failure_kind(check.stderr)
            if check.status != "passed"
            else None,
            "sandbox_stop": check.sandbox_stop,
            "cleanup_error": check.cleanup_error,
            "fresh_verification_worker": worker,
        }
    finally:
        confirmed_stop(worker)


def analyze(path, key, case, rows):
    result = json.loads(path.read_text())
    worker = result["sandbox"]
    assert inspect(worker)["state"] == "stopped"
    module = CASE_MODULES[case]
    session = result["attempts"][0]["agent"]["events"]["session_id"]
    try:
        evidence = collect(worker, module, session, include_source=True)
    finally:
        confirmed_stop(worker)
    source = evidence.pop("source")
    task_path = bench.CASES / case / "task.json"
    assert result["task_sha256"] == hashlib.sha256(task_path.read_bytes()).hexdigest()
    starting = (task_path.parent / "start" / module).read_bytes()
    if source is None:
        evidence["post_timeout_acceptance"] = {"status": "source_unavailable"}
    else:
        candidate = base64.b64decode(source, validate=True)
        evidence["source_changed"] = candidate != starting
        verifier = f"orn-exec-verify-{len(rows) + 1:02d}-{uuid.uuid4().hex[:6]}"
        evidence["post_timeout_acceptance"] = score(verifier, task_path, module, source)
        evidence["post_timeout_acceptance"]["final_state"] = "stopped"
    rows[key] = evidence
    record(OUT / "historical.json", rows)
    print(key, evidence["post_timeout_acceptance"]["status"], flush=True)


def main():
    state = Path.home() / ".local-harness-benchmark"
    with (state / "lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        path = OUT / "historical.json"
        rows = json.loads(path.read_text()) if path.exists() else {}
        for case in CASE_MODULES:
            for arm in "ABCD":
                key = f"{case}-{arm}"
                if key not in rows:
                    analyze(HISTORY / f"{key}.json", key, case, rows)
        for key, case in (
            ("03-csv-parser-harness", "csv-parser"),
            ("04-csv-parser-standalone", "csv-parser"),
            ("09-async-rate-limiter-standalone", "async-rate-limiter"),
            ("10-async-rate-limiter-harness", "async-rate-limiter"),
        ):
            if key not in rows:
                try:
                    analyze(EARLIER / f"{key}.json", key, case, rows)
                except TraceExtractionError as exc:
                    rows[key] = {
                        "trace_status": str(exc),
                        "post_timeout_acceptance": {
                            "status": "source_unavailable",
                        },
                    }
                    record(path, rows)
                    print(key, "source unavailable", flush=True)
        for case in CASE_MODULES:
            for arm in "AB":
                key = f"{case}-{arm}"
                pilot = OUT / f"{key}.json"
                score_key = f"pilot/{key}"
                if (
                    pilot.exists()
                    and score_key not in rows
                    and json.loads(pilot.read_text())["status"] == "timeout"
                ):
                    analyze(pilot, score_key, case, rows)


if __name__ == "__main__":
    main()
