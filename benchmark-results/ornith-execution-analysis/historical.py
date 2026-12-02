"""Collect stopped-run traces and score isolated historical candidate snapshots."""

import argparse
import base64
import hashlib
import time
from pathlib import Path

from benchmark_support.lifecycle import (
    cleanup_confirmed,
    guard_output,
    invoke_client,
    journaled,
    publish_record,
    receipt_confirmed,
    seal,
)
from benchmark_support.output import OutputDirectory, benchmark_lock
from benchmark_support.sandbox import provision
from pilot import (
    CANCEL,
    bench,
    checked_workload,
    collect,
    historical_worker,
    require,
    stop_after,
)

from local_harness.runner import RunnerConfig
from local_harness.task import VerificationCommand, load_task
from local_harness.verification import verify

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


def score(task_path, module, source):
    task = load_task(task_path)
    workers = {}
    deadline = time.monotonic() + 180
    worker = provision(deadline, workers, "historic-verify", False)
    worker_id = workers[worker]["sandbox_id"]
    with stop_after(worker, workers):
        config = RunnerConfig(sandbox=worker, sandbox_id=worker_id, workdir=bench.ROOT)
        staged = invoke_client(
            verify,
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
            execution_deadline=deadline,
        )
        if staged.status != "passed" or staged.cleanup_error:
            raise RuntimeError(f"candidate staging failed: {staged.status}")
        # Stop after staging and confirm before starting the canonical command.
    checked_workload(deadline, worker, workers[worker], stopped=True)
    with stop_after(worker, workers):
        require(len(task.verification_commands) == 1, "unexpected canonical count")
        check = invoke_client(
            verify,
            task.verification_commands[0],
            RunnerConfig(sandbox=worker, sandbox_id=worker_id, workdir=bench.WORKDIR),
            cancel=CANCEL,
            execution_deadline=deadline,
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
            "sandbox_id": worker_id,
        }


@journaled("historical execution-analysis recovery")
def analyze(source, key, case, output):
    result = source.read_json(f"{key}.json")
    meta = source.read_json(f"{key}.meta.json")
    require(
        cleanup_confirmed(meta, benchmark_result=result),
        "historical operation has incomplete lifecycle evidence",
    )
    task_path = bench.CASES / case / "task.json"
    require(
        result["task_sha256"] == hashlib.sha256(task_path.read_bytes()).hexdigest(),
        "historical task differs",
    )
    worker = result["sandbox"]
    state = historical_worker(
        worker,
        result.get("sandbox_id"),
        expected_image=meta["workers"][worker]["expected_image"],
    )
    module = CASE_MODULES[case]
    session = result["attempts"][0]["agent"]["events"]["session_id"]
    with stop_after(worker, {worker: state}):
        evidence = collect(
            worker, module, session, sandbox_id=state["sandbox_id"], include_source=True
        )
    source = evidence.pop("source")
    starting = (task_path.parent / "start" / module).read_bytes()
    if source is None:
        evidence["post_timeout_acceptance"] = {"status": "source_unavailable"}
    else:
        candidate = base64.b64decode(source, validate=True)
        evidence["source_changed"] = candidate != starting
        evidence["post_timeout_acceptance"] = score(task_path, module, source)
        evidence["post_timeout_acceptance"]["final_state"] = "stopped"
    seal(evidence)
    publish_record(output, f"{key}.historical.json", evidence)
    print(key, evidence["post_timeout_acceptance"]["status"], flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source-dir", action="append", required=True, type=Path)
    parser.add_argument("--output-dir", required=True, type=Path)
    args = parser.parse_args()
    with OutputDirectory(args.output_dir) as output, benchmark_lock(output):
        for directory in args.source_dir:
            with OutputDirectory(directory) as source:
                collect_source(source, output)


def collect_source(source, output):
    guard_output(source)
    for entry in sorted(source.names()):
        if not entry.endswith(".json") or entry.count(".") != 1:
            continue
        key = entry.removesuffix(".json")
        result = source.read_json(entry)
        case = result.get("case")
        if case not in CASE_MODULES or "attempts" not in result:
            continue
        name = f"{key}.historical.json"
        if output.exists(name):
            saved = output.read_json(name)
            require(
                receipt_confirmed(saved.get("lifecycle")),
                f"incomplete historical result {name}",
            )
            continue
        analyze(source, key, case, output)


if __name__ == "__main__":
    main()
