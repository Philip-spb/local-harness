"""Run four sequential 900-second standalone comparisons from the repo root."""

import argparse
import json
import signal
import sys
import time
from dataclasses import replace
from pathlib import Path

from decode_trace import decode_trace

from local_harness.runner import RunnerConfig
from local_harness.task import VerificationCommand
from local_harness.verification import verify


class TraceExtractionError(RuntimeError):
    """Trace extraction could not complete within the normal guest safeguards."""


OUT = Path(__file__).resolve().parent
sys.path[:0] = ["benchmarks", "benchmark-results/ornith-2026-12-01", str(OUT.parent)]

import run_case as bench
from benchmark_support.lifecycle import (
    invoke_client,
    journaled,
    operation,
    publish_record,
    saved_case,
    seal,
)
from benchmark_support.output import OutputDirectory, benchmark_lock
from benchmark_support.sandbox import (
    CANCEL,
    checked_workload,
    cleanup_confirmed,
    configure_workload,
    require,
    stop,  # noqa: F401 - used by historical.py
    stop_after,
)
from benchmark_support.transport import ARTIFACT_SOURCE, TRACE_CAPTURE, packed_script
from run_round import MODEL, command, create_worker, now

PLAN = (
    ("csv-parser", "a", "csv"),
    ("csv-parser", "b", "csv"),
    ("async-rate-limiter", "b", "limiter"),
    ("async-rate-limiter", "a", "limiter"),
)
IMAGE = "sha256:64c1ff19835714265054b6d615e93e00be9971d52f47a8b9ad0eb626aa3b777b"


def task_with_pilot_deadline(path):
    return replace(
        original_load(path), agent_timeout_seconds=900, task_timeout_seconds=930
    )


original_load = bench.load_task


def historical_worker(worker, sandbox_id, *, expected_image=IMAGE):
    deadline = time.monotonic() + 45
    state = {
        "sandbox_id": sandbox_id,
        "network": True,
        "final_state": "stopped",
        "expected_image": expected_image,
    }
    checked_workload(deadline, worker, state, stopped=True)
    return state


def warm():
    started = time.monotonic()
    load = json.loads(
        command(
            "curl",
            "--noproxy",
            "*",
            "-fsS",
            "--max-time",
            "90",
            "-H",
            "Content-Type: application/json",
            "--data",
            json.dumps(
                {"model": MODEL, "keep_alive": "5m", "options": {"num_ctx": 49152}}
            ),
            "http://127.0.0.1:11434/api/generate",
            timeout=95,
        )
    )
    assert (
        load.get("done") is True
        and not load.get("response")
        and not load.get("eval_count")
    )
    preload_seconds = time.monotonic() - started
    residency = command("ollama", "ps")
    assert MODEL in residency and "49152" in residency
    return {
        "residency": residency,
        "load_duration_ns": load.get("load_duration"),
        "preload_seconds": preload_seconds,
    }


def collect(worker, module, session, *, sandbox_id, include_source=False):
    script = ARTIFACT_SOURCE + "\n" + (OUT / "trace_guest.py").read_text()
    check = invoke_client(
        verify,
        VerificationCommand(
            (
                "/usr/local/bin/python3",
                "-I",
                "-B",
                "-c",
                *packed_script(
                    script, module, session, "source" if include_source else "trace"
                ),
            ),
            timeout_seconds=30,
        ),
        RunnerConfig(sandbox=worker, sandbox_id=sandbox_id, workdir=bench.WORKDIR),
        cancel=CANCEL,
        capture_limit=TRACE_CAPTURE,
    )
    if (
        check.status != "passed"
        or check.stdout_truncated
        or check.stderr_truncated
        or check.cleanup_error
        or check.sandbox_stop == "failed"
    ):
        details = "; ".join(
            value[:256] for value in (check.error, check.cleanup_error) if value
        )
        raise TraceExtractionError(
            f"{check.status} (output truncated: {check.stdout_truncated or check.stderr_truncated})"
            + (f": {details}" if details else "")
        )
    return decode_trace(check.stdout)


@journaled("execution-analysis arm")
def run(case, arm, short, output):
    key = f"{case}-{arm.upper()}"
    worker = f"orn-exec900-{short}-{arm}"
    workers = {}
    meta = {
        "worker": worker,
        "workers": workers,
        "started_at": now(),
        "image_digest": IMAGE,
    }
    print(now(), "provisioning", key, flush=True)
    try:
        worker_id = create_worker(worker, workers, 240, expected_image=IMAGE)
        state = workers[worker]
        state["network"] = True
        meta["sandbox_id"] = worker_id
        with stop_after(worker, workers):
            configure_workload(time.monotonic() + 45, worker, state)
            meta["warmup"] = warm()
            meta["agent_started_at"] = now()
            print(now(), "starting", key, flush=True)
            data = bench.run_case(
                bench.CASES / case,
                bench.MODELS["ornith"],
                "standalone",
                worker,
                profile="python-lightweight" if arm == "b" else None,
                cancel=CANCEL,
                sandbox_id=worker_id,
            )
            publish_record(output, f"{key}.json", data)
            print(now(), key, data["status"], flush=True)
        seal(meta)
        require(
            cleanup_confirmed(meta, benchmark_result=data), "benchmark cleanup failed"
        )
        if not CANCEL.is_set():
            collect_pilot(key, short, data, output, workers=workers)
    finally:
        meta["final_sandbox_state"] = workers.get(worker, {}).get("final_state")
        meta["finished_at"] = now()
        seal(meta)
        publish_record(output, f"{key}.meta.json", meta)


def collect_pilot(key, short, data, output, *, workers=None):
    if not data["attempts"]:
        return
    session = data["attempts"][0]["agent"]["events"]["session_id"]
    if not session:
        return
    worker = data["sandbox"]
    state = historical_worker(worker, data.get("sandbox_id"))
    module = "inventory.py" if short == "csv" else "limiter.py"
    if workers is None:
        workers = {worker: state}
    require(
        workers[worker]["sandbox_id"] == state["sandbox_id"],
        "sandbox identity differs from owned worker",
    )
    with stop_after(worker, workers):
        trace = collect(worker, module, session, sandbox_id=state["sandbox_id"])
        trace.pop("source", None)
    publish_record(output, f"{key}.trace.json", trace)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir", type=Path, required=True)
    options = parser.parse_args()
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: CANCEL.set())
    with OutputDirectory(options.output_dir) as output, benchmark_lock():
        prior = {
            (case, arm): saved_case(output, f"{case}-{arm.upper()}")
            for case, arm, _ in PLAN
        }
        for case, arm, short in PLAN:
            if CANCEL.is_set():
                break
            key = f"{case}-{arm.upper()}"
            data = prior[case, arm]
            if data is not None:
                if not output.exists(f"{key}.trace.json"):
                    with operation(f"execution-analysis trace {key}"):
                        collect_pilot(key, short, data, output)
            else:
                run(case, arm, short, output)


if __name__ == "__main__":
    bench.load_task = task_with_pilot_deadline
    main()
