"""Run four sequential 900-second standalone comparisons from the repo root."""

import base64
import fcntl
import json
import os
import signal
import sys
import time
import zlib
from dataclasses import replace
from pathlib import Path
from threading import Event

from decode_trace import decode_trace

from local_harness.runner import RunnerConfig
from local_harness.task import VerificationCommand
from local_harness.verification import verify


class TraceExtractionError(RuntimeError):
    """Trace extraction could not complete within the normal guest safeguards."""


OUT = Path(__file__).resolve().parent
sys.path[:0] = ["benchmarks", "benchmark-results/ornith-2026-12-01"]

import run_case as bench
from run_round import HTTP, MODEL, SBX, audit, command, now, record

PLAN = (
    ("csv-parser", "a", "csv"),
    ("csv-parser", "b", "csv"),
    ("async-rate-limiter", "b", "limiter"),
    ("async-rate-limiter", "a", "limiter"),
)
IMAGE = "sha256:64c1ff19835714265054b6d615e93e00be9971d52f47a8b9ad0eb626aa3b777b"
CANCEL = Event()


def task_with_pilot_deadline(path):
    return replace(
        original_load(path), agent_timeout_seconds=900, task_timeout_seconds=930
    )


original_load = bench.load_task


def inspect(worker):
    return json.loads(command(*SBX, "inspect", worker, "--json"))


def confirmed_stop(worker):
    if inspect(worker)["state"] != "stopped":
        result = bench.stop(worker)
        if result["status"] != "succeeded":
            raise RuntimeError(f"stop failed for {worker}")
    if inspect(worker)["state"] != "stopped":
        raise RuntimeError(f"stop not confirmed for {worker}")


def provision(worker):
    command(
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
        timeout=240,
        env={**os.environ, "SBX_KIT_BUILDER": "sandbox"},
    )


def configure(worker):
    audit(worker, ())
    # Explicit baseline route policy. No interactive or agent-requested approvals.
    for method, path in HTTP:
        command(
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
    audit(worker, HTTP)
    info = inspect(worker)
    if info.get("mcp_mode") is None:
        command(*SBX, "exec", worker, "--", "/bin/true")
        info = inspect(worker)
    assert info["image_digest"] == IMAGE
    assert (info["cpus"], info["memory"]) == (2, "2g")
    assert info["runtime_mounts"] == info["host_mounts"] == []
    assert info["mcp_mode"] == "static" and info["mcp_servers"] == []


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


def collect(worker, module, session, *, include_source=False):
    script = base64.b64encode(
        zlib.compress((OUT / "trace_guest.py").read_bytes())
    ).decode("ascii")
    check = verify(
        VerificationCommand(
            (
                "/usr/local/bin/python3",
                "-I",
                "-B",
                "-c",
                "import base64, sys, zlib; exec(zlib.decompress(base64.b64decode(sys.argv.pop(1))))",
                script,
                module,
                session,
                "source" if include_source else "trace",
            ),
            timeout_seconds=30,
        ),
        RunnerConfig(sandbox=worker, workdir=bench.WORKDIR),
        cancel=CANCEL,
    )
    if check.status != "passed" or check.stdout_truncated:
        raise TraceExtractionError(
            f"{check.status} (output truncated: {check.stdout_truncated})"
        )
    return decode_trace(check.stdout)


def run(case, arm, short):
    key = f"{case}-{arm.upper()}"
    worker = f"orn-exec900-{short}-{arm}"
    meta = {"worker": worker, "started_at": now(), "image_digest": IMAGE}
    print(now(), "provisioning", key, flush=True)
    ready = False
    try:
        provision(worker)
        ready = True
        configure(worker)
        meta["warmup"] = warm()
        meta["agent_started_at"] = now()
        record(OUT / f"{key}.meta.json", meta)
        print(now(), "starting", key, flush=True)
        data = bench.run_case(
            bench.CASES / case,
            bench.MODELS["ornith"],
            "standalone",
            worker,
            profile="python-lightweight" if arm == "b" else None,
            cancel=CANCEL,
        )
        record(OUT / f"{key}.json", data)
        print(now(), key, data["status"], flush=True)
        assert data["cleanup"]["status"] == "succeeded"
        assert inspect(worker)["state"] == "stopped"
        if not CANCEL.is_set():
            collect_pilot(key, short, data)
    finally:
        if ready:
            confirmed_stop(worker)
            meta["final_sandbox_state"] = "stopped"
        meta["finished_at"] = now()
        record(OUT / f"{key}.meta.json", meta)


def collect_pilot(key, short, data):
    if not data["attempts"]:
        return
    session = data["attempts"][0]["agent"]["events"]["session_id"]
    if not session:
        return
    worker = data["sandbox"]
    assert inspect(worker)["state"] == "stopped"
    module = "inventory.py" if short == "csv" else "limiter.py"
    try:
        trace = collect(worker, module, session)
        trace.pop("source", None)
        record(OUT / f"{key}.trace.json", trace)
    finally:
        confirmed_stop(worker)


def main():
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: CANCEL.set())
    state = Path.home() / ".local-harness-benchmark"
    with (state / "lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        for case, arm, short in PLAN:
            if CANCEL.is_set():
                break
            key = f"{case}-{arm.upper()}"
            result = OUT / f"{key}.json"
            if result.exists():
                data = json.loads(result.read_text())
                assert data["cleanup"]["status"] == "succeeded"
                assert inspect(data["sandbox"])["state"] == "stopped"
                if not (OUT / f"{key}.trace.json").exists():
                    collect_pilot(key, short, data)
                continue
            run(case, arm, short)


if __name__ == "__main__":
    bench.load_task = task_with_pilot_deadline
    main()
