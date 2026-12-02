"""Operator script for this round. Run from the repository root."""

import argparse
import hashlib
import json
import sys
import time
from datetime import datetime
from pathlib import Path

OUT = Path(__file__).resolve().parent
MODEL = "ornith-1.5:9b"
IMAGE = "sha256:081f82ed0135f5f37e906aa026e08d5ca0039ab3869e5492aed233b6bfc32e7b"
CASES = (
    "calculator",
    "csv-parser",
    "lru-cache",
    "sqlite-repository",
    "async-rate-limiter",
    "async-task-queue",
)
HTTP = (("GET", "/api/tags"), ("POST", "/api/show"), ("POST", "/v1/chat/completions"))
SBX = ["sbx", "--no-input"]

sys.path[:0] = [str(OUT.parent), str(OUT.parents[1] / "benchmarks")]
import run_case as bench
from benchmark_support.lifecycle import journaled, publish_record, seal
from benchmark_support.output import OutputDirectory, benchmark_lock
from benchmark_support.sandbox import (
    CANCEL,
    check_daemon,
    check_global_credentials,
    cleanup_confirmed,
    cleanup_workers,
    configure_workload,
    inspect_identity,
    reserve_worker,
    sbx,
    track_creation,
)
from benchmark_support.sandbox import (
    audit as audit_policy,
)
from benchmark_support.sandbox import (
    command as bounded_command,
)


def command(*args, timeout=30):
    deadline = time.monotonic() + timeout
    if tuple(args[:2]) == tuple(SBX):
        return sbx(deadline, *args[2:], timeout=timeout).decode()
    return bounded_command(deadline, args, timeout=timeout).decode()


def audit(worker, expected):
    return audit_policy(time.monotonic() + 30, worker, expected)


def create_worker(worker, workers, timeout, *, expected_image: str = IMAGE):
    deadline = time.monotonic() + timeout + 10
    state = {}
    reserve_worker(worker, workers, state, expected_image=expected_image)
    check_daemon(deadline)
    audit_policy(deadline, None, ())
    check_global_credentials(deadline)
    with track_creation(
        deadline, worker, workers, state, expected_image=expected_image
    ):
        sbx(
            deadline,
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
            timeout=timeout,
            builder=True,
        )
    return workers[worker]["sandbox_id"]


def inspect_worker(worker, worker_id):
    return inspect_identity(time.monotonic() + 10, worker, worker_id)


def now():
    return datetime.now().astimezone().isoformat(timespec="seconds")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir", type=Path, required=True)
    args = parser.parse_args()
    with OutputDirectory(args.output_dir) as output, benchmark_lock(output):
        run_round(output)


def run_round(output):
    plan = [
        (case, mode)
        for i, case in enumerate(CASES)
        for mode in (
            ("standalone", "harness") if i % 2 == 0 else ("harness", "standalone")
        )
    ]
    source = [
        *Path("benchmarks/cases").rglob("*.py"),
        *Path("benchmarks/cases").rglob("task.json"),
        *Path("src/local_harness").glob("*.py"),
        Path("benchmarks/run_case.py"),
        Path("kits/opencode/opencode.json"),
    ]
    output.publish_json(
        "round.json",
        {
            "started_at": now(),
            "plan": plan,
            "model": MODEL,
            "model_inventory": command("ollama", "list"),
            "ollama_version": command("ollama", "--version").strip(),
            "sandbox_version": command(*SBX, "version").strip(),
            "hardware": command(
                "sysctl", "-n", "machdep.cpu.brand_string", "hw.memsize"
            ).splitlines(),
            "macos_version": command("sw_vers", "-productVersion").strip(),
            "git_head": command("git", "rev-parse", "HEAD").strip(),
            "source_sha256": {
                str(p): hashlib.sha256(p.read_bytes()).hexdigest()
                for p in sorted(source)
            },
        },
    )
    for number, (case, mode) in enumerate(plan, 1):
        run_arm(output, number, case, mode)


@journaled("baseline benchmark arm")
def run_arm(output, number, case, mode):
    key = f"{number:02d}-{case}-{mode}"
    worker = f"orn1201-{key}"
    meta = {"ordinal": number, "case": case, "mode": mode, "worker": worker}
    print(f"{now()} provisioning {key}", flush=True)
    meta["workers"] = workers = {}
    try:
        worker_id = create_worker(worker, workers, 180)
        meta["sandbox_id"] = worker_id
        workers[worker]["network"] = True
        inspect = configure_workload(time.monotonic() + 45, worker, workers[worker])
        meta["policy"] = audit(worker, HTTP)
        meta["sandbox"] = inspect
        meta["ollama_ps_before_preload"] = command("ollama", "ps")
        # Trusted host-only load request with no prompt and no token generation.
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
                    {
                        "model": MODEL,
                        "keep_alive": "5m",
                        "options": {"num_ctx": 49152},
                    }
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
        meta["preload"] = load
        meta["ollama_ps_at_start"] = command("ollama", "ps")
        meta["residency_at_start"] = (
            "resident"
            if MODEL in meta["ollama_ps_at_start"]
            else "not observed resident"
        )
        assert meta["residency_at_start"] == "resident"
        meta["started_at"] = now()
        print(f"{now()} starting {key} ({meta['residency_at_start']})", flush=True)
        result = bench.run_case(
            bench.CASES / case,
            bench.MODELS["ornith"],
            mode,
            worker,
            cancel=CANCEL,
            sandbox_id=worker_id,
        )
        publish_record(output, f"{key}.json", result)
        print(
            f"{now()} finished {key}: {result['status']}; {result['cleanup']['status']}",
            flush=True,
        )
        assert result["sandbox_id"] == worker_id
    except BaseException as exc:
        meta["operator_error"] = f"{type(exc).__name__}: {exc}"[:512]
        raise
    finally:
        cleanup_workers(meta)
        meta["final_sandbox_state"] = workers.get(worker, {}).get("final_state")
        meta["finished_at"] = now()
        seal(meta)
        publish_record(output, f"{key}.meta.json", meta)
    if not cleanup_confirmed(meta, benchmark_result=result):
        raise RuntimeError(f"sandbox cleanup unresolved for {worker}")


if __name__ == "__main__":
    main()
