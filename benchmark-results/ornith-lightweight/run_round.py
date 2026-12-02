"""Run the calculator pilot or the remaining controlled comparisons."""

import argparse
import hashlib
import importlib.util
import json
import time
from pathlib import Path

from local_harness.runner import RunnerConfig
from local_harness.task import VerificationCommand
from local_harness.verification import verify

OUT = Path(__file__).resolve().parent
BASELINE = OUT.parent / "ornith-2026-12-01" / "run_round.py"
spec = importlib.util.spec_from_file_location("baseline_round", BASELINE)
baseline = importlib.util.module_from_spec(spec)
spec.loader.exec_module(baseline)
from benchmark_support.lifecycle import (
    invoke_client,
    journaled,
    publish_record,
    saved_case,
    seal,
)
from benchmark_support.output import OutputDirectory, benchmark_lock
from benchmark_support.sandbox import (
    CANCEL,
    IMAGE,
    PilotFailure,
    checked_workload,
    cleanup_confirmed,
    configure_workload,
    require,
    stop,
    stop_after,
)

bench = baseline.bench

command, audit, sbx = baseline.command, baseline.audit, baseline.SBX
PROFILE = "python-lightweight"
PILOT = ("calculator", "C")
PLAN = (
    PILOT,
    ("calculator", "A"),
    ("calculator", "D"),
    ("calculator", "B"),
    *(
        (case, arm)
        for case, arms in (("csv-parser", "BDAC"), ("async-rate-limiter", "DCBA"))
        for arm in arms
    ),
)


@journaled("lightweight benchmark arm")
def run(case, arm, output):
    mode = "standalone" if arm in "AB" else "harness"
    key = f"{case}-{arm}"
    worker = f"orn-light-{key.lower()}"
    meta_path = f"{key}.meta.json"
    result = f"{key}.json"
    meta = {"case": case, "arm": arm, "started_at": baseline.now()}
    if output.exists(meta_path) or output.exists(result):
        raise FileExistsError(key)
    meta["workers"] = workers = {}
    try:
        worker_id = baseline.create_worker(worker, workers, 240, expected_image=IMAGE)
        meta["sandbox_id"] = worker_id
        workers[worker]["network"] = True
        configure_workload(time.monotonic() + 45, worker, workers[worker])
        meta["policy"] = audit(worker, baseline.HTTP)
        meta["image_digest"] = IMAGE
        meta["ripgrep"] = command(*sbx, "exec", worker, "--", "rg", "--version")
        baseline.inspect_worker(worker, worker_id)
        meta["opencode"] = command(*sbx, "exec", worker, "--", "opencode", "--version")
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
                        "model": baseline.MODEL,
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
        meta["ollama_ps_at_start"] = command("ollama", "ps")
        assert baseline.MODEL in meta["ollama_ps_at_start"]
        print(f"{baseline.now()} starting {key}", flush=True)
        data = bench.run_case(
            bench.CASES / case,
            bench.MODELS["ornith"],
            mode,
            worker,
            profile=PROFILE if arm in "BD" else None,
            cancel=CANCEL,
            sandbox_id=worker_id,
        )
        publish_record(output, result, data)
        print(f"{baseline.now()} {key}: {data['status']}", flush=True)
        stop(worker, workers)
        seal(meta)
        require(
            cleanup_confirmed(meta, benchmark_result=data), "benchmark cleanup failed"
        )
        sessions = [
            attempt["agent"]["events"]["session_id"]
            for attempt in data["attempts"]
            if attempt["agent"]["events"]["session_id"]
        ]
        if sessions:
            checked_workload(
                time.monotonic() + 45, worker, workers[worker], stopped=True
            )
            (starter,) = (
                path
                for path in (Path("benchmarks/cases") / case / "start").glob("*.py")
                if path.name != "smoke.py"
            )
            guest = VerificationCommand(
                (
                    "/usr/local/bin/python3",
                    "-I",
                    "-B",
                    "-c",
                    (OUT / "guest_evidence.py").read_text(),
                    starter.name,
                    hashlib.sha256(starter.read_bytes()).hexdigest(),
                    data["profile_sha256"] or "",
                    *sessions,
                )
            )
            with stop_after(worker, workers):
                evidence = invoke_client(
                    verify,
                    guest,
                    RunnerConfig(
                        sandbox=worker,
                        sandbox_id=worker_id,
                        workdir="/home/agent/workspace/benchmark-case",
                    ),
                )
            meta["evidence_status"] = evidence.status
            meta["inspection"] = {
                "returncode": evidence.returncode,
                "cleanup_error": evidence.cleanup_error,
                "sandbox_stop": evidence.sandbox_stop,
            }
            if evidence.cleanup_error:
                meta["evidence_cleanup_error"] = evidence.cleanup_error
                meta["cleanup_failed"] = True
            if evidence.status == "passed":
                meta["evidence"] = json.loads(evidence.stdout)
            else:
                meta["evidence_error"] = evidence.error or evidence.stderr
    except BaseException as exc:
        meta["operator_error"] = (str(exc) or type(exc).__name__)[:512]
        raise
    finally:
        baseline.cleanup_workers(meta)
        meta["final_sandbox_state"] = workers.get(worker, {}).get("final_state")
        meta["finished_at"] = baseline.now()
        seal(meta)
        publish_record(output, meta_path, meta)
    if not cleanup_confirmed(meta, benchmark_result=data):
        raise RuntimeError(f"sandbox cleanup unresolved for {worker}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("phase", choices=("pilot", "remaining"))
    parser.add_argument("--output-dir", type=Path, required=True)
    args = parser.parse_args()
    with OutputDirectory(args.output_dir) as output, benchmark_lock():
        try:
            completed = {
                (case, arm): saved_case(output, f"{case}-{arm}") for case, arm in PLAN
            }
        except PilotFailure as exc:
            parser.error(str(exc))
        if args.phase == "pilot":
            run(*PILOT, output)
        else:
            pilot = completed[PILOT]
            if pilot is None or pilot.get("final_success") is not True:
                parser.error("calculator pilot did not pass")
            for case, arm in PLAN[1:]:
                if completed[case, arm] is None:
                    run(case, arm, output)


if __name__ == "__main__":
    main()
