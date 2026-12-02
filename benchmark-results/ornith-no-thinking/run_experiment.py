"""Run the no-thinking experiment from the repository root."""

import argparse
import json
import signal
import sys
import time
from contextlib import contextmanager
from pathlib import Path

OUT = Path(__file__).resolve().parent
sys.path[:0] = [str(OUT.parent), str(OUT.parent / "ornith-adaptive")]

import run_pilot as pilot
from benchmark_support.artifacts import decode_artifact, digest
from benchmark_support.lifecycle import journaled, publish_record, seal
from benchmark_support.output import OutputDirectory, benchmark_lock

from local_harness.task import load_task

PLAN = {
    "calculator": "calculator.py",
    "csv-parser": "inventory.py",
    "async-rate-limiter": "limiter.py",
}
OVERLAY = (OUT / "opencode.json").read_text()


@contextmanager
def worker_record(output, name, role, data):
    workers = data["workers"] = {}
    deadline = time.monotonic() + 180
    try:
        worker = data["worker"] = pilot.provision(deadline, workers, role, True)
        yield worker, deadline
    except BaseException as exc:
        # A failed provision has only registered its initial worker.
        data.setdefault("worker", next(iter(workers), None))
        data["operator_error"] = (str(exc) or type(exc).__name__)[:512]
        raise
    finally:
        pilot.cleanup_workers(data)
        data["finished_at"] = pilot.now()
        seal(data)
        publish_record(output, name, data)
    pilot.require(
        pilot.cleanup_confirmed(data), f"sandbox cleanup unresolved for {name}"
    )


def warm(deadline):
    started = time.monotonic()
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
    residency = pilot.cmd(deadline, "ollama", "ps")
    pilot.require(
        any(
            "ornith-1.5:9b" in line and "49152" in line
            for line in residency.splitlines()
        ),
        "unexpected Ollama residency",
    )
    return {
        "residency": residency,
        "load_duration_ns": load.get("load_duration"),
        "preload_seconds": time.monotonic() - started,
    }


@journaled("no-thinking wire probe")
def probe(output):
    evidence = {}
    with worker_record(output, "wire-probe.json", "wire-probe", evidence) as (
        worker,
        deadline,
    ):
        evidence["warmup"] = warm(deadline)
        check = pilot.guest(
            worker,
            time.monotonic() + 200,
            (OUT / "wire_guest.py").read_text(),
            OVERLAY,
            timeout=200,
            sandbox_id=evidence["workers"][worker]["sandbox_id"],
        )
        evidence["client"] = pilot.facts(check)
        pilot.require(
            pilot.check_outcome(check) and check.status == "passed", "wire probe failed"
        )
        proof = json.loads(check.stdout)
        for key in (
            "verified",
            "requests",
            "completed_tool",
            "marker_returned",
            "returncode",
            "event_types",
            "stderr_tail",
        ):
            evidence[key] = proof[key]
        pilot.require(
            evidence.get("verified") is True, "wire forwarding was not confirmed"
        )


def eligible_attempt(data):
    if not data["attempts"] or data["cleanup"].get("status") != "succeeded":
        return False
    agent = data["attempts"][0]["agent"]
    events = agent["events"]
    normal = (
        agent["termination_reason"] == "completed"
        and agent["protocol_complete"]
        and events["finish_reason"] == "stop"
        and agent["returncode"] == 0
    )
    timeout = (
        agent["termination_reason"] == "timeout"
        and agent["sandbox_stop"] == "succeeded"
    )
    return (
        (normal or timeout)
        and type(agent["returncode"]) is int
        and not agent["cleanup_error"]
        and agent["sandbox_stop"] != "failed"
        and bool(events["session_id"])
        and not events["protocol_error"]
        and not events["invalid_records"]
        and not events["agent_error"]
    )


@journaled("no-thinking arm")
def run(case, module, output):
    meta = {
        "started_at": pilot.now(),
        "image_digest": pilot.IMAGE,
    }
    case_dir = pilot.bench.CASES / case
    with worker_record(output, f"{case}.meta.json", "nothink", meta) as (
        worker,
        deadline,
    ):
        workers = meta["workers"]
        installation = pilot.guest(
            worker,
            deadline,
            "import sys; from pathlib import Path; "
            "p = Path.home() / '.config/opencode/opencode.json'; "
            "with_open = p.open('x'); with_open.write(sys.argv[1]); with_open.close()",
            OVERLAY,
            sandbox_id=workers[worker]["sandbox_id"],
        )
        pilot.require(
            pilot.check_outcome(installation) and installation.status == "passed",
            "overlay installation failed",
        )
        meta["warmup"] = warm(deadline)
        pilot.checked_workload(deadline, worker, workers[worker])
        data = pilot.bench.run_case(
            case_dir,
            pilot.bench.MODELS["ornith"],
            "standalone",
            worker,
            profile="python-lightweight",
            cancel=pilot.CANCEL,
            sandbox_id=workers[worker]["sandbox_id"],
        )
        publish_record(
            output,
            f"{case}.json",
            {**data, "sandbox_id": workers[worker]["sandbox_id"]},
        )
        baseline = json.loads(
            (OUT.parent / "ornith-lightweight" / f"{case}-B.json").read_text()
        )
        for key in ("profile_sha256", "task_sha256", "starting_files_sha256", "limits"):
            pilot.require(data[key] == baseline[key], f"historical {key} differs")
        pilot.stop(worker, workers)
        seal(meta)
        pilot.require(
            pilot.cleanup_confirmed(meta, benchmark_result=data),
            "benchmark cleanup failed",
        )
        if eligible_attempt(data) and not pilot.CANCEL.is_set():
            deadline = time.monotonic() + 45
            pilot.checked_workload(deadline, worker, workers[worker], stopped=True)
            session = data["attempts"][0]["agent"]["events"]["session_id"]
            with pilot.stop_after(worker, workers):
                check = pilot.trace_source(
                    worker,
                    deadline,
                    module,
                    session,
                    sandbox_id=workers[worker]["sandbox_id"],
                )
                trace = pilot.decode_trace(check.stdout)
            source = trace.pop("source")
            pilot.require(
                not trace["truncated"]
                and trace["workspace_instruction_hashes"] == [data["profile_sha256"]],
                "trace or instruction evidence is incomplete",
            )
            if source is not None:
                raw = decode_artifact(source)
                pilot.require(
                    digest(raw) == trace["source_sha256"],
                    "recovered source hash differs",
                )
                trace["source_changed"] = (
                    raw != (case_dir / "start" / module).read_bytes()
                )
                if data["status"] == "timeout":
                    command = load_task(case_dir / "task.json").verification_commands[0]
                    scoring = trace["post_timeout_acceptance"] = {
                        "independently_verified": False
                    }
                    scoring["status"] = pilot.verify_candidate(
                        time.monotonic() + 180,
                        workers,
                        command,
                        module,
                        raw,
                        scoring,
                    )
            publish_record(output, f"{case}.trace.json", trace)
    pilot.require(
        pilot.cleanup_confirmed(meta, benchmark_result=data),
        f"benchmark cleanup unresolved for {case}",
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir", type=Path, required=True)
    args = parser.parse_args()
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: pilot.CANCEL.set())
    with OutputDirectory(args.output_dir) as output, benchmark_lock(output):
        if output.exists("wire-probe.json"):
            proof = output.read_json("wire-probe.json")
            pilot.require(
                proof.get("verified") is True
                and pilot.cleanup_confirmed(proof)
                and proof.get("worker") in proof["workers"],
                "existing wire probe is incomplete",
            )
        else:
            probe(output)
        for case, module in PLAN.items():
            if pilot.CANCEL.is_set():
                break
            if output.exists(f"{case}.json") or output.exists(f"{case}.meta.json"):
                pilot.require(
                    output.exists(f"{case}.json")
                    and output.exists(f"{case}.meta.json"),
                    f"incomplete no-thinking record for {case}",
                )
                meta = output.read_json(f"{case}.meta.json")
                saved = output.read_json(f"{case}.json")
                pilot.require(
                    pilot.cleanup_confirmed(meta, benchmark_result=saved)
                    and saved.get("status")
                    in {"functional_checks_passed", "attempts_exhausted", "timeout"}
                    and (
                        not eligible_attempt(saved)
                        or output.exists(f"{case}.trace.json")
                    ),
                    f"incomplete no-thinking result for {case}",
                )
                continue
            run(case, module, output)


if __name__ == "__main__":
    main()
