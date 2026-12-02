"""Compare two instruction profiles on the initial targeted correction snapshots."""

import argparse
import json
import signal
import subprocess
import sys
import time
from dataclasses import asdict
from pathlib import Path

OUT = Path(__file__).resolve().parent
HISTORY = OUT.parent / "ornith-targeted"
sys.path[:0] = [str(OUT.parent), str(HISTORY)]
import run_experiment as targeted
from benchmark_support.lifecycle import invoke_client
from benchmark_support.output import OutputDirectory, benchmark_lock

from local_harness.process import DeadlineExpired, remaining
from local_harness.runner import run
from local_harness.task import TaskDefinition, load_task

pilot = targeted.pilot
PLAN = (
    ("csv-parser", "A"),
    ("csv-parser", "B"),
    ("async-rate-limiter", "B"),
    ("async-rate-limiter", "A"),
)
PROFILES = {"A": "python-lightweight", "B": "python-bounded"}
MODEL = ("ornith-1.5:9b", "e5df7dcdd8a2")


def starting_conditions(
    case: str, arm: str
) -> tuple[TaskDefinition, bytes, bytes, str, dict]:
    task_path = pilot.bench.CASES / case / "task.json"
    task = load_task(task_path)
    raw, baseline = targeted.load_snapshot(case, "B", task_path)
    historical = json.loads((HISTORY / f"{case}-B-B.json").read_text())
    profile = (pilot.bench.PROFILES / PROFILES[arm] / "AGENTS.md").read_bytes()
    prompt = targeted.correction_prompt(case, "B", task, baseline)
    conditions = {
        "snapshot_sha256": targeted.sha(raw),
        "task_sha256": targeted.sha(task_path.read_bytes()),
        "starting_files_sha256": targeted.starter_sha(task_path),
        "probe_sha256": targeted.legacy_probe_sha(case),
        "verification_sha256": targeted.verification_sha(case, task, True),
        "prompt_sha256": targeted.sha(prompt.encode()),
        "profile": PROFILES[arm],
        "profile_sha256": targeted.sha(profile),
        "overlay_sha256": targeted.sha(pilot.OVERLAY.encode()),
        "thinking": False,
        "correction_seconds": targeted.CORRECTION_SECONDS,
        "limits": asdict(pilot.LIMITS),
        "image_digest": pilot.IMAGE,
        "model": MODEL[0],
        "model_id": MODEL[1],
        "before": {
            "canonical": baseline["canonical"],
            "requirements": baseline["requirements"],
        },
    }
    pilot.require(
        len(task.verification_commands) == 1
        and historical["status"] == "scored"
        and conditions["snapshot_sha256"] == historical["snapshot_sha256"]
        and conditions["probe_sha256"] == baseline["probe_sha256"]
        and conditions["prompt_sha256"] == historical["prompt_sha256"]
        and conditions["limits"] == historical["limits"]
        and conditions["correction_seconds"] == historical["correction_seconds"] == 300
        and baseline["canonical"] == "mismatch"
        and historical["thinking"] is False
        and historical["after"]["canonical"] == "passed",
        "historical starting conditions differ",
    )
    return task, raw, profile, prompt, conditions


def execute(
    case: str, task: TaskDefinition, raw: bytes, profile: bytes, prompt: str, row: dict
) -> None:
    module, _ = pilot.PLAN[case]
    root = pilot.bench.CASES / case / "start"
    files = {path.name: path.read_bytes() for path in sorted(root.glob("*.py"))}
    files.update({module: raw, "AGENTS.md": profile})
    workers = row["workers"]
    deadline = time.monotonic() + 180
    names = pilot.cmd(deadline, "ollama", "list").splitlines()[1:]
    pilot.require(
        any(tuple(line.split()[:2]) == MODEL for line in names),
        "unexpected Ollama model ID",
    )
    row["ollama_version"] = pilot.cmd(deadline, "ollama", "--version").strip()
    worker = pilot.provision(deadline, workers, "bounded-agent", True)
    row["agent_worker"] = worker
    sandbox_id = workers[worker]["sandbox_id"]
    with pilot.stop_after(worker, workers):
        pilot.stage(worker, deadline, files, pilot.OVERLAY, row, sandbox_id=sandbox_id)
        targeted.preload(deadline)
        config = pilot.config(worker, sandbox_id, timeout=targeted.CORRECTION_SECONDS)
        pilot.require(config.model == f"ollama/{MODEL[0]}", "unexpected runner model")
        started = time.monotonic()
        agent = invoke_client(
            run,
            prompt,
            config,
            execution_deadline=started + targeted.CORRECTION_SECONDS,
            cancel=pilot.CANCEL,
        )
        events = agent.events
        row.update(
            session_id=events.session_id,
            termination_reason=agent.termination_reason,
            normal_protocol_completion=(
                agent.termination_reason == "completed"
                and agent.protocol_complete
                and events.finish_reason == "stop"
                and agent.returncode == 0
            ),
            protocol_complete=agent.protocol_complete,
            finish_reason=events.finish_reason,
            returncode=agent.returncode,
            agent_seconds=agent.duration_seconds,
            agent_steps=events.accepted_steps,
            tool_calls=len(events.tool_calls) + events.omitted_tool_calls,
            tool_errors=events.tool_errors,
            raw_token_counters=asdict(events.tokens),
            usage=asdict(events.budget_usage),
            generated_tokens=events.budget_usage.generated_tokens
            if events.accepted_steps
            else None,
            budget_unavailable=asdict(agent.unavailable_budget)
            if agent.unavailable_budget
            else None,
            budget_exhausted=asdict(agent.exhausted_budget)
            if agent.exhausted_budget
            else None,
            error=agent.error,
            sandbox_stop=agent.sandbox_stop,
            cleanup_error=agent.cleanup_error,
            protocol_error=events.protocol_error,
            invalid_records=events.invalid_records,
        )
        pilot.require_agent(agent)
    print(pilot.now(), case, row["arm"], agent.termination_reason, flush=True)

    deadline = time.monotonic() + 45
    remaining(deadline, pilot.CANCEL)
    pilot.checked_workload(deadline, worker, workers[worker], stopped=True)
    with pilot.stop_after(worker, workers):
        corrected = targeted.recover(
            worker,
            deadline,
            module,
            row.setdefault("recovery", {}),
            sandbox_id=sandbox_id,
        )
    row.update(
        artifact_changed=corrected != raw, artifact_sha256=targeted.sha(corrected)
    )
    after = row["after"] = {}
    targeted.assess(
        case,
        task,
        module,
        corrected,
        workers,
        after,
        continue_after_canonical_timeout=True,
    )
    canonical = after["canonical"]
    row["canonical_acceptance"] = {"passed": True, "mismatch": False}.get(canonical)
    row["recovered_artifact_acceptance_after_timeout"] = (
        row["canonical_acceptance"] if agent.termination_reason == "timeout" else None
    )
    row["new_requirement_regressions"] = [
        key
        for key, result in row["before"]["requirements"].items()
        if result == "pass" and after["requirements"][key] == "fail"
    ]


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir", type=Path, required=True)
    args = parser.parse_args()
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: pilot.CANCEL.set())
    initial = [starting_conditions(case, arm) for case, arm in PLAN]
    with OutputDirectory(args.output_dir) as output, benchmark_lock(output):
        for order, ((case, arm), inputs) in enumerate(
            zip(PLAN, initial, strict=True), 1
        ):
            task, raw, profile, prompt, conditions = inputs
            name = f"{case}-{arm}.json"
            reservation = f"{case}-{arm}.reservation.json"
            row = {"case": case, "arm": arm, "order": order, **conditions}
            if output.exists(name):
                saved = output.read_json(name)
                pilot.require(
                    all(saved.get(key) == value for key, value in row.items())
                    and saved.get("status") == "scored"
                    and pilot.cleanup_confirmed(saved),
                    f"incomplete or mismatched record {name}",
                )
                continue
            pilot.require(
                not output.exists(reservation), f"incomplete reservation {reservation}"
            )
            if pilot.CANCEL.is_set():
                return
            print(pilot.now(), "starting", case, arm, flush=True)
            try:
                targeted.record(
                    output, name, row, execute, case, task, raw, profile, prompt
                )
            except (
                DeadlineExpired,
                pilot.PilotFailure,
                pilot.PreflightError,
                OSError,
                ValueError,
                subprocess.SubprocessError,
            ) as exc:
                print(pilot.now(), case, arm, type(exc).__name__, flush=True)
                if not pilot.cleanup_confirmed(row):
                    raise
                continue
            print(pilot.now(), case, arm, row["after"]["canonical"], flush=True)


if __name__ == "__main__":
    main()
