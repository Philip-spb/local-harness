"""Measure correction checkpoints on the initial targeted benchmark snapshots."""

import argparse
import base64
import fcntl
import json
import signal
import sys
import time
from dataclasses import asdict
from pathlib import Path

from checkpoint_observer import (
    MAX_ARTIFACTS,
    MAX_BYTES,
    MAX_READS,
    MIN_INTERVAL_SECONDS,
    CheckpointObserver,
    digest,
)

OUT = Path(__file__).resolve().parent
TARGETED = OUT.parent / "ornith-targeted"
sys.path.insert(0, str(TARGETED))
import run_experiment as targeted

from local_harness.process import Cancelled, remaining
from local_harness.runner import run
from local_harness.task import TaskDefinition, load_task

pilot = targeted.pilot
CASES = ("csv-parser", "async-rate-limiter")


def load_baseline(case: str, task_path: Path) -> tuple[bytes, dict]:
    meta = json.loads((TARGETED / f"{case}-B.snapshot.json").read_text())
    with (TARGETED / f"{case}-B.snapshot").open("rb") as stream:
        raw = stream.read(MAX_BYTES + 1)
    baseline = meta["before"]
    pilot.require(
        len(raw) <= MAX_BYTES
        and digest(raw) == meta["sha256"]
        and meta["status"] == "scored"
        and baseline["canonical"] == "mismatch"
        and baseline["probe_sha256"] == targeted.probe_sha(case)
        and digest(task_path.read_bytes()) == meta["task_sha256"]
        and digest(pilot.PROFILE.read_bytes()) == meta["profile_sha256"]
        and targeted.starter_sha(task_path) == meta["starting_files_sha256"],
        "historical starting conditions differ",
    )
    return raw, baseline


def collect(
    case: str, task: TaskDefinition, raw: bytes, baseline: dict, row: dict
) -> tuple[dict[str, bytes], bytes]:
    module, _ = pilot.PLAN[case]
    root = pilot.bench.CASES / case / "start"
    profile = pilot.PROFILE.read_bytes()
    files = {path.name: path.read_bytes() for path in sorted(root.glob("*.py"))}
    files.update({module: raw, "AGENTS.md": profile})
    workers = row["workers"]
    deadline = time.monotonic() + 180
    worker = pilot.provision(deadline, workers, "checkpoint-agent", True)
    row["agent_worker"] = worker
    observer = CheckpointObserver(worker, module, raw, pilot.CANCEL)
    prompt = targeted.correction_prompt(case, "B", task, baseline)
    historical = json.loads((TARGETED / f"{case}-B-B.json").read_text())
    pilot.require(
        digest(prompt.encode()) == historical["prompt_sha256"]
        and asdict(pilot.LIMITS) == historical["limits"]
        and targeted.CORRECTION_SECONDS == historical["correction_seconds"],
        "historical correction settings differ",
    )
    row.update(
        snapshot_sha256=digest(raw),
        probe_sha256=targeted.probe_sha(case),
        prompt_sha256=digest(prompt.encode()),
        profile_sha256=digest(profile),
        task_sha256=digest((root.parent / "task.json").read_bytes()),
        baseline={
            "canonical": baseline["canonical"],
            "requirements": baseline["requirements"],
        },
        thinking=False,
        agent_deadline_seconds=targeted.CORRECTION_SECONDS,
        limits=asdict(pilot.LIMITS),
        model=pilot.config(worker).model,
        image_digest=pilot.IMAGE,
    )
    try:
        pilot.stage(worker, deadline, files, pilot.OVERLAY, row)
        targeted.preload(deadline)
        row["model_residency"] = pilot.cmd(deadline, "ollama", "ps").strip()
        row["model_version"] = pilot.cmd(deadline, "ollama", "--version").strip()
        started = time.monotonic()
        agent = run(
            prompt,
            pilot.config(worker, timeout=targeted.CORRECTION_SECONDS),
            execution_deadline=started + targeted.CORRECTION_SECONDS,
            cancel=pilot.CANCEL,
            session_observer=observer,
        )
        returned = time.monotonic()
        events = agent.events
        row["agent"] = {
            "session_id": events.session_id,
            "started_monotonic_seconds": started,
            "client_return_monotonic_seconds": returned,
            "seconds_to_client_return": returned - started,
            "termination_reason": agent.termination_reason,
            "normal_protocol_completion": (
                agent.termination_reason == "completed"
                and agent.protocol_complete
                and events.finish_reason == "stop"
                and agent.returncode == 0
            ),
            "protocol_complete": agent.protocol_complete,
            "returncode": agent.returncode,
            "accepted_steps": events.accepted_steps,
            "tool_calls": len(events.tool_calls) + events.omitted_tool_calls,
            "omitted_tool_calls": events.omitted_tool_calls,
            "tool_errors": events.tool_errors,
            "raw_token_counters": asdict(events.tokens),
            "usage": asdict(events.budget_usage),
            "finish_reason": events.finish_reason,
            "protocol_error": events.protocol_error,
            "invalid_records": events.invalid_records,
            "error": agent.error,
            "sandbox_stop": agent.sandbox_stop,
            "cleanup_error": agent.cleanup_error,
            "budget_unavailable": asdict(agent.unavailable_budget)
            if agent.unavailable_budget
            else None,
            "budget_exhausted": asdict(agent.exhausted_budget)
            if agent.exhausted_budget
            else None,
        }
    finally:
        cleanup_started = time.monotonic()
        observer.stop_collecting()
        try:
            pilot.stop(worker, workers)
            stopped = time.monotonic()
            if "agent" in row:
                row["agent"].update(
                    confirmed_stop_monotonic_seconds=stopped,
                    seconds_to_confirmed_stop=stopped - started,
                )
        finally:
            observer.close()
            row["collection"] = {
                "limits": {
                    "max_artifact_bytes": MAX_BYTES,
                    "max_unique_live_artifacts": MAX_ARTIFACTS,
                    "max_live_requests": MAX_READS,
                    "min_request_interval_seconds": MIN_INTERVAL_SECONDS,
                },
                "setup_seconds": observer.setup_seconds,
                "callback_seconds": observer.callback_seconds,
                "post_run_cleanup_seconds": time.monotonic() - cleanup_started,
                "reader_eof_monotonic_seconds": observer.reader_eof,
                "client_exit": observer.client_exit,
                "error": observer.error,
                "cleanup_errors": observer.cleanup_errors,
                **observer.stats,
            }
            row["checkpoints"] = observer.timeline
            for point in observer.timeline:
                point["seconds_from_agent_start"] = point["monotonic_seconds"] - started
                point["collection_latency_seconds"] = (
                    point["monotonic_seconds"] - point["trigger_monotonic_seconds"]
                )
            row["artifacts"] = {
                sha: encode_artifact(data) for sha, data in observer.artifacts.items()
            }
    if agent.termination_reason == "cancelled":
        raise Cancelled
    pilot.require(
        agent.returncode is not None
        and not agent.cleanup_error
        and agent.sandbox_stop != "failed"
        and not observer.cleanup_errors,
        "agent or reader cleanup unconfirmed",
    )
    recover_start = time.monotonic()
    deadline = recover_start + 45
    remaining(deadline, pilot.CANCEL)
    pilot.audit(deadline, worker, pilot.HTTP)
    workers[worker].pop("final_state")
    try:
        final = targeted.recover(
            worker, deadline, module, row.setdefault("final_recovery", {})
        )
    finally:
        pilot.stop(worker, workers)
        row["final_recovery_seconds"] = time.monotonic() - recover_start
    final_sha = digest(final)
    row["artifacts"].setdefault(final_sha, encode_artifact(final))
    row["final"] = {
        "sha256": final_sha,
        "size_bytes": len(final),
        "changed_from_baseline": final != raw,
    }
    return observer.artifacts, final


def encode_artifact(raw: bytes) -> dict:
    return {"size_bytes": len(raw), "base64": base64.b64encode(raw).decode("ascii")}


def compare(before: dict, after: dict) -> dict:
    canonical = None
    if "timeout" not in (before["canonical"], after["canonical"]):
        canonical = before["canonical"] == "passed" and after["canonical"] == "mismatch"
    return {
        "canonical": canonical,
        "requirements": [
            key
            for key, result in before["requirements"].items()
            if result == "pass" and after["requirements"][key] == "fail"
        ],
    }


def score(
    case: str,
    task: TaskDefinition,
    artifacts: dict[str, bytes],
    final: bytes,
    row: dict,
) -> None:
    module, _ = pilot.PLAN[case]
    scores = row.setdefault("scores", {})
    for sha, raw in (artifacts | {digest(final): final}).items():
        if sha in scores:
            continue
        outcome = scores[sha] = {"independently_verified": False}
        start = time.monotonic()
        try:
            targeted.assess(
                case,
                task,
                module,
                raw,
                row["workers"],
                outcome,
                continue_after_canonical_timeout=True,
            )
        finally:
            outcome["elapsed_seconds"] = time.monotonic() - start
    points = row["checkpoints"]
    summary = row["summary"] = {
        "first_functionally_passing_checkpoint": None,
        "first_all_requirements_checkpoint": None,
        "first_passing_both_checkpoint": None,
        "last_functionally_passing_checkpoint": None,
    }
    previous = row["baseline"]
    for index, point in enumerate(points):
        outcome = scores[point["sha256"]]
        point["regressions_from_previous"] = compare(previous, outcome)
        previous = outcome
        passing = outcome["canonical"] == "passed"
        all_probes = all(
            result == "pass" for result in outcome["requirements"].values()
        )
        if passing:
            if summary["first_functionally_passing_checkpoint"] is None:
                summary["first_functionally_passing_checkpoint"] = index
            summary["last_functionally_passing_checkpoint"] = index
        if all_probes and summary["first_all_requirements_checkpoint"] is None:
            summary["first_all_requirements_checkpoint"] = index
        if passing and all_probes and summary["first_passing_both_checkpoint"] is None:
            summary["first_passing_both_checkpoint"] = index
    final_score = scores[row["final"]["sha256"]]
    row["all_canonical_outcomes_known"] = all(
        result["canonical"] != "timeout" for result in scores.values()
    )
    row["final"].update(
        canonical=final_score["canonical"],
        requirements=final_score["requirements"],
        regressions_from_previous=compare(previous, final_score),
    )


def rescore(case: str, prior: dict, row: dict) -> None:
    pilot.require(
        prior["status"] == "operational_failure"
        and all(
            worker.get("final_state") == "stopped"
            for worker in prior["workers"].values()
        )
        and "final" in prior,
        "expected collected artifacts and confirmed cleanup",
    )
    task_path = pilot.bench.CASES / case / "task.json"
    pilot.require(
        digest(task_path.read_bytes()) == prior["task_sha256"]
        and targeted.probe_sha(case) == prior["probe_sha256"],
        "verification definitions changed",
    )
    artifacts = {}
    for sha, encoded in prior["artifacts"].items():
        raw = base64.b64decode(encoded["base64"], validate=True)
        pilot.require(
            len(raw) == encoded["size_bytes"] <= MAX_BYTES and digest(raw) == sha,
            "recorded checkpoint bytes do not match their digest and size",
        )
        artifacts[sha] = raw
    prior_scores = prior.get("scores", {})
    row.update(
        {
            key: value
            for key, value in prior.items()
            if key not in {"status", "error", "error_type", "scores"}
        }
    )
    row["prior_assessment"] = {
        key: prior.get(key)
        for key in ("status", "error", "error_type", "elapsed_seconds", "finished_at")
    }
    row["prior_assessment"]["scores"] = prior_scores
    row["scores"] = {
        sha: outcome
        for sha, outcome in prior_scores.items()
        if outcome.get("canonical") in {"passed", "mismatch"}
        and set(outcome.get("requirements", ())) == set(targeted.CHECKS[case][1])
    }
    for point in row["checkpoints"]:
        # The initial collector used the wrong label for the renderer's part.id.
        if "tool_part_id" in point:
            point["tool_call_id"] = point.pop("tool_part_id")
    live = {point["sha256"]: artifacts[point["sha256"]] for point in row["checkpoints"]}
    score(case, load_task(task_path), live, artifacts[row["final"]["sha256"]], row)


def experiment(case: str, path: Path, row: dict) -> None:
    task_path = pilot.bench.CASES / case / "task.json"
    task = load_task(task_path)
    pilot.require(len(task.verification_commands) == 1, "unexpected canonical count")
    raw, baseline = load_baseline(case, task_path)
    artifacts, final = collect(case, task, raw, baseline, row)
    row["status"] = "collected"
    pilot.json_write(path, row)
    print(
        pilot.now(),
        case,
        "collected",
        len(row["checkpoints"]),
        "checkpoints",
        flush=True,
    )
    score(case, task, artifacts, final, row)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir", type=Path, default=OUT)
    parser.add_argument("--case", choices=CASES, help="run just the selected case")
    parser.add_argument(
        "--rescore", action="store_true", help="retry scoring saved bytes"
    )
    options = parser.parse_args()
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: pilot.CANCEL.set())
    lock_path = Path.home() / ".local-harness-benchmark/lock"
    lock_path.parent.mkdir(mode=0o700, exist_ok=True)
    with lock_path.open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        options.output_dir.mkdir(parents=True, exist_ok=True)
        for order, case in enumerate(CASES, 1):
            if options.case is not None and case != options.case:
                continue
            path = options.output_dir / f"{case}-B.json"
            if options.rescore:
                prior = json.loads(path.read_text())
                if prior["status"] != "scored":
                    print(pilot.now(), "rescoring", case, flush=True)
                    targeted.record(
                        path, {"case": case, "order": order}, rescore, case, prior
                    )
                continue
            if path.exists():
                parser.error(f"result already exists: {path}")
            print(pilot.now(), "starting", case, flush=True)
            targeted.record(
                path, {"case": case, "order": order}, experiment, case, path
            )
            print(pilot.now(), "scored", case, flush=True)


if __name__ == "__main__":
    main()
