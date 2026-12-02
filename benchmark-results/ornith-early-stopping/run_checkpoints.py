"""Measure correction checkpoints on the initial targeted benchmark snapshots."""

import argparse
import base64
import json
import signal
import sys
import time
from dataclasses import asdict
from pathlib import Path

from checkpoint_observer import (
    MAX_ARTIFACTS,
    MIN_INTERVAL_SECONDS,
    CheckpointObserver,
)

OUT = Path(__file__).resolve().parent
TARGETED = OUT.parent / "ornith-targeted"
sys.path[:0] = [str(OUT.parent), str(TARGETED)]
import run_experiment as targeted
from benchmark_support.artifacts import MAX_BYTES, MAX_READS, decode_artifact, digest
from benchmark_support.lifecycle import invoke_client, note_issue, prior_assessments
from benchmark_support.output import OutputDirectory, benchmark_lock

from local_harness.json_data import json_object
from local_harness.process import remaining
from local_harness.runner import run
from local_harness.task import TaskDefinition, load_task

pilot = targeted.pilot
CASES = ("csv-parser", "async-rate-limiter")


def load_baseline(case: str, task_path: Path) -> tuple[bytes, dict]:
    return targeted.load_snapshot(case, "B", task_path)


def collect(
    case: str, task: TaskDefinition, raw: bytes, baseline: dict, row: dict
) -> None:
    module, _ = pilot.PLAN[case]
    root = pilot.bench.CASES / case / "start"
    profile = pilot.PROFILE.read_bytes()
    files = {path.name: path.read_bytes() for path in sorted(root.glob("*.py"))}
    files.update({module: raw, "AGENTS.md": profile})
    workers = row["workers"]
    deadline = time.monotonic() + 180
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
        probe_sha256=targeted.legacy_probe_sha(case),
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
        image_digest=pilot.IMAGE,
    )
    worker = pilot.provision(deadline, workers, "checkpoint-agent", True)
    row["agent_worker"] = worker
    sandbox_id = workers[worker]["sandbox_id"]
    row["model"] = pilot.config(worker, sandbox_id).model
    observer = CheckpointObserver(worker, module, raw, pilot.CANCEL)
    started = None
    cleanup_started = time.monotonic()
    try:
        with pilot.stop_after(worker, workers):
            try:
                pilot.stage(
                    worker, deadline, files, pilot.OVERLAY, row, sandbox_id=sandbox_id
                )
                targeted.preload(deadline)
                row["model_residency"] = pilot.cmd(deadline, "ollama", "ps").strip()
                row["model_version"] = pilot.cmd(
                    deadline, "ollama", "--version"
                ).strip()
                started = time.monotonic()
                agent = invoke_client(
                    run,
                    prompt,
                    pilot.config(
                        worker, sandbox_id, timeout=targeted.CORRECTION_SECONDS
                    ),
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
                    "agent_error": events.agent_error,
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
                pilot.require_agent(agent)
            finally:
                cleanup_started = time.monotonic()
                try:
                    observer.close()
                except BaseException:
                    note_issue("checkpoint reader close did not complete")
                    raise
                finally:
                    if not observer.cleanup_confirmed:
                        note_issue("checkpoint reader or client cleanup unresolved")
        if started is not None and "agent" in row:
            stopped = time.monotonic()
            row["agent"].update(
                confirmed_stop_monotonic_seconds=stopped,
                seconds_to_confirmed_stop=stopped - started,
            )
    finally:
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
            "shutdown_requested": observer.shutdown_requested,
            "shutdown_acknowledged": observer.shutdown_acknowledged,
            "error": observer.error,
            "cleanup_errors": observer.cleanup_errors,
            **observer.stats,
        }
        row["checkpoints"] = observer.timeline
        for point in observer.timeline:
            if started is None:
                raise RuntimeError("checkpoint timeline has no agent start")
            point["seconds_from_agent_start"] = point["monotonic_seconds"] - started
            point["collection_latency_seconds"] = (
                point["monotonic_seconds"] - point["trigger_monotonic_seconds"]
            )
        row["artifacts"] = {
            sha: encode_artifact(data) for sha, data in observer.artifacts.items()
        }
    pilot.require(
        reader_complete(row["collection"]),
        "checkpoint reader incomplete",
    )
    recover_start = time.monotonic()
    deadline = recover_start + 45
    remaining(deadline, pilot.CANCEL)
    pilot.checked_workload(deadline, worker, workers[worker], stopped=True)
    try:
        with pilot.stop_after(worker, workers):
            final = targeted.recover(
                worker,
                deadline,
                module,
                row.setdefault("final_recovery", {}),
                sandbox_id=sandbox_id,
            )
    finally:
        row["final_recovery_seconds"] = time.monotonic() - recover_start
    final_sha = digest(final)
    row["artifacts"].setdefault(final_sha, encode_artifact(final))
    row["final"] = {
        "sha256": final_sha,
        "size_bytes": len(final),
        "changed_from_baseline": final != raw,
    }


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
    case: str, task: TaskDefinition, prior: dict, artifacts: dict, row: dict
) -> None:
    module, _ = pilot.PLAN[case]
    row["verification_sha256"] = targeted.verification_sha(case, task, True)
    scores = row["scores"] = {}
    for sha, raw in artifacts.items():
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
    points = row["checkpoints"] = [
        {"sha256": point["sha256"], "collection_index": index}
        for index, point in enumerate(prior["checkpoints"])
    ]
    row["final"] = {"sha256": prior["final"]["sha256"]}
    summary = row["summary"] = {
        "first_functionally_passing_checkpoint": None,
        "first_all_requirements_checkpoint": None,
        "first_passing_both_checkpoint": None,
        "last_functionally_passing_checkpoint": None,
    }
    previous = prior["baseline"]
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


def reader_complete(evidence: object) -> bool:
    if not isinstance(evidence, dict):
        return False
    eof = evidence.get("reader_eof_monotonic_seconds")
    return (
        evidence.get("shutdown_requested") is True
        and evidence.get("shutdown_acknowledged") is True
        and type(eof) in (int, float)
        and 0 <= eof < float("inf")
        and type(evidence.get("client_exit")) is int
        and evidence["client_exit"] == 0
        and type(evidence.get("incomplete")) is int
        and evidence["incomplete"] == 0
        and evidence.get("cleanup_errors") == []
        and evidence.get("error") is None
    )


def validate_collection(case: str, prior: dict, task_path: Path) -> dict[str, bytes]:
    workers = prior["workers"]
    worker = workers[prior["agent_worker"]]
    agent = prior["agent"]
    normal = (
        agent.get("termination_reason") == "completed"
        and agent.get("normal_protocol_completion") is True
        and agent.get("protocol_complete") is True
        and agent.get("returncode") == 0
        and agent.get("finish_reason") == "stop"
    )
    timeout = (
        agent.get("termination_reason") == "timeout"
        and agent.get("sandbox_stop") == "succeeded"
    )
    pilot.require(
        prior.get("case") == case
        and prior.get("status")
        in {"collected", "operational_failure", "cancelled", "operator_deadline"}
        and pilot.cleanup_confirmed(prior)
        and worker.get("role") == "checkpoint-agent"
        and (normal or timeout)
        and type(agent.get("returncode")) is int
        and agent.get("sandbox_stop") != "failed"
        and not agent.get("cleanup_error")
        and not agent.get("protocol_error")
        and not agent.get("agent_error")
        and agent.get("invalid_records") == 0
        and bool(agent.get("session_id"))
        and reader_complete(prior.get("collection")),
        "expected collected artifacts from an eligible agent with confirmed cleanup",
    )
    pilot.require(
        digest(task_path.read_bytes()) == prior["task_sha256"]
        and targeted.legacy_probe_sha(case) == prior["probe_sha256"],
        "historical task or requirement definitions changed",
    )
    raw_baseline, baseline = load_baseline(case, task_path)
    pilot.require(
        prior["snapshot_sha256"] == digest(raw_baseline)
        and prior["baseline"]
        == {key: baseline[key] for key in ("canonical", "requirements")},
        "invalid collected baseline",
    )
    encoded_artifacts = prior["artifacts"]
    points = prior["checkpoints"]
    pilot.require(
        0 < len(encoded_artifacts) <= MAX_ARTIFACTS + 1 and len(points) <= MAX_READS,
        "checkpoint collection exceeds its bounds",
    )
    artifacts = {}
    for sha, encoded in encoded_artifacts.items():
        raw = decode_artifact(encoded["base64"])
        pilot.require(
            type(encoded["size_bytes"]) is int
            and len(raw) == encoded["size_bytes"]
            and digest(raw) == sha,
            "recorded checkpoint bytes do not match their digest and size",
        )
        artifacts[sha] = raw
    referenced = set()
    for point in [*points, prior["final"]]:
        sha = point["sha256"]
        pilot.require(
            sha in artifacts
            and type(point["size_bytes"]) is int
            and point["size_bytes"] == len(artifacts[sha]),
            "checkpoint reference does not match recorded bytes",
        )
        referenced.add(sha)
    pilot.require(
        referenced == artifacts.keys()
        and len({point["sha256"] for point in points}) <= MAX_ARTIFACTS,
        "unexpected unreferenced artifact bytes",
    )
    return artifacts


def experiment(case: str, row: dict) -> None:
    task_path = pilot.bench.CASES / case / "task.json"
    task = load_task(task_path)
    pilot.require(len(task.verification_commands) == 1, "unexpected canonical count")
    raw, baseline = load_baseline(case, task_path)
    collect(case, task, raw, baseline, row)


def run_case(output, case, order, *, rescore):
    name = f"{case}-B.json"
    assessment = f"{case}-B.assessment.json"
    prior_assessments(output, assessment)
    if not rescore:
        pilot.require(
            not output.exists(name), f"existing collection {name} requires --rescore"
        )
        pilot.require(
            not output.exists(assessment), f"assessment {assessment} already exists"
        )
        targeted.record(
            output,
            name,
            {"case": case, "order": order},
            experiment,
            case,
            success_status="collected",
        )
    collection = output.read(name)
    prior = json_object(collection)
    task_path = pilot.bench.CASES / case / "task.json"
    artifacts = validate_collection(case, prior, task_path)
    task = load_task(task_path)
    if output.exists(assessment):
        result = output.read_json(assessment)
        pilot.require(
            result.get("status") == "scored"
            and pilot.cleanup_confirmed(result)
            and result.get("collection_sha256") == digest(collection)
            and result.get("verification_sha256")
            == targeted.verification_sha(case, task, True),
            "existing assessment differs from this collection or verification definition",
        )
        return
    targeted.assessment(
        output,
        assessment,
        collection,
        score,
        case,
        task,
        prior,
        artifacts,
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--case", choices=CASES, help="run just the selected case")
    parser.add_argument(
        "--rescore", action="store_true", help="retry scoring saved bytes"
    )
    options = parser.parse_args()
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: pilot.CANCEL.set())
    with OutputDirectory(options.output_dir) as output, benchmark_lock(output):
        for order, case in enumerate(CASES, 1):
            if options.case is None or options.case == case:
                run_case(output, case, order, rescore=options.rescore)


if __name__ == "__main__":
    main()
