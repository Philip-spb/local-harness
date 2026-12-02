"""Recheck fixed historical snapshots and run the paired correction experiment."""

import argparse
import base64
import hashlib
import json
import signal
import subprocess
import sys
import time
import uuid
from collections.abc import Callable
from dataclasses import asdict
from pathlib import Path

OUT = Path(__file__).resolve().parent
HISTORY = OUT.parent / "ornith-adaptive"
sys.path[:0] = [str(OUT.parent), str(HISTORY)]
import run_pilot as pilot
from benchmark_support.artifacts import MAX_BYTES, decode_artifact
from benchmark_support.lifecycle import (
    invoke_client,
    journaled,
    prior_assessments,
    publish_record,
    seal,
)
from benchmark_support.output import OutputDirectory, benchmark_lock
from requirements import CHECKS

from local_harness.json_data import json_object
from local_harness.process import Cancelled, DeadlineExpired, remaining
from local_harness.runner import run
from local_harness.task import TaskDefinition, VerificationCommand, load_task
from local_harness.verification import verify

CORRECTION_SECONDS = 300
ASSESSMENT_SECONDS = 180
PROBE_SECONDS = 20
WATCHDOG_SECONDS = 3
PROBE_PREFIX = (
    "/usr/local/bin/python3",
    "-I",
    "-B",
    "-c",
)
PROBE_WRAPPER = """
import os, signal, sys
sys.path.insert(0, os.getcwd())
def watchdog(*_):
    os.write(1, b"requirement:watchdog\\n")
    os._exit(124)
signal.signal(signal.SIGALRM, watchdog)
signal.alarm(int(sys.argv[1]))
namespace = {"__name__": "__main__"}
exec(compile(sys.argv[2], "<probe setup>", "exec", optimize=0), namespace)
try:
    exec(compile(sys.argv[3], "<probe body>", "exec", optimize=0), namespace)
except AssertionError:
    signal.alarm(0)
    print("requirement:mismatch")
    raise SystemExit(1)
signal.alarm(0)
print("requirement:passed")
"""


def sha(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def legacy_probe_sha(case: str) -> str:
    return sha(json.dumps(CHECKS[case]).encode())


def starter_sha(task_path: Path) -> str:
    return sha(
        json.dumps(
            {
                file.name: file.read_text()
                for file in sorted((task_path.parent / "start").glob("*.py"))
            },
            ensure_ascii=True,
        ).encode()
    )


def verification_sha(
    case: str, task: TaskDefinition, allow_canonical_timeout: bool
) -> str:
    setup, probes = CHECKS[case]
    definition = {
        "canonical": asdict(task.verification_commands[0]),
        "continue_after_canonical_timeout": allow_canonical_timeout,
        "assessment_seconds": ASSESSMENT_SECONDS,
        "probe_seconds": PROBE_SECONDS,
        "watchdog_seconds": WATCHDOG_SECONDS,
        "probe_prefix": PROBE_PREFIX,
        "probe_wrapper": PROBE_WRAPPER,
        "probe_setup": setup,
        "requirements": list(probes.items()),
        "image_digest": pilot.IMAGE,
    }
    return sha(json.dumps(definition, sort_keys=True).encode())


def recover(
    worker: str, deadline: float, module: str, evidence: dict, *, sandbox_id: str
) -> bytes:
    return pilot.recover(worker, deadline, module, evidence, sandbox_id=sandbox_id)


def probe_outcome(check) -> str:
    if not pilot.check_outcome(check):
        return "operational_failure"
    if check.status == "timeout" and check.sandbox_stop == "succeeded":
        return "timeout"
    if (check.status, check.returncode, check.stdout) == (
        "mismatch",
        124,
        "requirement:watchdog\n",
    ):
        return "timeout"
    if (check.status, check.returncode, check.stdout) == (
        "passed",
        0,
        "requirement:passed\n",
    ):
        return "pass"
    if (check.status, check.returncode, check.stdout) == (
        "mismatch",
        1,
        "requirement:mismatch\n",
    ):
        return "fail"
    return "operational_failure"


def assess(
    case: str,
    task: TaskDefinition,
    module: str,
    raw: bytes,
    workers: dict,
    evidence: dict,
    *,
    continue_after_canonical_timeout: bool = False,
) -> None:
    deadline = time.monotonic() + ASSESSMENT_SECONDS
    evidence.update(
        verification_sha256=verification_sha(
            case, task, continue_after_canonical_timeout
        ),
        independently_verified=False,
    )
    worker = pilot.provision(deadline, workers, "verify", False)
    canonical = {"worker": worker, "independently_verified": False}
    evidence["verification"] = canonical
    sandbox_id = workers[worker]["sandbox_id"]
    with pilot.stop_after(worker, workers):
        pilot.stage(
            worker, deadline, {module: raw}, "", canonical, sandbox_id=sandbox_id
        )
        check = invoke_client(
            verify,
            task.verification_commands[0],
            pilot.config(worker, sandbox_id),
            execution_deadline=deadline,
            cancel=pilot.CANCEL,
        )
        canonical.update(pilot.facts(check))
        if check.status in {"passed", "mismatch"}:
            evidence["canonical"] = check.status
        pilot.require(
            pilot.check_outcome(check)
            and (
                check.status in {"passed", "mismatch"}
                or (
                    continue_after_canonical_timeout
                    and check.status == "timeout"
                    and check.sandbox_stop == "succeeded"
                )
            ),
            f"canonical verification {check.status}",
        )
        evidence["canonical"] = check.status
    evidence["requirements"] = results = {}
    evidence["requirement_checks"] = details = {}
    setup, probes = CHECKS[case]
    for check_id, (_, body) in probes.items():
        remaining(deadline, pilot.CANCEL)
        worker = pilot.provision(deadline, workers, "requirements", False)
        detail = details[check_id] = {"worker": worker}
        sandbox_id = workers[worker]["sandbox_id"]
        with pilot.stop_after(worker, workers):
            pilot.stage(
                worker, deadline, {module: raw}, "", detail, sandbox_id=sandbox_id
            )
            command = VerificationCommand(
                (*PROBE_PREFIX, PROBE_WRAPPER, str(WATCHDOG_SECONDS), setup, body),
                timeout_seconds=PROBE_SECONDS,
            )
            check = invoke_client(
                verify,
                command,
                pilot.config(worker, sandbox_id),
                execution_deadline=deadline,
                cancel=pilot.CANCEL,
            )
            detail.update(pilot.facts(check))
            results[check_id] = probe_outcome(check)
            pilot.require(
                results[check_id] in {"pass", "fail"},
                f"probe {check_id}: {results[check_id]}",
            )


def feedback(case: str, arm: str, outcomes: dict) -> str:
    pilot.require(
        outcomes.keys() == CHECKS[case][1].keys()
        and all(value in {"pass", "fail"} for value in outcomes.values()),
        "requirement feedback requires confirmed verdicts",
    )
    module, summary = pilot.PLAN[case]
    message = (
        f"\n\nThe current {module} failed check {case}.canonical. "
        f"Review these requirements from the task: {summary}. "
    )
    if arm != "A":
        message += (
            "\n"
            + "\n".join(
                f"{check_id} — {description} — {outcomes[check_id]}"
                for check_id, (description, _) in CHECKS[case][1].items()
            )
            + "\n"
        )
    return message + "Correct the implementation and stop after the public smoke check."


def correction_prompt(case: str, arm: str, task: TaskDefinition, baseline: dict) -> str:
    pilot.require(
        baseline["canonical"] == "mismatch",
        "correction requires a confirmed canonical mismatch",
    )
    return f"{task.description}\n\n{task.implementation_prompt}" + feedback(
        case, arm, baseline["requirements"]
    )


def load_snapshot(case: str, source: str, task_path: Path) -> tuple[bytes, dict]:
    info = json.loads((OUT / f"{case}-{source}.snapshot.json").read_text())
    with (OUT / f"{case}-{source}.snapshot").open("rb") as stream:
        raw = stream.read(MAX_BYTES + 1)
    baseline = info["before"]
    pilot.require(
        len(raw) <= MAX_BYTES
        and sha(raw) == info["sha256"]
        and info["status"] == "scored"
        and baseline["canonical"] == "mismatch"
        and baseline["probe_sha256"] == legacy_probe_sha(case)
        and sha(task_path.read_bytes()) == info["task_sha256"]
        and sha(pilot.PROFILE.read_bytes()) == info["profile_sha256"]
        and starter_sha(task_path) == info["starting_files_sha256"],
        "historical starting conditions differ",
    )
    # These are fixed historical prompt inputs. The archived exit code could
    # also mean watchdog expiry, so require evidence the call ended before it.
    verdicts, checks = baseline["requirements"], baseline["requirement_checks"]
    pilot.require(
        verdicts.keys() == checks.keys() == CHECKS[case][1].keys()
        and all(
            verdicts[key] in {"pass", "fail"}
            and (check["status"], check["returncode"])
            == (("passed", 0) if verdicts[key] == "pass" else ("mismatch", 1))
            and 0 <= check["duration_seconds"] < 3  # Archived guest watchdog.
            and not check["cleanup_error"]
            and not check["stdout_truncated"]
            and not check["stderr_truncated"]
            for key, check in checks.items()
        ),
        "historical prompt has unconfirmed requirement outcomes",
    )
    return raw, baseline


def preload(deadline: float) -> None:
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
    pilot.require(
        any(
            "ornith-1.5:9b" in line and "49152" in line
            for line in pilot.cmd(deadline, "ollama", "ps").splitlines()
        ),
        "unexpected Ollama model context",
    )


def correct(
    case: str, arm: str, task: TaskDefinition, raw: bytes, baseline: dict, row: dict
) -> bytes:
    module, _ = pilot.PLAN[case]
    root = pilot.bench.CASES / case / "start"
    profile = pilot.PROFILE.read_bytes()
    files = {path.name: path.read_bytes() for path in sorted(root.glob("*.py"))}
    files.update({module: raw, "AGENTS.md": profile})
    row.update(
        snapshot_sha256=sha(raw),
        before=baseline,
        thinking=arm == "C",
        correction_seconds=CORRECTION_SECONDS,
        limits=asdict(pilot.LIMITS),
    )
    workers = row["workers"]
    deadline = time.monotonic() + 180
    worker = pilot.provision(deadline, workers, "targeted", True)
    row["agent_worker"] = worker
    sandbox_id = workers[worker]["sandbox_id"]
    with pilot.stop_after(worker, workers):
        pilot.stage(
            worker,
            deadline,
            files,
            "" if arm == "C" else pilot.OVERLAY,
            row,
            sandbox_id=sandbox_id,
        )
        preload(deadline)
        prompt = correction_prompt(case, arm, task, baseline)
        row["prompt_sha256"] = sha(prompt.encode())
        started = time.monotonic()
        agent = invoke_client(
            run,
            prompt,
            pilot.config(worker, sandbox_id, timeout=CORRECTION_SECONDS),
            execution_deadline=started + CORRECTION_SECONDS,
            cancel=pilot.CANCEL,
        )
        events = agent.events
        row.update(
            termination_reason=agent.termination_reason,
            timeout=agent.termination_reason == "timeout",
            normal_protocol_completion=(
                agent.termination_reason == "completed"
                and agent.protocol_complete
                and events.finish_reason == "stop"
                and agent.returncode == 0
            ),
            protocol_complete=agent.protocol_complete,
            returncode=agent.returncode,
            agent_seconds=agent.duration_seconds,
            agent_steps=events.accepted_steps,
            usage=asdict(events.budget_usage),
            finish_reason=events.finish_reason,
            tool_errors=events.tool_errors,
            tool_calls=len(events.tool_calls) + events.omitted_tool_calls,
            generated_tokens=events.budget_usage.generated_tokens
            if events.accepted_steps
            else None,
            budget_unavailable=asdict(agent.unavailable_budget)
            if agent.unavailable_budget
            else None,
            budget_exhausted=asdict(agent.exhausted_budget)
            if agent.exhausted_budget
            else None,
            sandbox_stop=agent.sandbox_stop,
            cleanup_error=agent.cleanup_error,
            protocol_error=events.protocol_error,
            invalid_records=events.invalid_records,
        )
        pilot.require_agent(agent)
    deadline = time.monotonic() + 45
    pilot.checked_workload(deadline, worker, workers[worker], stopped=True)
    with pilot.stop_after(worker, workers):
        corrected = recover(
            worker,
            deadline,
            module,
            row.setdefault("recovery", {}),
            sandbox_id=sandbox_id,
        )
        row["first_edit_seconds"] = None
        row["first_edit_basis"] = "completed OpenCode write/edit tool timestamp"
        if events.session_id:
            try:
                traced = pilot.candidate(
                    worker,
                    deadline,
                    module,
                    events.session_id,
                    row.setdefault("edit_evidence", {}),
                    sha(profile),
                    sandbox_id=sandbox_id,
                )
                pilot.require(
                    traced == corrected, "trace and recovered artifact disagree"
                )
                row["first_edit_seconds"] = row["edit_evidence"]["trace"][
                    "first_direct_edit_s"
                ]
            except (ValueError, KeyError, pilot.PilotFailure):
                row["edit_trace_unavailable"] = True
    row.update(artifact_changed=corrected != raw, artifact_sha256=sha(corrected))
    row["artifact_recovery_eligible"] = True
    return corrected


def score(
    case: str, task: TaskDefinition, module: str, corrected: bytes, row: dict
) -> None:
    after = row["after"] = {}
    assess(case, task, module, corrected, row["workers"], after)
    row["successful_correction"] = after["canonical"] == "passed"
    row["regressions"] = [
        check_id
        for check_id, outcome in row["before"]["requirements"].items()
        if outcome == "pass" and after["requirements"][check_id] == "fail"
    ]


def assess_saved(case, task, collection, row):
    row["before"] = collection["before"]
    raw = decode_artifact(collection["artifact_base64"])
    row.update(
        case=case,
        arm=collection["arm"],
        task_sha256=collection["task_sha256"],
        artifact_sha256=sha(raw),
        verification_sha256=verification_sha(case, task, False),
    )
    score(case, task, pilot.PLAN[case][0], raw, row)


def validate_collection(collection, expected):
    pilot.require(
        all(collection.get(key) == value for key, value in expected.items())
        and collection.get("status") == "collected"
        and pilot.cleanup_confirmed(collection)
        and collection["agent_worker"] in collection["workers"]
        and collection.get("artifact_recovery_eligible") is True,
        "expected the matching immutable collection with confirmed cleanup",
    )
    raw = decode_artifact(collection["artifact_base64"])
    pilot.require(
        sha(raw) == collection["artifact_sha256"], "recorded artifact digest mismatch"
    )


def assessment(output, name, collection, action, *args):
    record(
        output,
        name,
        {"collection_sha256": sha(collection)},
        action,
        *args,
        failure_suffix=f".failed-{uuid.uuid4().hex}.json",
    )


@journaled("benchmark collection or assessment")
def record[RecordResult](
    output: OutputDirectory,
    name: str,
    data: dict,
    action: Callable[..., RecordResult],
    *args: object,
    success_status: str = "scored",
    failure_suffix: str | None = None,
) -> RecordResult:
    start = time.monotonic()
    data.update(started_at=pilot.now(), independently_verified=False, workers={})
    try:
        result = action(*args, data)
        if pilot.CANCEL.is_set():
            raise Cancelled
        data["status"] = success_status
    except (Cancelled, KeyboardInterrupt):
        data["status"] = "cancelled"
        raise
    except DeadlineExpired:
        data["status"] = "operator_deadline"
        raise
    except (
        RuntimeError,
        pilot.PreflightError,
        OSError,
        ValueError,
        KeyError,
        TypeError,
        subprocess.SubprocessError,
    ) as exc:
        data.update(status="operational_failure", error_type=type(exc).__name__)
        if isinstance(exc, (pilot.PilotFailure, pilot.PreflightError)):
            data["error"] = str(exc)[:512]
        raise
    finally:
        pilot.cleanup_workers(data)
        seal(data)
        data.update(elapsed_seconds=time.monotonic() - start, finished_at=pilot.now())
        late_cancel = data.get("status") == success_status and pilot.CANCEL.is_set()
        if late_cancel:
            data["status"] = "cancelled"
        cleanup_unconfirmed = data.get("status") == success_status and (
            not pilot.cleanup_confirmed(data)
        )
        if cleanup_unconfirmed:
            data["cleanup_failed"] = True
            data["status"] = "operational_failure"
        target = name
        if data.get("status") != success_status and failure_suffix:
            target = name.removesuffix(".json") + failure_suffix
        publish_record(output, target, data)
        if late_cancel:
            raise Cancelled
        if cleanup_unconfirmed:
            raise pilot.PilotFailure(f"sandbox cleanup unresolved for {name}")
    return result


def collect_case(case, arm, task, raw, baseline, row):
    corrected = correct(case, arm, task, raw, baseline, row)
    row["artifact_base64"] = base64.b64encode(corrected).decode("ascii")


def run_arm(output, name, expected, task, raw, *, rescore):
    prior_assessments(output, name)
    collection_name = name.removesuffix(".json") + ".collection.json"
    has_assessment = output.exists(name)
    case, arm = expected["case"], expected["arm"]
    baseline = expected["before"]
    if not output.exists(collection_name):
        pilot.require(
            not rescore and not has_assessment, f"no saved collection for {name}"
        )
        record(
            output,
            collection_name,
            dict(expected),
            collect_case,
            case,
            arm,
            task,
            raw,
            baseline,
            success_status="collected",
        )
    elif not rescore and not has_assessment:
        raise pilot.PilotFailure(
            f"saved collection {collection_name} requires --rescore"
        )
    collection_bytes = output.read(collection_name)
    collection = json_object(collection_bytes)
    validate_collection(collection, expected)
    if has_assessment:
        saved = output.read_json(name)
        pilot.require(
            saved.get("status") == "scored"
            and pilot.cleanup_confirmed(saved)
            and saved.get("collection_sha256") == sha(collection_bytes)
            and saved.get("verification_sha256") == verification_sha(case, task, False),
            f"incomplete or mismatched assessment {name}",
        )
        return
    assessment(output, name, collection_bytes, assess_saved, case, task, collection)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--phase", choices=("initial", "remaining"), default="initial")
    parser.add_argument(
        "--rescore", action="store_true", help="retry artifact assessment only"
    )
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--case", choices=tuple(CHECKS))
    parser.add_argument("--arm", choices=tuple("ABC"))
    args = parser.parse_args()
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: pilot.CANCEL.set())
    source = "B" if args.phase == "initial" else "C"
    with OutputDirectory(args.output_dir) as output, benchmark_lock(output):
        for index, case in enumerate(CHECKS):
            if args.case and args.case != case:
                continue
            task_path = pilot.bench.CASES / case / "task.json"
            task = load_task(task_path)
            pilot.require(
                len(task.verification_commands) == 1, "unexpected canonical count"
            )
            raw, baseline = load_snapshot(case, source, task_path)
            order = "ABC" if (index == 0) == (source == "B") else "CBA"
            for position, arm in enumerate(order, 1):
                if args.arm and args.arm != arm:
                    continue
                remaining(float("inf"), pilot.CANCEL)
                expected = {
                    "case": case,
                    "snapshot": source,
                    "arm": arm,
                    "order": position,
                    "before": baseline,
                    "snapshot_sha256": sha(raw),
                    "task_sha256": sha(task_path.read_bytes()),
                    "thinking": arm == "C",
                    "correction_seconds": CORRECTION_SECONDS,
                    "limits": asdict(pilot.LIMITS),
                    "prompt_sha256": sha(
                        correction_prompt(case, arm, task, baseline).encode()
                    ),
                }
                name = f"{case}-{source}-{arm}.json"
                run_arm(output, name, expected, task, raw, rescore=args.rescore)


if __name__ == "__main__":
    main()
