"""Read instruction compliance evidence from the stopped comparison sessions."""

import argparse
import json
import posixpath
import re
import signal
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from benchmark_support.output import OutputDirectory, benchmark_lock
from benchmark_support.transport import ARTIFACT_SOURCE, packed_script
from run_comparison import OUT, PLAN, pilot, starting_conditions, targeted

WORKSPACE = pilot.bench.WORKDIR + "/"


def workspace_relative(path: str) -> str:
    return posixpath.normpath(path).removeprefix(WORKSPACE)


def summarize(module: str, activity: dict, edit_trace: dict) -> dict:
    mentions = 0
    calls_with_mentions = 0
    scripts = set(activity["extra_workspace_scripts"])
    edits = [edit_trace["first_direct_edit_s"]]
    for call in activity["activity"]:
        passed = call["status"] == "completed" and call["shell_exit"] in (None, 0)
        if call["mentions_smoke"]:
            calls_with_mentions += 1
        mentions += call.get(
            "public_test_command_mentions", call.get("public_test_invocations", 0)
        )
        if not passed:
            continue
        destinations = {
            workspace_relative(path) for path in call["script_destinations"]
        }
        if call["tool"] == "write" and call["path"]:
            destinations.add(workspace_relative(call["path"]))
        if module in destinations:
            edits.append(call["end_seconds"])
        scripts.update(destinations - {module, "smoke.py"})
    return {
        "public_test_executions": None,
        "public_test_command_mentions": mentions,
        "tool_calls_mentioning_smoke": calls_with_mentions,
        "additional_test_scripts_created": len(scripts),
        "additional_test_script_paths": sorted(scripts),
        "first_implementation_edit_seconds": min(
            (seconds for seconds in edits if seconds is not None), default=None
        ),
        "completed_inline_python_calls": sum(
            call["inline_python"] and call["status"] == "completed"
            for call in activity["activity"]
        ),
    }


def collect(row: dict, profile: bytes, evidence: dict) -> None:
    case = row["case"]
    worker = row["agent_worker"]
    agent_state = row["workers"][worker]
    pilot.require(
        re.fullmatch(r"orn-adapt-bounded-agent-[0-9a-f]{32}", worker)
        and agent_state["role"] == "bounded-agent"
        and row.get("status") == "scored"
        and pilot.cleanup_confirmed(row),
        "expected the stopped comparison guest",
    )
    module, _ = pilot.PLAN[case]
    smoke = pilot.bench.CASES / case / "start" / "smoke.py"
    starters = {
        "smoke.py": targeted.sha(smoke.read_bytes()),
        "AGENTS.md": targeted.sha(profile),
    }
    deadline = time.monotonic() + 60
    pilot.checked_workload(deadline, worker, agent_state, stopped=True)
    workers = evidence["workers"]
    workers[worker] = {**agent_state, "role": "activity-reader"}
    with pilot.stop_after(worker, workers):
        traced = pilot.candidate(
            worker,
            deadline,
            module,
            row["session_id"],
            evidence.setdefault("edit_trace", {}),
            row["profile_sha256"],
            sandbox_id=agent_state["sandbox_id"],
        )
        pilot.require(
            targeted.sha(traced) == row["artifact_sha256"],
            "saved trace disagrees with scored bytes",
        )
        script = ARTIFACT_SOURCE + "\n" + (OUT / "activity_guest.py").read_text()
        check = pilot.guest(
            worker,
            deadline,
            *packed_script(script, module, row["session_id"], json.dumps(starters)),
            workdir=pilot.bench.WORKDIR,
            sandbox_id=agent_state["sandbox_id"],
        )
        evidence["inspection"] = pilot.facts(check)
        pilot.require(
            check.status == "passed"
            and not check.stdout_truncated
            and not check.stderr_truncated
            and not check.cleanup_error,
            "activity read failed",
        )
        activity = evidence["saved_activity"] = json.loads(check.stdout)
        evidence.update(summarize(module, activity, evidence["edit_trace"]["trace"]))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir", type=Path, required=True)
    args = parser.parse_args()
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: pilot.CANCEL.set())
    with OutputDirectory(args.output_dir) as output, benchmark_lock(output):
        for case, arm in PLAN:
            key = f"{case}-{arm}"
            row = output.read_json(f"{key}.json")
            _, _, profile, _, conditions = starting_conditions(case, arm)
            pilot.require(
                all(row.get(field) == value for field, value in conditions.items()),
                f"recorded conditions differ in {key}",
            )
            name = f"{key}.activity.json"
            if output.exists(name):
                saved = output.read_json(name)
                pilot.require(
                    saved.get("status") == "scored" and pilot.cleanup_confirmed(saved),
                    f"incomplete activity record {name}",
                )
                continue
            targeted.record(output, name, {}, collect, row, profile)


if __name__ == "__main__":
    main()
