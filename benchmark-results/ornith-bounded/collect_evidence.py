"""Read instruction compliance evidence from the stopped comparison sessions."""

import argparse
import base64
import fcntl
import json
import posixpath
import re
import time
import zlib
from pathlib import Path

from run_comparison import OUT, PLAN, pilot, starting_conditions, targeted

WORKSPACE = pilot.bench.WORKDIR + "/"


def workspace_relative(path: str) -> str:
    return posixpath.normpath(path).removeprefix(WORKSPACE)


def summarize(module: str, activity: dict, edit_trace: dict) -> dict:
    public = []
    ambiguous = 0
    scripts = set(activity["extra_workspace_scripts"])
    edits = [edit_trace["first_direct_edit_s"]]
    for call in activity["activity"]:
        passed = call["status"] == "completed" and call["shell_exit"] in (None, 0)
        if call["public_test_invocations"] and call["shell_exit"] not in (
            None,
            126,
            127,
        ):
            public.extend([call["shell_exit"]] * call["public_test_invocations"])
        elif call["mentions_smoke"]:
            ambiguous += 1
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
        "public_test_executions": len(public),
        "public_test_shell_exit_codes": public,
        "ambiguous_public_test_calls": ambiguous,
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
        re.fullmatch(r"orn-adapt-bounded-agent-[0-9a-f]{8}", worker)
        and agent_state["role"] == "bounded-agent"
        and agent_state.get("final_state") == "stopped",
        "expected the stopped comparison guest",
    )
    module, _ = pilot.PLAN[case]
    smoke = pilot.bench.CASES / case / "start" / "smoke.py"
    starters = {
        "smoke.py": targeted.sha(smoke.read_bytes()),
        "AGENTS.md": targeted.sha(profile),
    }
    deadline = time.monotonic() + 60
    pilot.confirmed_stop(worker)
    pilot.audit(deadline, worker, pilot.HTTP)
    workers = evidence["workers"]
    workers[worker] = {"role": "activity-reader"}
    try:
        traced = pilot.candidate(
            worker,
            deadline,
            module,
            row["session_id"],
            evidence.setdefault("edit_trace", {}),
            row["profile_sha256"],
        )
        pilot.require(
            targeted.sha(traced) == row["artifact_sha256"],
            "saved trace disagrees with scored bytes",
        )
        script = base64.b64encode(
            zlib.compress((OUT / "activity_guest.py").read_bytes())
        ).decode()
        check = pilot.guest(
            worker,
            deadline,
            pilot.READER,
            script,
            module,
            row["session_id"],
            json.dumps(starters),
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
    finally:
        pilot.stop(worker, workers)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir", type=Path, default=OUT)
    args = parser.parse_args()
    output = args.output_dir / "instruction-evidence.json"
    with (Path.home() / ".local-harness-benchmark/lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        records = json.loads(output.read_text()) if output.exists() else {}
        for case, arm in PLAN:
            key = f"{case}-{arm}"
            row = json.loads((args.output_dir / f"{key}.json").read_text())
            if records.get(key, {}).get("status") == "scored" or not all(
                row.get(field) for field in ("session_id", "artifact_sha256")
            ):
                continue
            _, _, profile, _, conditions = starting_conditions(case, arm)
            pilot.require(
                all(row.get(field) == value for field, value in conditions.items()),
                f"recorded conditions differ in {key}",
            )
            path = args.output_dir / f".{key}.activity.json"
            evidence = records[key] = {}
            try:
                targeted.record(path, evidence, collect, row, profile)
            finally:
                pilot.json_write(output, records)
                path.unlink(missing_ok=True)


if __name__ == "__main__":
    main()
