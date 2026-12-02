"""Collect unscored evidence from confirmed reactive budget stops."""

import argparse
import hashlib
import re
import signal
import sys
import time
import uuid
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from benchmark_support.lifecycle import (
    operation,
    prior_assessments,
    publish_record,
    seal,
)
from benchmark_support.output import OutputDirectory, benchmark_lock
from run_pilot import (
    CANCEL,
    PLAN,
    bench,
    candidate,
    checked_workload,
    cleanup_confirmed,
    guest,
    require,
    stop_after,
    verify_candidate,
)

from local_harness.task import load_task

GET_SESSION = """
import sqlite3
uri = 'file:/home/agent/.local/share/opencode/opencode.db?mode=ro'
with sqlite3.connect(uri, uri=True) as db:
    db.setlimit(sqlite3.SQLITE_LIMIT_LENGTH, 2 * 1024 * 1024)
    rows = db.execute(
        "select distinct session_id from session_message where type = 'user' limit 2"
    ).fetchall()
if len(rows) != 1:
    raise ValueError('expected a single user session')
print(rows[0][0])
"""


def review(result, session, evidence=None):
    if evidence is None:
        evidence = {}
    case = result["case"]
    module = PLAN[case][0]
    task_path = bench.CASES / case / "task.json"
    require(
        hashlib.sha256(task_path.read_bytes()).hexdigest() == result["task_sha256"],
        "historical task differs",
    )
    task = load_task(task_path)
    deadline = time.monotonic() + 120
    worker = session["worker"]
    evidence.update(
        {
            "worker": worker,
            "workers": {worker: dict(result["workers"][worker])},
            "scored": False,
            "independently_verified": False,
            "correction": session["correction"],
        }
    )
    require(
        session["termination_reason"] == "budget_exhausted"
        and session["sandbox_stop"] == "succeeded"
        and type(session.get("returncode")) is int
        and not session.get("protocol_error")
        and session.get("invalid_records") == 0,
        "missing confirmed budget stop",
    )
    require(not session["cleanup_error"], "runtime cleanup error")
    workers = evidence["workers"]
    require(
        cleanup_confirmed(result),
        "missing historical cleanup evidence",
    )
    checked_workload(deadline, worker, workers[worker], stopped=True)
    with stop_after(worker, workers):
        check = guest(
            worker, deadline, GET_SESSION, sandbox_id=workers[worker]["sandbox_id"]
        )
        session_id = check.stdout.strip()
        require(
            check.status == "passed"
            and not check.stdout_truncated
            and not check.cleanup_error
            and re.fullmatch(r"[a-zA-Z0-9_-]{8,128}", session_id) is not None,
            "unable to identify a unique stored session",
        )
    checked_workload(deadline, worker, workers[worker], stopped=True)
    with stop_after(worker, workers):
        raw = candidate(
            worker,
            deadline,
            module,
            session_id,
            evidence,
            result["profile_sha256"],
            sandbox_id=workers[worker]["sandbox_id"],
        )
    evidence["functional_acceptance"] = verify_candidate(
        deadline, workers, task.verification_commands[0], module, raw, evidence
    )
    return evidence


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir", type=Path, required=True)
    args = parser.parse_args()
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: CANCEL.set())
    with OutputDirectory(args.output_dir) as output, benchmark_lock(output):
        for case in PLAN:
            for arm in "ABC":
                key = f"{case}-{arm}"
                name = f"{key}.json"
                if not output.exists(name):
                    continue
                result = output.read_json(name)
                for session in result["sessions"]:
                    if session["termination_reason"] != "budget_exhausted":
                        continue
                    label = "correction" if session["correction"] else "initial"
                    target = f"{key}-{label}-offline.json"
                    prior_assessments(output, target)
                    if output.exists(target):
                        require(
                            cleanup_confirmed(output.read_json(target)),
                            f"incomplete budget-stop review {target}",
                        )
                        continue
                    evidence = {}
                    with operation(f"budget-stop review {target}"):
                        try:
                            review(result, session, evidence)
                        except BaseException as exc:
                            evidence["error_type"] = type(exc).__name__
                            target = (
                                target.removesuffix(".json")
                                + f".failed-{uuid.uuid4().hex}.json"
                            )
                            raise
                        finally:
                            seal(evidence)
                            publish_record(output, target, evidence)
                    print(key, label, evidence["functional_acceptance"], flush=True)


if __name__ == "__main__":
    main()
