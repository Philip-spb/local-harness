"""Collect unscored evidence from confirmed reactive budget stops."""

import fcntl
import json
import re
import time
from pathlib import Path

from run_pilot import (
    HTTP,
    OUT,
    PLAN,
    audit,
    bench,
    candidate,
    guest,
    json_write,
    require,
    stop,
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


def review(result, session):
    deadline = time.monotonic() + 120
    worker = session["worker"]
    evidence = {
        "worker": worker,
        "workers": {worker: dict(result["workers"][worker])},
        "scored": False,
        "independently_verified": False,
        "correction": session["correction"],
    }
    require(session["sandbox_stop"] == "succeeded", "missing runtime stop")
    require(not session["cleanup_error"], "runtime cleanup error")
    workers = evidence["workers"]
    stop(worker, workers)
    audit(deadline, worker, HTTP)
    workers[worker].pop("final_state")
    try:
        check = guest(worker, deadline, GET_SESSION)
        session_id = check.stdout.strip()
        require(
            check.status == "passed"
            and not check.stdout_truncated
            and not check.cleanup_error
            and re.fullmatch(r"[a-zA-Z0-9_-]{8,128}", session_id) is not None,
            "unable to identify a unique stored session",
        )
    finally:
        stop(worker, workers)
    case = result["case"]
    module = PLAN[case][0]
    workers[worker].pop("final_state")
    try:
        raw = candidate(
            worker, deadline, module, session_id, evidence, result["profile_sha256"]
        )
    finally:
        stop(worker, workers)
    task = load_task(bench.CASES / case / "task.json")
    evidence["functional_acceptance"] = verify_candidate(
        deadline, workers, task.verification_commands[0], module, raw, evidence
    )
    return evidence


def main():
    lock_path = Path.home() / ".local-harness-benchmark/lock"
    with lock_path.open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        for case in PLAN:
            for arm in "ABC":
                key = f"{case}-{arm}"
                path = OUT / f"{key}.json"
                if not path.exists():
                    continue
                result = json.loads(path.read_text())
                for session in result["sessions"]:
                    if session["termination_reason"] != "budget_exhausted":
                        continue
                    label = "correction" if session["correction"] else "initial"
                    target = OUT / f"{key}-{label}-offline.json"
                    if target.exists():
                        continue
                    evidence = review(result, session)
                    json_write(target, evidence)
                    print(key, label, evidence["functional_acceptance"], flush=True)


if __name__ == "__main__":
    main()
