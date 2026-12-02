"""Look for persisted snapshot references in the stopped correction guests."""

import argparse
import json
import re
import signal
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from benchmark_support.output import OutputDirectory, benchmark_lock
from run_checkpoints import CASES, pilot, reader_complete, targeted

from local_harness.json_data import json_object
from local_harness.process import Cancelled, remaining

# Count metadata only. Tool arguments, output, and snapshot paths stay in the guest.
SAVED_METADATA = """\
import json, sqlite3, sys, time
from contextlib import closing
ids = json.loads(sys.argv[1])
module = sys.argv[2]
implementation_paths = (module, "./" + module, "/home/agent/workspace/benchmark-case/" + module)
db = "file:/home/agent/.local/share/opencode/opencode.db?mode=ro"
with closing(sqlite3.connect(db, uri=True)) as conn:
    conn.setlimit(sqlite3.SQLITE_LIMIT_LENGTH, 2 * 1024 * 1024)
    deadline = time.monotonic() + 2
    conn.set_progress_handler(lambda: time.monotonic() >= deadline, 1000)
    sessions = conn.execute(
        "select session_id from session_message where type = 'user' "
        "group by session_id limit 2"
    ).fetchall()
    if len(sessions) != 1:
        raise ValueError("expected one recorded session")
    session = sessions[0][0]
    if not 0 < len(session) <= 256:
        raise ValueError("invalid stored session ID")
    messages = conn.execute(
        "select json_type(data, '$.snapshot.start'), json_type(data, '$.snapshot.end') "
        "from session_message where session_id = ? and type = 'assistant' limit 66",
        (session,),
    ).fetchall()
    steps = conn.execute(
        "select json_type(data, '$.snapshot') from session_part "
        "where session_id = ? and type in ('step-start', 'step-finish') limit 131",
        (session,),
    ).fetchall()
    tools = conn.execute(
        "select json_extract(p.data, '$.name'), json_extract(p.data, '$.state.status'), "
        "json_extract(p.data, '$.state.input.path'), json_extract(p.data, '$.state.input.filePath') "
        "from session_part p join session_message m on p.message_id = m.id "
        "where p.session_id = ? and p.type = 'tool' "
        "order by m.seq, p.ordinal limit 257",
        (session,),
    ).fetchall()
    calls = {}
    for call in ids:
        matches = conn.execute(
            "select message_id, ordinal from session_part "
            "where session_id = ? and type = 'tool' "
            "and json_extract(data, '$.id') = ? limit 2",
            (session, call),
        ).fetchall()
        if len(matches) == 1:
            message, ordinal = matches[0]
            if isinstance(message, str) and 0 < len(message) <= 256 and type(ordinal) is int:
                calls[call] = {"message_id": message, "stored_part_ordinal": ordinal}
    print(json.dumps({
        "session_id": session,
        "assistant_messages_examined": len(messages),
        "assistant_messages_with_snapshot_refs": sum("text" in row for row in messages),
        "step_parts_examined": len(steps),
        "step_parts_with_snapshot_refs": sum("text" in row for row in steps),
        "metadata_query_capped": len(messages) == 66 or len(steps) == 131 or len(tools) == 257,
        "saved_tools_examined": len(tools),
        "completed_direct_implementation_writes": sum(
            name in ("write", "edit") and status == "completed" and
            (path in implementation_paths or legacy_path in implementation_paths)
            for name, status, path, legacy_path in tools
        ),
        "last_saved_tools": [
            {"tool": name[:64], "status": status[:32], "targets_implementation": (
                path in implementation_paths or legacy_path in implementation_paths
            )}
            for name, status, path, legacy_path in tools[-6:]
            if isinstance(name, str) and isinstance(status, str)
        ],
        "matched_calls": calls,
    }))
"""


def inspect(row: dict, evidence: dict) -> None:
    worker = row["agent_worker"]
    agent_state = row["workers"][worker]
    pilot.require(
        re.fullmatch(r"orn-adapt-checkpoint-agent-[0-9a-f]{32}", worker)
        and row["status"] == "collected"
        and agent_state["role"] == "checkpoint-agent"
        and pilot.cleanup_confirmed(row)
        and reader_complete(row.get("collection")),
        "expected a collection with confirmed cleanup and sandbox identity",
    )
    deadline = time.monotonic() + 45
    pilot.checked_workload(deadline, worker, agent_state, stopped=True)
    workers = evidence["workers"]
    workers[worker] = {**agent_state, "role": "stopped-checkpoint-agent"}
    ids = list(dict.fromkeys(point["tool_call_id"] for point in row["checkpoints"]))
    module, _ = pilot.PLAN[row["case"]]
    with pilot.stop_after(worker, workers):
        check = pilot.guest(
            worker,
            deadline,
            SAVED_METADATA,
            json.dumps(ids),
            module,
            sandbox_id=agent_state["sandbox_id"],
        )
        evidence["inspection"] = pilot.facts(check)
        if check.stderr:
            evidence["stderr_excerpt"] = check.stderr[-512:]
        pilot.require(
            pilot.check_outcome(check) and check.status == "passed",
            f"saved session inspection incomplete: {check.status}",
        )
        metadata = json_object(check.stdout.encode("utf-8"))
        observed_session = row["agent"].get("session_id")
        pilot.require(
            isinstance(observed_session, str)
            and bool(observed_session)
            and metadata.get("session_id") == observed_session,
            "saved session ID does not match the observed session",
        )
        evidence["metadata"] = metadata
        pilot.require(
            metadata.get("metadata_query_capped") is False,
            "saved session metadata query did not complete within its bounds",
        )
        remaining(deadline, pilot.CANCEL)
    if pilot.CANCEL.is_set():
        raise Cancelled


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir", type=Path, required=True)
    options = parser.parse_args()
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: pilot.CANCEL.set())
    with OutputDirectory(options.output_dir) as output, benchmark_lock(output):
        for case in CASES:
            name = f"{case}.saved-session-metadata.json"
            pilot.require(not output.exists(name), f"result already exists: {name}")
            row = output.read_json(f"{case}-B.json")
            targeted.record(output, name, {"case": case}, inspect, row)


if __name__ == "__main__":
    main()
