"""Look for persisted snapshot references in the stopped correction guests."""

import argparse
import fcntl
import json
import re
import time
from pathlib import Path

from run_checkpoints import CASES, OUT, pilot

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


def inspect(row: dict) -> dict:
    worker = row["agent_worker"]
    workers = {worker: {"role": "stopped-checkpoint-agent"}}
    pilot.require(
        re.fullmatch(r"orn-adapt-checkpoint-agent-[0-9a-f]{8}", worker)
        and row["status"] == "scored"
        and row["workers"][worker]["role"] == "checkpoint-agent"
        and row["workers"][worker]["final_state"] == "stopped",
        "expected a scored run with confirmed cleanup",
    )
    deadline = time.monotonic() + 45
    info = json.loads(pilot.cmd(deadline, *pilot.SBX, "inspect", worker, "--json"))
    pilot.require(info["state"] == "stopped", "checkpoint agent sandbox still active")
    pilot.audit(deadline, worker, pilot.HTTP)
    ids = list(dict.fromkeys(point["tool_call_id"] for point in row["checkpoints"]))
    module, _ = pilot.PLAN[row["case"]]
    evidence = {"workers": workers}
    try:
        check = pilot.guest(worker, deadline, SAVED_METADATA, json.dumps(ids), module)
        evidence["inspection"] = pilot.facts(check)
        if (
            check.status == "passed"
            and not check.stdout_truncated
            and not check.stderr_truncated
            and not check.cleanup_error
        ):
            metadata = json.loads(check.stdout)
            observed_session = row["agent"].get("session_id")
            pilot.require(
                observed_session is None or metadata["session_id"] == observed_session,
                "saved session ID does not match the observed session",
            )
            evidence["metadata"] = metadata
        elif check.stderr:
            evidence["stderr_excerpt"] = check.stderr[-512:]
    finally:
        pilot.stop(worker, workers)
    return evidence


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir", type=Path, default=OUT)
    options = parser.parse_args()
    output = options.output_dir / "saved-session-metadata.json"
    with (Path.home() / ".local-harness-benchmark/lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if output.exists():
            parser.error(f"result already exists: {output}")
        data = {}
        for case in CASES:
            row = json.loads((options.output_dir / f"{case}-B.json").read_text())
            data[case] = inspect(row)
            pilot.json_write(output, data)


if __name__ == "__main__":
    main()
