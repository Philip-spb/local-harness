"""Read bounded OpenCode 2.4.3 benchmark evidence inside the guest."""

import ast
import hashlib
import json
import re
import sqlite3
import sys
from pathlib import Path

module, starter_hash, profile_hash, *sessions = sys.argv[1:]
source = Path(module)
with source.open("rb") as stream:
    code = stream.read(1024 * 1024 + 1)
changed = hashlib.sha256(code).hexdigest() != starter_hash
try:
    ast.parse(code)
    valid = len(code) <= 1024 * 1024
except (SyntaxError, ValueError):
    valid = False

attempts = []
db = "file:/home/agent/.local/share/opencode/opencode.db?mode=ro"
with sqlite3.connect(db, uri=True) as conn:
    conn.setlimit(sqlite3.SQLITE_LIMIT_LENGTH, 2 * 1024 * 1024)
    for session in sessions:
        state = conn.execute(
            "select initial_values from instruction_state where session_id = ?",
            (session,),
        ).fetchone()
        initial = json.loads(state[0]) if state else {}
        sources = []
        for key in ("core/instructions", "core/cwd-instructions"):
            digest = initial.get(key)
            if digest:
                stored = conn.execute(
                    "select value from instruction_blob where hash = ?", (digest,)
                ).fetchone()
                if stored:
                    blob = json.loads(stored[0])
                    sources.extend(blob if isinstance(blob, list) else [blob])
        path = str(Path.cwd() / "AGENTS.md")
        profile_sources = [entry for entry in sources if entry.get("path") == path]
        profile_loaded = (
            None
            if state is None
            else any(
                hashlib.sha256(entry["content"].encode()).hexdigest() == profile_hash
                for entry in profile_sources
            )
        )

        first_user = conn.execute(
            "select min(time_created) from session_message "
            "where session_id = ? and type = 'user'",
            (session,),
        ).fetchone()[0]
        rows = conn.execute(
            "select p.data, m.seq from session_part p join session_message m "
            "on p.message_id = m.id where p.session_id = ? and p.type = 'tool' "
            "order by m.seq, p.ordinal limit 257",
            (session,),
        ).fetchall()
        wrong = 0
        edit = None
        errors = 0
        for data, seq in rows[:256]:
            tool = json.loads(data)
            state = tool["state"]
            args = state.get("input") or {}
            name = tool["name"]
            errors += state["status"] == "error"
            if name == "execute":
                candidate = args.get("code")
                if isinstance(candidate, str) and re.search(
                    r"(?m)^[ \t]*(?:from \w+ import |import \w+(?:\n|,|$)|"
                    r"(?:async )?def \w+\(|print\(|python3?\s)",
                    candidate,
                ):
                    wrong += 1
            if (
                edit is None
                and name in ("write", "edit")
                and state["status"] == "completed"
                and args.get("path") in (module, str(source.absolute()))
            ):
                done = tool.get("time", {}).get("completed")
                steps = conn.execute(
                    "select count(*) from session_message "
                    "where session_id = ? and type = 'assistant' and seq < ?",
                    (session, seq),
                ).fetchone()[0]
                edit = {
                    "seconds_from_first_user_message": (
                        (done - first_user) / 1000 if done and first_user else None
                    ),
                    "assistant_steps_before": steps,
                }
        attempts.append(
            {
                "profile_loaded": profile_loaded,
                "workspace_instruction_present": bool(profile_sources),
                "first_observed_file_tool_edit": edit,
                "suspected_python_execute_calls": wrong,
                "stored_tool_errors": errors,
                "tool_trace_truncated": len(rows) > 256,
            }
        )

print(
    json.dumps(
        {
            "source_changed_at_stop": changed,
            "source_syntax_valid_at_stop": valid,
            "attempts": attempts,
        }
    )
)
