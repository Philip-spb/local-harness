"""Read bounded trace metadata and source bytes without importing guest code."""

import ast
import base64
import collections
import hashlib
import json
import os
import re
import sqlite3
import stat
import sys
import zlib
from pathlib import Path

module, session, *options = sys.argv[1:]
db = "file:/home/agent/.local/share/opencode/opencode.db?mode=ro"
with sqlite3.connect(db, uri=True) as conn:
    conn.setlimit(sqlite3.SQLITE_LIMIT_LENGTH, 2 * 1024 * 1024)
    user = conn.execute(
        "select min(time_created) from session_message "
        "where session_id = ? and type = 'user'",
        (session,),
    ).fetchone()[0]
    messages = conn.execute(
        "select seq, type, time_created, time_updated, data from session_message "
        "where session_id = ? order by seq limit 65",
        (session,),
    ).fetchall()
    rows = conn.execute(
        "select m.seq, p.ordinal, p.type, p.time_created, p.time_updated, p.data "
        "from session_part p join session_message m "
        "on p.message_id = m.id where p.session_id = ? "
        "order by m.seq, p.ordinal limit 513",
        (session,),
    ).fetchall()
    registry = conn.execute(
        "select initial_values from instruction_state where session_id = ?",
        (session,),
    ).fetchone()
    instructions = []
    for key, digest in json.loads(registry[0] if registry else "{}").items():
        if key not in ("core/instructions", "core/cwd-instructions"):
            continue
        row = conn.execute(
            "select value from instruction_blob where hash = ?",
            (digest,),
        ).fetchone()
        if row:
            entries = json.loads(row[0])
            for entry in entries if isinstance(entries, list) else [entries]:
                if entry.get("path") == str(Path.cwd() / "AGENTS.md"):
                    instructions.append(
                        hashlib.sha256(entry["content"].encode()).hexdigest()
                    )


def rel(timestamp):
    if isinstance(timestamp, (int, float)) and user:
        return round((timestamp - user) / 1000, 3)
    return None


def clock_fields(timing):
    return {
        key: rel(value)
        for key, value in timing.items()
        if re.fullmatch(r"[a-zA-Z_]{1,32}", key) and isinstance(value, (int, float))
    }


def target(value):
    if not isinstance(value, str):
        return None
    if value in ("", "."):
        return "."
    name = Path(value).name
    return (
        name
        if name in (module, "smoke.py", "AGENTS.md", "benchmark-case")
        else "<other>"
    )


tools = []
parts = []
steps = []
for seq, kind, created, updated, raw in messages[:64]:
    if kind != "assistant":
        continue
    data = json.loads(raw)
    times = data.get("time", {})
    steps.append(
        {
            "seq": seq,
            "created_s": rel(created),
            "updated_s": rel(updated),
            "completed_s": rel(times.get("completed")),
            "finish": data.get("finish"),
            "tokens": data.get("tokens"),
        }
    )

for seq, ordinal, kind, created, updated, raw in rows[:512]:
    data = json.loads(raw)
    timing = data.get("time") or {}
    start = rel(timing.get("start", timing.get("started", timing.get("ran"))))
    end = rel(timing.get("end", timing.get("completed")))
    if kind in ("text", "reasoning"):
        text = data.get("text", "")
        parts.append(
            {
                "seq": seq,
                "ordinal": ordinal,
                "type": kind,
                "start_s": start if start is not None else rel(timing.get("created")),
                "end_s": end,
                "stored_s": rel(created),
                "updated_s": rel(updated),
                "clock_fields": clock_fields(timing),
                "chars": len(text) if isinstance(text, str) else None,
            }
        )
    if kind in ("step-start", "step-finish"):
        parts.append(
            {
                "seq": seq,
                "ordinal": ordinal,
                "type": kind,
                "start_s": start,
                "end_s": end,
                "stored_s": rel(created),
                "updated_s": rel(updated),
                "reason": data.get("reason"),
                "tokens": data.get("tokens"),
            }
        )
    if kind != "tool":
        continue
    state = data["state"]
    args = state.get("input") or {}
    state_time = state.get("time") or {}
    start = start if start is not None else rel(state_time.get("start"))
    if start is None:
        start = rel(timing.get("created"))
    end = end if end is not None else rel(state_time.get("end"))
    name = data["name"]
    code = args.get("command") or args.get("code") or ""
    if not isinstance(code, str):
        code = ""
    category = None
    if name in ("shell", "execute"):
        if re.search(r"\bsmoke\.py\b", code):
            category = "mentions_public_smoke"
        elif re.search(r"\bpython3?\b", code):
            category = "mentions_python"
        else:
            category = "other"
    output = state.get("output") or ""
    shell_exit = None
    if name == "shell":
        metadata = state.get("metadata") or {}
        exit_value = metadata.get("exit")
        if isinstance(exit_value, int):
            shell_exit = exit_value
    python_in_execute = name == "execute" and bool(
        re.search(
            r"(?m)^[ \t]*(?:from \w+ import |import \w+(?:\n|,|$)|"
            r"(?:async )?def \w+\(|print\(|python3?\s)",
            code,
        )
    )
    tools.append(
        {
            "seq": seq,
            "ordinal": ordinal,
            "name": name,
            "status": state["status"],
            "target": target(args.get("path") or args.get("filePath")),
            "category": category,
            "start_s": start,
            "end_s": end,
            "requested_s": rel(timing.get("requested", timing.get("created"))),
            "clock_fields": clock_fields(timing),
            "state_clock_fields": clock_fields(state_time),
            "stored_s": rel(created),
            "updated_s": rel(updated),
            "shell_exit": shell_exit,
            "suspected_python_in_execute": python_in_execute,
            "output_chars": len(output) if isinstance(output, str) else None,
            "duration_s": round(end - start, 3)
            if start is not None and end is not None
            else None,
        }
    )

source = None
source_sha256 = None
source_mtime = None
source_syntax_valid = None
try:
    fd = os.open(module, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, "rb") as stream:
        info = os.fstat(stream.fileno())
        if stat.S_ISREG(info.st_mode):
            candidate = stream.read(8193)
            if len(candidate) <= 8192:
                source = base64.b64encode(candidate).decode("ascii")
                source_sha256 = hashlib.sha256(candidate).hexdigest()
                source_mtime = rel(info.st_mtime_ns // 1_000_000)
                try:
                    ast.parse(candidate)
                    source_syntax_valid = True
                except (SyntaxError, ValueError):
                    source_syntax_valid = False
except OSError:
    pass

edits = [
    call["end_s"]
    for call in tools
    if call["name"] in ("write", "edit")
    and call["target"] == module
    and call["status"] == "completed"
    and call["end_s"] is not None
]
response_times = [
    part["start_s"]
    for part in parts
    if part["type"] in ("text", "reasoning") and part["start_s"] is not None
]
call_times = [
    call["requested_s"] if call["requested_s"] is not None else call["start_s"]
    for call in tools
    if call["requested_s"] is not None or call["start_s"] is not None
]
reads = collections.Counter(
    call["target"]
    for call in tools
    if call["name"] == "read" and call["target"] not in (None, "<other>")
)
report = {
    "workspace_instruction_hashes": instructions,
    "source_sha256": source_sha256,
    "source_mtime_s": source_mtime,
    "source_syntax_valid": source_syntax_valid,
    "source": source if options == ["source"] else None,
    "messages": steps,
    "parts": parts,
    "tools": tools,
    "first_observed_response_s": min(response_times, default=None),
    "first_stored_response_s": min(
        (
            part["stored_s"]
            for part in parts
            if part["type"] in ("text", "reasoning") and part["stored_s"] is not None
        ),
        default=None,
    ),
    "first_stored_tool_s": min(
        (call["stored_s"] for call in tools if call["stored_s"] is not None),
        default=None,
    ),
    "first_tool_call_s": min(call_times, default=None),
    "first_direct_edit_s": min(edits, default=None),
    "last_direct_edit_s": max(edits, default=None),
    "repeated_reads": {name: count for name, count in reads.items() if count > 1},
    "truncated": len(messages) > 64 or len(rows) > 512,
}
payload = json.dumps(report, separators=(",", ":")).encode()
if options:
    print(base64.b64encode(zlib.compress(payload)).decode())
else:
    while len(payload) > 8000:
        report["truncated"] = True
        longest = max(("parts", "messages", "tools"), key=lambda key: len(report[key]))
        del report[longest][len(report[longest]) // 2]
        payload = json.dumps(report, separators=(",", ":")).encode()
    print(payload.decode())
