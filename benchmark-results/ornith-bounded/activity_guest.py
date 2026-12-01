"""Summarize bounded saved tool activity inside a stopped correction guest."""

import hashlib
import itertools
import json
import os
import re
import shlex
import sqlite3
import stat
import sys
import time
from contextlib import closing

module, session, starter_data = sys.argv[1:]
starter_hashes = json.loads(starter_data)
db = "file:/home/agent/.local/share/opencode/opencode.db?mode=ro"
with closing(sqlite3.connect(db, uri=True)) as conn:
    conn.setlimit(sqlite3.SQLITE_LIMIT_LENGTH, 2 * 1024 * 1024)
    deadline = time.monotonic() + 2
    conn.set_progress_handler(lambda: time.monotonic() >= deadline, 1000)
    user_time = conn.execute(
        "select min(time_created) from session_message "
        "where session_id = ? and type = 'user'",
        (session,),
    ).fetchone()[0]
    rows = conn.execute(
        "select p.type, case when length(p.data) <= 32768 then p.data end "
        "from session_part p join session_message m "
        "on p.message_id = m.id where p.session_id = ? and m.type = 'assistant' "
        "and p.type in ('tool', 'text') order by m.seq, p.ordinal limit 513",
        (session,),
    ).fetchall()

if type(user_time) is not int:
    raise ValueError("missing user message for the observed session")

path_token = r"(?:[\w./-]+/)?[\w.-]+\.(?:py|sh)"
python_program = re.compile(r"(?:[\w./-]*/)?python(?:3(?:\.\d+)?)?")
smoke_path = re.compile(r"(?:[\w./-]*/)?smoke\.py")
script_destinations = re.compile(
    rf"(?m)(?:(?<![<>])>(?![=>])\s*[\"']?({path_token})"
    rf"|^\*\*\* Add File: ({path_token})$"
    rf"|[\"']({path_token})[\"']\s*\)\.write_(?:text|bytes)"
    rf"|\bopen\(\s*[\"']({path_token})[\"']\s*,\s*[\"'][wax])"
)


def smoke_invocations(command: str) -> int:
    if "\n" in command:
        return 0
    scanner = shlex.shlex(command, posix=True, punctuation_chars=";&|")
    scanner.whitespace_split = True
    try:
        tokens = list(scanner)
    except ValueError:
        return 0
    count = 0
    for separator, words in itertools.groupby(
        tokens, lambda word: word in (";", "&&", "||", "|", "&")
    ):
        if separator:
            continue
        program = next(words)
        if python_program.fullmatch(program):
            script = next(
                (arg for arg in words if not re.fullmatch(r"-[BIOSu]+", arg)), ""
            )
            count += bool(smoke_path.fullmatch(script))
    return count


activity = []
final_text_chars = 0
truncated = len(rows) > 512
for kind, raw in rows[:512]:
    if raw is None:
        truncated = True
        continue
    data = json.loads(raw)
    if kind == "text":
        final_text_chars += len(data.get("text", "").strip())
        continue
    final_text_chars = 0
    state = data["state"]
    args = state.get("input") or {}
    name = data["name"]
    if name not in ("shell", "execute", "write", "edit", "apply_patch", "patch"):
        continue
    command = args.get("command") or args.get("code") or ""
    command = command if isinstance(command, str) else ""
    patch = args.get("patchText") or args.get("patch") or ""
    patch = patch if isinstance(patch, str) else ""
    truncated |= len(command) > 16384 or len(patch) > 16384
    command = command[:16384]
    patch = patch[:16384]
    path = args.get("path") or args.get("filePath")
    if not isinstance(path, str) or not re.fullmatch(path_token, path):
        path = None
    elif len(path) > 160:
        truncated = True
        path = None
    statuses = ("completed", "error", "pending", "running")
    status = state.get("status")
    timing = data.get("time") or {}
    tool_end = timing.get(
        "end", timing.get("completed", (state.get("time") or {}).get("end"))
    )
    elapsed = (
        round((tool_end - user_time) / 1000, 3)
        if type(tool_end) is int and 0 <= tool_end - user_time <= 310_000
        else None
    )
    metadata = state.get("metadata") or {}
    exit_code = metadata.get("exit")
    exit_code = (
        exit_code if type(exit_code) is int and -255 <= exit_code <= 255 else None
    )
    destinations = {
        match
        for groups in script_destinations.findall(command + "\n" + patch)
        for match in groups
        if match and len(match) <= 160
    }
    truncated |= len(destinations) > 8
    smoke_mentioned = bool(re.search(r"\bsmoke\.py\b", command))
    activity.append(
        {
            "tool": name,
            "status": status if status in statuses else "unknown",
            "end_seconds": elapsed,
            "shell_exit": exit_code,
            "path": path,
            "script_destinations": sorted(destinations)[:8],
            "public_test_invocations": smoke_invocations(command)
            if name == "shell" and smoke_mentioned
            else 0,
            "mentions_smoke": smoke_mentioned,
            "inline_python": bool(
                re.search(r"\bpython3?\s+(?:-[BIu]+\s+)*-(?:c\b|\s*<)", command)
            ),
        }
    )

# Report only shallow, bounded file metadata. Staging starts with three files.
with os.scandir(".") as entries:
    workspace = list(itertools.islice(entries, 65))
truncated |= len(workspace) > 64
extra_workspace_scripts = sorted(
    entry.name
    for entry in workspace[:64]
    if entry.name not in (module, "smoke.py")
    and re.fullmatch(r"[\w.-]{1,120}\.(?:py|sh)", entry.name)
    and entry.is_file(follow_symlinks=False)
)
starter_changes = []
for name, expected in starter_hashes.items():
    try:
        fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        with os.fdopen(fd, "rb") as stream:
            info = os.fstat(stream.fileno())
            if not stat.S_ISREG(info.st_mode):
                raise ValueError("unexpected starter file type")
            actual = hashlib.sha256(stream.read(8193)).hexdigest()
    except (OSError, ValueError):
        actual = None
    if actual != expected:
        starter_changes.append(name)

report = {
    "activity": activity,
    "trace_truncated": truncated,
    "final_text_chars": final_text_chars,
    "extra_workspace_scripts": extra_workspace_scripts,
    "changed_nonimplementation_starters": starter_changes,
}
encoded = json.dumps(report, separators=(",", ":"), ensure_ascii=True)
if len(encoded) > 8000:
    raise ValueError("activity evidence exceeded its output bound")
print(encoded)
