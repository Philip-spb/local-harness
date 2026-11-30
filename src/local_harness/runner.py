"""Run one OpenCode session in an exclusively owned local Docker Sandbox."""

import math
import os
import subprocess
import time
from contextlib import closing
from dataclasses import dataclass, field
from threading import Event
from typing import Literal

from .events import EventParser, RunEvents
from .preflight import PreflightError, client_env, inspect_sandbox
from .process import (
    Cancelled,
    DeadlineExpired,
    chunks,
    close_pipes,
    kill_and_reap,
    remaining,
)

type TerminationReason = Literal[
    "completed",
    "timeout",
    "cancelled",
    "nonzero_exit",
    "launch_error",
    "agent_error",
    "invalid_output",
    "truncated",
    "content_filter",
    "io_error",
    "preflight_error",
]


@dataclass(frozen=True)
class RunnerConfig:
    sandbox: str = "local-worker"
    workdir: str = "/home/agent/workspace"
    model: str = "ollama/ornith-1.5:9b"
    timeout_seconds: float = 300.0

    def __post_init__(self) -> None:
        if not math.isfinite(self.timeout_seconds) or self.timeout_seconds <= 0:
            raise ValueError("timeout must be positive and finite")
        for value in (self.sandbox, self.model, self.workdir):
            if not value.strip() or value.startswith("-") or "\0" in value:
                raise ValueError("invalid sandbox, model or working directory")
        if not self.workdir.startswith("/"):
            raise ValueError("working directory must be an absolute sandbox path")


@dataclass
class RunResult:
    events: RunEvents = field(default_factory=RunEvents)
    termination_reason: TerminationReason = "invalid_output"
    returncode: int | None = None
    protocol_complete: bool = False
    duration_seconds: float = 0.0
    stderr_tail: str = ""
    error: str | None = None
    sandbox_stop: Literal["not_requested", "succeeded", "failed"] = "not_requested"
    cleanup_error: str | None = None


def _abort(
    proc: subprocess.Popen[bytes], sandbox: str, env: dict[str, str], result: RunResult
) -> list[str]:
    errors: list[str] = []
    stop = None
    result.sandbox_stop = "failed"
    try:
        stop = subprocess.Popen(
            ["sbx", "--no-input", "stop", sandbox],
            env=env,
            start_new_session=True,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
    except (OSError, ValueError, subprocess.SubprocessError) as exc:
        errors.append(f"sbx stop launch: {exc}")
    errors.extend(kill_and_reap(proc, "sbx exec"))
    if stop is not None:
        try:
            code = stop.wait(timeout=30)
            if code == 0:
                result.sandbox_stop = "succeeded"
            else:
                errors.append(f"sbx stop exited {code}")
        except (OSError, subprocess.SubprocessError) as exc:
            errors.append(f"sbx stop wait: {exc}")
            errors.extend(kill_and_reap(stop, "sbx stop"))
    return errors


def _protocol_failure(events: RunEvents) -> TerminationReason | None:
    if events.protocol_error is not None:
        return "invalid_output"
    if events.agent_error is not None or events.finish_reason == "error":
        return "agent_error"
    if events.finish_reason == "length":
        return "truncated"
    if events.finish_reason == "content-filter":
        return "content_filter"
    return None


def _stderr_tail(proc: subprocess.Popen[bytes], tail: bytearray) -> None:
    """Recover buffered diagnostics after interruption without waiting for descendants."""
    if proc.stderr is None:
        return
    fd = proc.stderr.fileno()
    os.set_blocking(fd, False)
    for _ in range(16):
        try:
            block = os.read(fd, 65536)
        except BlockingIOError:
            return
        if not block:
            return
        tail.extend(block)
        del tail[:-8192]


def run(
    prompt: str,
    config: RunnerConfig = RunnerConfig(),
    *,
    cancel: Event | None = None,
) -> RunResult:
    """Return client status, protocol evidence and cleanup outcome for a single run."""
    if not prompt.strip() or "\0" in prompt:
        raise ValueError("prompt must be nonempty and contain no NUL")
    result = RunResult()
    start = time.monotonic()
    deadline = start + config.timeout_seconds
    env = client_env()
    proc = None
    abort = True
    stderr = bytearray()
    parser = EventParser(result.events)
    stage: TerminationReason = "preflight_error"
    try:
        remaining(deadline, cancel)
        inspect_sandbox(config.sandbox, deadline, cancel, env)
        remaining(deadline, cancel)
        stage = "launch_error"
        proc = subprocess.Popen(
            [
                "sbx",
                "--no-input",
                "exec",
                "-w",
                config.workdir,
                config.sandbox,
                "opencode",
                "run",
                "--standalone",
                "--model",
                config.model,
                "--format",
                "json",
                "--",
                prompt,
            ],
            env=env,
            start_new_session=True,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        stage = "io_error"
        with closing(chunks(proc, deadline, cancel)) as stream:
            for stdout, chunk in stream:
                if not stdout:
                    stderr.extend(chunk)
                    del stderr[:-8192]
                    continue
                if chunk:
                    parser.feed(chunk)
                else:
                    parser.finish()
                    result.protocol_complete = parser.complete
                remaining(deadline, cancel)
                failure = _protocol_failure(result.events)
                if failure is not None:
                    result.termination_reason = failure
                    break
                if not chunk and not result.protocol_complete:
                    result.error = "stdout ended without a complete OpenCode session"
                    if proc.poll() not in (0, None):
                        result.termination_reason = "nonzero_exit"
                    break
            else:
                remaining(deadline, cancel)
                abort = False
                result.termination_reason = (
                    "completed" if proc.returncode == 0 else "nonzero_exit"
                )
    except (Cancelled, KeyboardInterrupt) as exc:
        result.cleanup_error = "; ".join(getattr(exc, "__notes__", ())) or None
        result.termination_reason = "cancelled"
    except DeadlineExpired as exc:
        result.cleanup_error = "; ".join(getattr(exc, "__notes__", ())) or None
        result.termination_reason = "timeout"
    except (
        OSError,
        ValueError,
        RecursionError,
        KeyError,
        PreflightError,
        subprocess.SubprocessError,
    ) as exc:
        result.cleanup_error = "; ".join(getattr(exc, "__notes__", ())) or None
        result.error = str(exc)[:1024]
        result.termination_reason = (
            "cancelled" if cancel is not None and cancel.is_set() else stage
        )
    finally:
        if proc is not None:
            # Close failures matter even after clean EOF. Attempt both closes.
            errors = _abort(proc, config.sandbox, env, result) if abort else []
            if abort:
                try:
                    _stderr_tail(proc, stderr)
                except (OSError, ValueError) as exc:
                    errors.append(f"stderr drain: {exc}")
            close_errors = close_pipes(proc)
            if close_errors and not abort:
                result.termination_reason = "io_error"
                errors.extend(_abort(proc, config.sandbox, env, result))
            errors.extend(close_errors)
            result.cleanup_error = "; ".join(errors) or None
            result.returncode = proc.returncode
        result.stderr_tail = stderr.decode("utf-8", errors="replace")
        result.duration_seconds = time.monotonic() - start
    return result
