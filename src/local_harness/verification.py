"""Run operator-specified verification commands inside the selected sandbox."""

import subprocess
import time
from contextlib import closing
from dataclasses import dataclass
from threading import Event
from typing import Literal

from .preflight import (
    PreflightError,
    check_sandbox_identity,
    client_env,
    inspect_sandbox,
)
from .process import (
    Cancelled,
    DeadlineExpired,
    SandboxStop,
    chunks,
    close_pipes,
    remaining,
    stop_and_reap,
)
from .runner import RunnerConfig
from .task import MAX_OUTPUT_BYTES, VerificationCommand

type VerificationStatus = Literal[
    "passed",
    "mismatch",
    "timeout",
    "cancelled",
    "preflight_error",
    "launch_error",
    "io_error",
    "client_error",
]


@dataclass
class VerificationResult:
    status: VerificationStatus = "preflight_error"
    returncode: int | None = None
    stdout: str = ""
    stderr: str = ""
    stdout_truncated: bool = False
    stderr_truncated: bool = False
    duration_seconds: float = 0.0
    error: str | None = None
    sandbox_stop: SandboxStop = "not_requested"
    cleanup_error: str | None = None
    stdout_matched: bool | None = None
    sandbox_id: str | None = None


def verify(
    command: VerificationCommand,
    config: RunnerConfig,
    *,
    cancel: Event | None = None,
    execution_deadline: float | None = None,
    capture_limit: int = MAX_OUTPUT_BYTES,
) -> VerificationResult:
    if type(capture_limit) is not int or not 1 <= capture_limit <= 1024 * 1024:
        raise ValueError("invalid verification capture limit")
    result = VerificationResult()
    start = time.monotonic()
    deadline = start + command.timeout_seconds
    if execution_deadline is not None:
        deadline = min(deadline, execution_deadline)
    env = client_env()
    stdout = bytearray()
    stderr = bytearray()

    def check_identity(cleanup_deadline: float) -> None:
        check_sandbox_identity(config.sandbox, result.sandbox_id, cleanup_deadline, env)

    proc = None
    abort = True
    stage: VerificationStatus = "preflight_error"
    try:
        remaining(deadline, cancel)
        result.sandbox_id = inspect_sandbox(
            config.sandbox, deadline, cancel, env, config.sandbox_id
        )
        remaining(deadline, cancel)
        stage = "launch_error"
        proc = subprocess.Popen(
            [
                "sbx",
                "--no-input",
                "exec",
                "--no-progress",
                "-w",
                config.workdir,
                "--",
                config.sandbox,
                *command.argv,
            ],
            env=env,
            start_new_session=True,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        stage = "io_error"
        with closing(chunks(proc, deadline, cancel)) as stream:
            for is_stdout, chunk in stream:
                buffer = stdout if is_stdout else stderr
                room = capture_limit - len(buffer)
                buffer.extend(chunk[:room])
                if len(chunk) > room:
                    if is_stdout:
                        result.stdout_truncated = True
                    else:
                        result.stderr_truncated = True
        remaining(deadline, cancel)
        code = proc.returncode
        if code is None or not 0 <= code <= 255 or code in (125, 126, 127):
            result.status = "client_error"
            result.error = "sbx exec did not provide an unambiguous command exit status"
        else:
            abort = False
            if command.expected_stdout is not None:
                result.stdout_matched = (
                    not result.stdout_truncated
                    and stdout == command.expected_stdout.encode("utf-8")
                )
            if code not in command.expected_exit_codes:
                result.status = "mismatch"
                result.error = (
                    f"expected exit code in {command.expected_exit_codes}, got {code}"
                )
            elif result.stdout_matched is False:
                result.status = "mismatch"
                result.error = "stdout did not exactly match the expected UTF-8 bytes"
            else:
                result.status = "passed"
    except (Cancelled, KeyboardInterrupt, DeadlineExpired) as exc:
        result.status = "timeout" if isinstance(exc, DeadlineExpired) else "cancelled"
        result.cleanup_error = "; ".join(getattr(exc, "__notes__", ()))[:1024] or None
    except (
        OSError,
        ValueError,
        RecursionError,
        KeyError,
        PreflightError,
        subprocess.SubprocessError,
    ) as exc:
        result.status = "cancelled" if cancel is not None and cancel.is_set() else stage
        result.error = str(exc)[:1024]
        result.cleanup_error = "; ".join(getattr(exc, "__notes__", ()))[:1024] or None
    finally:
        if proc is not None:
            errors = []
            if abort:
                result.sandbox_stop, errors = stop_and_reap(
                    proc, config.sandbox, env, check_identity
                )
            close_errors = close_pipes(proc)
            if not abort:
                if close_errors:
                    result.status = "io_error"
                    result.error = result.error or "failed to close verification pipes"
                try:
                    remaining(deadline, cancel)
                except (Cancelled, DeadlineExpired) as exc:
                    result.status = (
                        "cancelled" if isinstance(exc, Cancelled) else "timeout"
                    )
                if result.status not in ("passed", "mismatch"):
                    result.sandbox_stop, errors = stop_and_reap(
                        proc, config.sandbox, env, check_identity
                    )
            errors.extend(close_errors)
            result.cleanup_error = "; ".join(error[:256] for error in errors) or None
            result.returncode = proc.returncode
        result.stdout = stdout.decode("utf-8", errors="replace")
        result.stderr = stderr.decode("utf-8", errors="replace")
        result.duration_seconds = time.monotonic() - start
    return result
