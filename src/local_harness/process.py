"""Bounded pipe reads and process cleanup shared by inspection and execution."""

import os
import selectors
import subprocess
import time
from collections.abc import Callable, Generator
from threading import Event
from typing import Literal

type SandboxStop = Literal["not_requested", "succeeded", "failed"]


class Cancelled(Exception):
    pass


class DeadlineExpired(Exception):
    pass


def remaining(deadline: float, cancel: Event | None) -> float:
    seconds = deadline - time.monotonic()
    if cancel is not None and cancel.is_set():
        raise Cancelled
    if seconds <= 0:
        raise DeadlineExpired
    return seconds


def chunks(
    proc: subprocess.Popen[bytes], deadline: float, cancel: Event | None
) -> Generator[tuple[bool, bytes], None, None]:
    """Yield (is_stdout, chunk), including EOF for each pipe."""
    with selectors.DefaultSelector() as selector:
        for pipe in (proc.stderr, proc.stdout):
            if pipe is None:
                raise OSError("missing subprocess pipe")
            selector.register(pipe, selectors.EVENT_READ)
        while True:
            delay = remaining(deadline, cancel)
            if not selector.get_map() and proc.poll() is not None:
                remaining(deadline, cancel)
                return
            for key, _ in selector.select(min(delay, 0.1)):
                chunk = os.read(key.fd, 65536)
                if not chunk:
                    selector.unregister(key.fileobj)
                yield key.fileobj is proc.stdout, chunk


def kill_and_reap(proc: subprocess.Popen[bytes], label: str) -> list[str]:
    errors = []
    try:
        proc.kill()
    except (OSError, subprocess.SubprocessError) as exc:
        errors.append(f"{label} kill: {str(exc)[:256]}")
    try:
        proc.wait(timeout=5)
    except (OSError, subprocess.SubprocessError) as exc:
        errors.append(f"{label} reap: {str(exc)[:256]}")
    return errors


def close_pipes(proc: subprocess.Popen[bytes]) -> list[str]:
    errors = []
    for pipe in (proc.stdout, proc.stderr):
        if pipe is not None:
            try:
                pipe.close()
            except (OSError, ValueError) as exc:
                errors.append(f"pipe close: {str(exc)[:256]}")
    return errors


def stop_and_reap(
    proc: subprocess.Popen[bytes],
    sandbox: str,
    env: dict[str, str],
    check_identity: Callable[[float], None],
) -> tuple[SandboxStop, list[str]]:
    errors: list[str] = []
    stop = None
    status: SandboxStop = "failed"
    try:
        check_identity(time.monotonic() + 5)
    except (Exception, KeyboardInterrupt) as exc:  # noqa: BLE001
        errors.append(
            f"sandbox identity unresolved; stop skipped: "
            f"{(str(exc) or type(exc).__name__)[:256]}"
        )
    else:
        try:
            stop = subprocess.Popen(
                ["sbx", "--no-input", "stop", sandbox],
                env=env,
                start_new_session=True,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
        except (
            OSError,
            ValueError,
            subprocess.SubprocessError,
            KeyboardInterrupt,
        ) as exc:
            errors.append(f"sbx stop launch: {str(exc)[:256]}")
    errors.extend(kill_and_reap(proc, "sbx exec"))
    if stop is not None:
        try:
            code = stop.wait(timeout=30)
            if code == 0:
                status = "succeeded"
            else:
                errors.append(f"sbx stop exited {code}")
        except (OSError, subprocess.SubprocessError) as exc:
            errors.append(f"sbx stop wait: {str(exc)[:256]}")
            errors.extend(kill_and_reap(stop, "sbx stop"))
    return status, errors
