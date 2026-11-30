"""Bounded pipe reads and process cleanup shared by inspection and execution."""

import os
import selectors
import subprocess
import time
from collections.abc import Generator
from threading import Event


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
        errors.append(f"{label} kill: {exc}")
    try:
        proc.wait(timeout=5)
    except (OSError, subprocess.SubprocessError) as exc:
        errors.append(f"{label} reap: {exc}")
    return errors


def close_pipes(proc: subprocess.Popen[bytes]) -> list[str]:
    errors = []
    for pipe in (proc.stdout, proc.stderr):
        if pipe is not None:
            try:
                pipe.close()
            except (OSError, ValueError) as exc:
                errors.append(f"pipe close: {exc}")
    return errors
