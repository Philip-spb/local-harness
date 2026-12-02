"""Bounded pipe reads and process cleanup shared by inspection and execution."""

import os
import selectors
import subprocess
import time
from collections.abc import Callable, Generator
from dataclasses import dataclass, field
from threading import Event
from typing import Literal

type SandboxStop = Literal["not_requested", "succeeded", "failed"]

_CLEANUP_TIMEOUT_SECONDS = 40


@dataclass
class CleanupReceipt:
    """Evidence for one sandbox cleanup, independent of the execution outcome."""

    sandbox_id: str | None
    identity_confirmed_before_stop: bool = False
    stop_command: SandboxStop = "not_requested"
    stopped_confirmed: bool = False
    zero_sessions_confirmed: bool = False
    termination_confirmed: bool = False
    client_reaped: bool = False
    readers_closed: bool = False
    deadline_met: bool = False
    errors: list[str] = field(default_factory=list)

    @property
    def legacy_stop(self) -> SandboxStop:
        return "succeeded" if self.stop_command == "succeeded" else "failed"

    @property
    def complete(self) -> bool:
        from .preflight import valid_sandbox_id

        return (
            valid_sandbox_id(self.sandbox_id)
            and self.identity_confirmed_before_stop is True
            and self.stop_command == "succeeded"
            and self.termination_confirmed is True
            and self.stopped_confirmed is True
            and self.zero_sessions_confirmed is True
            and self.client_reaped is True
            and self.readers_closed is True
            and self.deadline_met is True
            and not self.errors
        )


@dataclass
class CleanupCapture:
    """Internal opt-in to stop a launched operation and collect its receipt."""

    receipt: CleanupReceipt | None = None
    _readers_initialized: bool = field(default=False, init=False, repr=False)

    def _reset(self) -> None:
        self.receipt = None
        self._readers_initialized = False

    def _record_readers(
        self,
        receipt: CleanupReceipt,
        proc: subprocess.Popen[bytes],
        close_errors: list[str],
    ) -> None:
        # Both exec streams are configured with PIPE. DEVNULL stop clients have
        # no readers, and an operation that never launched has no cleanup receipt.
        closed = True
        for name, pipe in (("stdout", proc.stdout), ("stderr", proc.stderr)):
            if pipe is None:
                receipt.errors.append(f"required {name} reader is missing")
                closed = False
            elif pipe.closed is not True:
                receipt.errors.append(f"required {name} reader closure not confirmed")
                closed = False
        if not self._readers_initialized:
            receipt.errors.append("required exec readers did not initialize")
        receipt.readers_closed = (
            closed and self._readers_initialized and not close_errors
        )

    def _publish(self, receipt: CleanupReceipt, deadline: float) -> None:
        receipt.deadline_met = time.monotonic() < deadline
        if not receipt.deadline_met:
            receipt.errors.append("cleanup deadline reached (DeadlineExpired)")
        self.receipt = receipt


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
    proc: subprocess.Popen[bytes],
    deadline: float,
    cancel: Event | None,
    *,
    _cleanup: CleanupCapture | None = None,
) -> Generator[tuple[bool, bytes], None, None]:
    """Yield (is_stdout, chunk), including EOF for each pipe."""
    with selectors.DefaultSelector() as selector:
        for pipe in (proc.stderr, proc.stdout):
            if pipe is None:
                raise OSError("missing subprocess pipe")
            selector.register(pipe, selectors.EVENT_READ)
        if _cleanup is not None:
            _cleanup._readers_initialized = True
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


def _cleanup_timeout(limit: float, deadline: float | None) -> float:
    return (
        limit if deadline is None else min(limit, max(0.0, deadline - time.monotonic()))
    )


def cleanup_detail(exc: BaseException) -> str:
    detail = (str(exc) or type(exc).__name__)[:256]
    notes = getattr(exc, "__notes__", ())
    return f"{detail} ({notes[0][:256]})" if notes else detail


def _kill_and_reap(
    proc: subprocess.Popen[bytes], label: str, deadline: float | None
) -> tuple[bool, list[str]]:
    errors = []
    try:
        proc.kill()
    except (OSError, subprocess.SubprocessError, KeyboardInterrupt) as exc:
        errors.append(f"{label} kill: {cleanup_detail(exc)}")
    try:
        timeout = _cleanup_timeout(5, deadline)
        try:
            proc.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            if timeout == 5:
                raise
            # A clipped wait can exhaust the receipt deadline. Give a killed
            # client a bounded emergency reap even when the receipt is incomplete.
            proc.wait(timeout=5)
    except (OSError, subprocess.SubprocessError, KeyboardInterrupt) as exc:
        errors.append(f"{label} reap: {cleanup_detail(exc)}")
        return False, errors
    return True, errors


def kill_and_reap(proc: subprocess.Popen[bytes], label: str) -> list[str]:
    return _kill_and_reap(proc, label, None)[1]


def close_pipes(proc: subprocess.Popen[bytes]) -> list[str]:
    errors = []
    for pipe in (proc.stdout, proc.stderr):
        if pipe is not None:
            try:
                pipe.close()
            except (OSError, ValueError, KeyboardInterrupt) as exc:
                errors.append(f"pipe close: {cleanup_detail(exc)}")
    return errors


def stop_and_reap(
    proc: subprocess.Popen[bytes],
    sandbox: str,
    sandbox_id: str | None,
    env: dict[str, str],
    check_identity: Callable[[float], None],
    *,
    deadline: float | None = None,
) -> CleanupReceipt:
    receipt = CleanupReceipt(sandbox_id)
    stop = None
    try:
        identity_deadline = time.monotonic() + 5
        if deadline is not None:
            identity_deadline = min(identity_deadline, deadline)
            remaining(identity_deadline, None)
        check_identity(identity_deadline)
        if deadline is not None:
            remaining(identity_deadline, None)
        receipt.identity_confirmed_before_stop = True
    except (Exception, KeyboardInterrupt) as exc:  # noqa: BLE001
        receipt.errors.append(
            f"sandbox identity unresolved; stop skipped: {cleanup_detail(exc)}"
        )
    else:
        receipt.stop_command = "failed"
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
            receipt.errors.append(f"sbx stop launch: {cleanup_detail(exc)}")
    receipt.client_reaped, errors = _kill_and_reap(proc, "sbx exec", deadline)
    receipt.errors.extend(errors)
    if stop is not None:
        try:
            code = stop.wait(timeout=_cleanup_timeout(30, deadline))
            if code == 0:
                receipt.stop_command = "succeeded"
            else:
                receipt.errors.append(f"sbx stop exited {code}")
        except (OSError, subprocess.SubprocessError, KeyboardInterrupt) as exc:
            receipt.errors.append(f"sbx stop wait: {cleanup_detail(exc)}")
            receipt.errors.extend(_kill_and_reap(stop, "sbx stop", deadline)[1])
    return receipt
