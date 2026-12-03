"""Bounded pipe reads and process cleanup shared by inspection and execution."""

import os
import selectors
import signal
import subprocess
import time
from collections.abc import Callable, Generator, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from threading import Event, Lock, current_thread, main_thread
from types import FrameType
from typing import Literal, Never

type SandboxStop = Literal["not_requested", "succeeded", "failed"]

_CLEANUP_TIMEOUT_SECONDS = 40
_process_marker = object()


def _refresh_process_marker() -> None:
    global _process_marker
    _process_marker = object()


if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=_refresh_process_marker)


class _SingleUseAdmission[Binding]:
    """An in-process claim bound to one set of trusted operation inputs."""

    def __init__(self, label: str, binding: Binding) -> None:
        self._label = label
        self._binding = binding
        self._owner = (os.getpid(), _process_marker)
        self._lock = Lock()
        self._used = False

    def __reduce_ex__(self, protocol: int) -> Never:
        raise TypeError(f"{self._label} cannot be copied or serialized")

    def _check_process(self) -> None:
        # Check before acquiring a mutex that may have been held at fork.
        if self._owner != (os.getpid(), _process_marker):
            raise ValueError(f"{self._label} requires its originating process")

    def _check_binding(self, binding: Binding) -> None:
        if self._binding != binding:
            raise ValueError(f"{self._label} does not match the launch")

    def _claim(
        self, binding: Binding, validate: Callable[[], object] | None = None
    ) -> None:
        self._check_process()
        with self._lock:
            if self._used:
                raise ValueError(f"{self._label} was already used")
            self._check_binding(binding)
            if validate is not None:
                validate()
            self._used = True

    def _revoke(self) -> None:
        self._check_process()
        with self._lock:
            self._used = True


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
    interrupted: bool = False

    def _mark_interrupt(self, exc: BaseException) -> None:
        if isinstance(exc, KeyboardInterrupt) or isinstance(
            exc.__cause__, KeyboardInterrupt
        ):
            self.interrupted = True

    def _record_error(self, label: str, exc: BaseException) -> None:
        self._mark_interrupt(exc)
        self.errors.append(f"{label}: {cleanup_detail(exc)}")

    @property
    def legacy_stop(self) -> SandboxStop:
        return "succeeded" if self.stop_command == "succeeded" else "failed"

    @property
    def complete(self) -> bool:
        from .preflight import valid_sandbox_id

        return (
            valid_sandbox_id(self.sandbox_id)
            and self.identity_confirmed_before_stop is True
            and type(self.stop_command) is str
            and self.stop_command == "succeeded"
            and self.termination_confirmed is True
            and self.stopped_confirmed is True
            and self.zero_sessions_confirmed is True
            and self.client_reaped is True
            and self.readers_closed is True
            and self.deadline_met is True
            and self.interrupted is False
            and type(self.errors) is list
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


@contextmanager
def _defer_cleanup_sigint(capture: CleanupCapture | None) -> Iterator[None]:
    """Keep default SIGINT from unwinding launched, main-thread strict cleanup."""
    if capture is None or current_thread() is not main_thread():
        yield
        return
    previous = signal.getsignal(signal.SIGINT)
    if previous is not signal.default_int_handler:
        yield
        return

    interrupted = False

    def defer(_signum: int, _frame: FrameType | None) -> None:
        nonlocal interrupted
        interrupted = True

    try:
        signal.signal(signal.SIGINT, defer)
        yield
    finally:
        signal.signal(signal.SIGINT, previous)
        # Sample after restoration so a signal during publication still lands
        # in the published receipt and its caller's cleanup diagnostics.
        if interrupted and capture.receipt is not None:
            capture.receipt.interrupted = True
            capture.receipt.errors.append("cleanup interrupted by SIGINT")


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
    proc: subprocess.Popen[bytes],
    label: str,
    deadline: float | None,
    mark_interrupt: Callable[[KeyboardInterrupt], None] | None = None,
) -> tuple[bool, list[str]]:
    errors = []
    try:
        proc.kill()
    except (OSError, subprocess.SubprocessError, KeyboardInterrupt) as exc:
        if mark_interrupt is not None and isinstance(exc, KeyboardInterrupt):
            mark_interrupt(exc)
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
        if mark_interrupt is not None and isinstance(exc, KeyboardInterrupt):
            mark_interrupt(exc)
        errors.append(f"{label} reap: {cleanup_detail(exc)}")
        return False, errors
    return True, errors


def kill_and_reap(
    proc: subprocess.Popen[bytes],
    label: str,
    mark_interrupt: Callable[[KeyboardInterrupt], None] | None = None,
) -> list[str]:
    return _kill_and_reap(proc, label, None, mark_interrupt)[1]


def close_pipes(
    proc: subprocess.Popen[bytes],
    mark_interrupt: Callable[[KeyboardInterrupt], None] | None = None,
) -> list[str]:
    errors = []
    for pipe in (proc.stdout, proc.stderr):
        if pipe is not None:
            try:
                pipe.close()
            except (OSError, ValueError, KeyboardInterrupt) as exc:
                if mark_interrupt is not None and isinstance(exc, KeyboardInterrupt):
                    mark_interrupt(exc)
                errors.append(f"pipe close: {cleanup_detail(exc)}")
    return errors


def collect_stop_receipt(
    stop: Callable[[], CleanupReceipt],
    proc: subprocess.Popen[bytes],
    sandbox_id: str | None,
    deadline: float | None,
) -> CleanupReceipt:
    """Validate stop evidence before finalization and independently reap on failure."""
    failed = CleanupReceipt(sandbox_id, stop_command="failed")
    try:
        receipt = stop()
    except KeyboardInterrupt as exc:
        failed._record_error("sandbox cleanup interrupted", exc)
    else:
        if (
            type(receipt) is CleanupReceipt
            and getattr(receipt, "sandbox_id", object()) == sandbox_id
            and type(receipt.stop_command) is str
            and receipt.stop_command in ("not_requested", "succeeded", "failed")
            and all(
                type(flag) is bool
                for flag in (
                    receipt.identity_confirmed_before_stop,
                    receipt.stopped_confirmed,
                    receipt.zero_sessions_confirmed,
                    receipt.termination_confirmed,
                    receipt.client_reaped,
                    receipt.readers_closed,
                    receipt.deadline_met,
                    receipt.interrupted,
                )
            )
            and type(errors := getattr(receipt, "errors", None)) is list
            and all(type(error) is str for error in errors)
        ):
            return receipt
        failed.errors.append("malformed cleanup receipt from sandbox stop")
        if type(receipt) is CleanupReceipt and receipt.interrupted is True:
            failed.interrupted = True
    failed.client_reaped, errors = _kill_and_reap(
        proc, "sbx exec", deadline, failed._mark_interrupt
    )
    failed.errors.extend(errors)
    return failed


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
        # Strict cleanup uses one deadline for identity checks and stop.
        identity_deadline = deadline if deadline is not None else time.monotonic() + 5
        if deadline is not None:
            remaining(identity_deadline, None)
        check_identity(identity_deadline)
        if deadline is not None:
            remaining(identity_deadline, None)
        receipt.identity_confirmed_before_stop = True
    except (Exception, KeyboardInterrupt) as exc:  # noqa: BLE001
        receipt._record_error("sandbox identity unresolved; stop skipped", exc)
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
            receipt._record_error("sbx stop launch", exc)
    receipt.client_reaped, errors = _kill_and_reap(
        proc, "sbx exec", deadline, receipt._mark_interrupt
    )
    receipt.errors.extend(errors)
    if stop is not None:
        try:
            code = stop.wait(timeout=_cleanup_timeout(30, deadline))
            if code == 0:
                receipt.stop_command = "succeeded"
            else:
                receipt.errors.append(f"sbx stop exited {code}")
        except (OSError, subprocess.SubprocessError, KeyboardInterrupt) as exc:
            receipt._record_error("sbx stop wait", exc)
            receipt.errors.extend(
                _kill_and_reap(stop, "sbx stop", deadline, receipt._mark_interrupt)[1]
            )
    return receipt
