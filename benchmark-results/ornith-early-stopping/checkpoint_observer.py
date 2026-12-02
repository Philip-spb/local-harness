"""Observe tool boundaries without blocking stream processing or scoring live."""

import os
import subprocess
import sys
import time
from contextlib import closing
from dataclasses import asdict
from pathlib import Path
from threading import Event, Lock, Thread

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from benchmark_support.artifacts import (
    MAX_BYTES,
    MAX_READS,
    MODULES,
    decode_artifact,
    digest,
    encoded_size,
)
from benchmark_support.transport import ARTIFACT_SOURCE

from local_harness.events import RunEvents
from local_harness.preflight import client_env
from local_harness.process import (
    Cancelled,
    DeadlineExpired,
    chunks,
    close_pipes,
    kill_and_reap,
    remaining,
)

MAX_ARTIFACTS = 6
MIN_INTERVAL_SECONDS = 2
MAX_FRAME = 1 + encoded_size(MAX_BYTES)
MODIFYING_TOOLS = frozenset({"write", "edit", "shell", "execute", "apply_patch"})
READER = ARTIFACT_SOURCE + "\nstream_checkpoints(sys.argv[1])"


class CheckpointObserver:
    def __init__(
        self, worker: str, module: str, baseline: bytes, cancel: Event
    ) -> None:
        if module not in MODULES or len(baseline) > MAX_BYTES:
            raise ValueError("unsupported checkpoint input")
        self.worker = worker
        self.module = module
        self.baseline = baseline
        self.cancel = cancel
        self.artifacts: dict[str, bytes] = {}
        self.timeline: list[dict] = []
        self.stats = dict.fromkeys(
            (
                "triggers",
                "requests",
                "busy",
                "rate_limited",
                "capped",
                "unchanged",
                "rejected",
                "incomplete",
            ),
            0,
        )
        self.setup_seconds = 0.0
        self.callback_seconds = 0.0
        self.reader_eof: float | None = None
        self.client_exit: int | None = None
        self.shutdown_requested = False
        self.shutdown_acknowledged = False
        self.error: str | None = None
        self.cleanup_errors: list[str] = []
        self._lock = Lock()
        self._ready = Event()
        self._done = Event()
        self._reader_ok = False
        self._proc: subprocess.Popen[bytes] | None = None
        self._thread: Thread | None = None
        self._pending: dict | None = None
        self._last_request = float("-inf")
        self._seen_tools = 0
        self._last_digest = digest(baseline)

    def start(self, deadline: float) -> None:
        started = time.monotonic()
        startup_deadline = min(deadline, started + 5)
        try:
            # The runner has already required zero sessions and audited this sandbox.
            env = client_env()
            remaining(startup_deadline, self.cancel)
            self._proc = subprocess.Popen(
                [
                    "sbx",
                    "--no-input",
                    "exec",
                    "--no-progress",
                    "-i",
                    "-w",
                    "/",
                    "--",
                    self.worker,
                    "/usr/local/bin/python3",
                    "-I",
                    "-B",
                    "-u",
                    "-c",
                    READER,
                    self.module,
                ],
                env=env,
                start_new_session=True,
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
            )
            if self._proc.stdin is None:
                raise OSError("checkpoint client stdin is missing")
            os.set_blocking(self._proc.stdin.fileno(), False)
            self._thread = Thread(
                target=self._receive, args=(deadline + 5,), daemon=True
            )
            try:
                self._thread.start()
            except RuntimeError as exc:
                raise OSError("checkpoint reader thread failed to start") from exc
            while not self._ready.wait(
                min(remaining(startup_deadline, self.cancel), 0.1)
            ):
                pass
            remaining(startup_deadline, self.cancel)
            if not self._reader_ok or self.error:
                raise ValueError(self.error or "checkpoint reader did not start")
        except DeadlineExpired:
            remaining(deadline, self.cancel)
            self.error = "checkpoint reader did not become ready"
            raise ValueError(self.error) from None
        finally:
            self.setup_seconds = time.monotonic() - started

    def observe(self, events: RunEvents) -> None:
        start = time.monotonic()
        try:
            if len(events.tool_calls) == self._seen_tools:
                return
            self._seen_tools = len(events.tool_calls)
            call = events.tool_calls[-1]
            if (
                events.protocol_error
                or call.status != "completed"
                or call.name not in MODIFYING_TOOLS
            ):
                return
            with self._lock:
                self.stats["triggers"] += 1
                if self.error or self.reader_eof is not None or self.shutdown_requested:
                    self.stats["incomplete"] += 1
                elif self._pending is not None:
                    self.stats["busy"] += 1
                elif (
                    self.stats["requests"] >= MAX_READS
                    or len(self.artifacts) >= MAX_ARTIFACTS
                ):
                    self.stats["capped"] += 1
                elif start - self._last_request < MIN_INTERVAL_SECONDS:
                    self.stats["rate_limited"] += 1
                else:
                    self._request(events, start)
        finally:
            self.callback_seconds += time.monotonic() - start

    def _request(self, events: RunEvents, start: float) -> None:
        try:
            if self._proc is None or self._proc.stdin is None:
                raise OSError("checkpoint client stdin is missing")
            if os.write(self._proc.stdin.fileno(), b"S") != 1:
                raise OSError("checkpoint request was not sent")
        except OSError:
            self.error = "checkpoint reader request failed"
            self.stats["incomplete"] += 1
            return
        call = events.tool_calls[-1]
        self._last_request = start
        self.stats["requests"] += 1
        self._pending = {
            "trigger_monotonic_seconds": start,
            "step": events.accepted_steps + 1,
            "tool_name": call.name,
            "tool_call_id": call.call_id,
            "reported_usage_at_trigger": {
                "accepted_finishes": events.accepted_steps,
                "generated_tokens": events.budget_usage.generated_tokens,
                "raw_token_counters": asdict(events.tokens),
            },
        }

    def _receive(self, deadline: float) -> None:
        line = bytearray()
        try:
            if self._proc is None:
                raise OSError("checkpoint client is missing")
            with closing(chunks(self._proc, deadline, self._done)) as stream:
                for is_stdout, data in stream:
                    if not is_stdout:
                        continue
                    if not data:
                        with self._lock:
                            self.reader_eof = time.monotonic()
                            if not self.shutdown_acknowledged:
                                self.error = (
                                    self.error
                                    or "checkpoint reader ended before shutdown"
                                )
                        continue
                    for index, piece in enumerate(data.split(b"\n")):
                        if index:
                            remaining(deadline, self._done)
                            self._frame(line, time.monotonic())
                            line.clear()
                        if len(line) + len(piece) > MAX_FRAME:
                            raise ValueError("oversized checkpoint frame")
                        line.extend(piece)
            if line or not self._reader_ok:
                raise ValueError("checkpoint reader ended without a complete frame")
        except (Cancelled, DeadlineExpired, OSError, ValueError):
            with self._lock:
                self.error = self.error or "checkpoint reader stream failed"
        finally:
            self._ready.set()

    def _frame(self, line: bytearray, observed: float) -> None:
        with self._lock:
            if self.shutdown_acknowledged:
                raise ValueError("unexpected frame after checkpoint shutdown")
            if line == b"Q" and self.shutdown_requested and self._pending is None:
                self.shutdown_acknowledged = True
                return
            if line == b"X" and self._pending is not None:
                self.stats["rejected"] += 1
                self._pending = None
                return
            raw = decode_artifact(bytes(line[1:]))
            if line[:1] == b"R" and not self._reader_ok and raw == self.baseline:
                self._reader_ok = True
                self._ready.set()
            elif line[:1] == b"D" and self._pending is not None:
                self._accept(raw, observed, self._pending)
                self._pending = None
            else:
                raise ValueError("unexpected checkpoint frame")

    def _accept(self, raw: bytes, observed: float, request: dict) -> None:
        sha = digest(raw)
        if sha == self._last_digest:
            self.stats["unchanged"] += 1
            return
        self._last_digest = sha
        self.artifacts.setdefault(sha, raw)
        self.timeline.append(
            dict(request, monotonic_seconds=observed, sha256=sha, size_bytes=len(raw))
        )

    def stop_collecting(self) -> None:
        with self._lock:
            if self.shutdown_requested:
                return
            self.shutdown_requested = True
            if self._proc is not None and self._proc.stdin is not None:
                try:
                    self._proc.stdin.close()
                except (OSError, ValueError):
                    self.cleanup_errors.append("checkpoint client stdin close failed")

    @property
    def cleanup_confirmed(self) -> bool:
        return (
            not self.cleanup_errors
            and (self._proc is None or type(self.client_exit) is int)
            and (self._thread is None or not self._thread.is_alive())
        )

    def close(self) -> None:
        self.stop_collecting()
        if self._proc is not None:
            proc = self._proc
            try:
                proc.wait(timeout=1)
            except (OSError, subprocess.SubprocessError):
                self.cleanup_errors.extend(kill_and_reap(proc, "checkpoint client"))
            self.client_exit = proc.returncode
            if self.client_exit != 0:
                self.error = (
                    self.error or f"checkpoint reader client exited {self.client_exit}"
                )
        if self._thread is not None:
            try:
                # A failed Thread.start does not leave a joinable thread.
                if self._thread.ident is not None:
                    self._thread.join(timeout=1)
                if self._thread.is_alive():
                    self.cleanup_errors.append("checkpoint reader thread did not exit")
            except RuntimeError as exc:
                self.cleanup_errors.append(
                    f"checkpoint reader join failed: {exc}"[:256]
                )
        self._done.set()
        if self._proc is not None:
            self.cleanup_errors.extend(close_pipes(self._proc))
        if self._pending is not None:
            self.stats["incomplete"] += 1
        if not self.shutdown_acknowledged or self.reader_eof is None:
            self.error = self.error or "checkpoint reader shutdown was not confirmed"
