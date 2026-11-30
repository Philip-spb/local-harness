"""Trusted operator task definitions."""

import math
from dataclasses import dataclass
from pathlib import Path

from .json_data import json_object

MAX_OUTPUT_BYTES = 8192
MAX_ARGV_BYTES = 32 * 1024
MAX_TASK_BYTES = 1024 * 1024


def _text(value: object, label: str, limit: int) -> str:
    if (
        isinstance(value, str)
        and len(value) <= limit
        and value.strip()
        and "\0" not in value
        and len(value.encode("utf-8")) <= limit
    ):
        return value
    raise ValueError(
        f"{label} must be nonempty UTF-8 of at most {limit} bytes without NUL"
    )


def _timeout(value: object, field: str) -> None:
    if (
        type(value) not in (int, float)
        or not 0 < value <= 86400
        or not math.isfinite(value)
    ):
        raise ValueError(f"{field} must be positive and at most 86400 seconds")


@dataclass(frozen=True)
class VerificationCommand:
    argv: tuple[str, ...]
    expected_exit_codes: tuple[int, ...] = (0,)
    expected_stdout: str | None = None
    timeout_seconds: float = 30

    def __post_init__(self) -> None:
        if not isinstance(self.argv, tuple) or not 1 <= len(self.argv) <= 64:
            raise ValueError("argv must contain 1 to 64 arguments")
        if _text(self.argv[0], "command", 8192).startswith("-"):
            raise ValueError("command must not start with a dash")
        total = len(self.argv[0].encode("utf-8")) + 1
        for arg in self.argv[1:]:
            if not isinstance(arg, str) or "\0" in arg or len(arg) > 8192:
                raise ValueError("invalid command argument")
            size = len(arg.encode("utf-8"))
            if size > 8192:
                raise ValueError("invalid command argument")
            total += size + 1
            if total > MAX_ARGV_BYTES:
                raise ValueError(
                    f"argv exceeds the aggregate limit of {MAX_ARGV_BYTES} encoded bytes including terminators"
                )
        if (
            not isinstance(self.expected_exit_codes, tuple)
            or not self.expected_exit_codes
            or any(
                type(code) is not int or not 0 <= code <= 255 or code in (125, 126, 127)
                for code in self.expected_exit_codes
            )
            or len(set(self.expected_exit_codes)) != len(self.expected_exit_codes)
        ):
            raise ValueError(
                "expected_exit_codes must contain unique codes in 0–255 excluding 125–127"
            )
        if self.expected_stdout is not None and (
            not isinstance(self.expected_stdout, str)
            or len(self.expected_stdout) > MAX_OUTPUT_BYTES
            or len(self.expected_stdout.encode("utf-8")) > MAX_OUTPUT_BYTES
        ):
            raise ValueError(
                f"expected_stdout must be UTF-8 of at most {MAX_OUTPUT_BYTES} bytes"
            )
        _timeout(self.timeout_seconds, "timeout_seconds")


@dataclass(frozen=True)
class TaskDefinition:
    task_id: str
    description: str
    implementation_prompt: str
    verification_commands: tuple[VerificationCommand, ...]
    agent_timeout_seconds: float = 300
    max_attempts: int = 1
    task_timeout_seconds: float = 600

    def __post_init__(self) -> None:
        _text(self.task_id, "task_id", 256)
        _text(self.description, "description", 4096)
        _text(self.implementation_prompt, "implementation_prompt", 32768)
        if (
            not isinstance(self.verification_commands, tuple)
            or not 1 <= len(self.verification_commands) <= 16
            or any(
                not isinstance(cmd, VerificationCommand)
                for cmd in self.verification_commands
            )
        ):
            raise ValueError("verification_commands must contain 1 to 16 commands")
        _timeout(self.agent_timeout_seconds, "agent_timeout_seconds")
        _timeout(self.task_timeout_seconds, "task_timeout_seconds")
        if type(self.max_attempts) is not int or not 1 <= self.max_attempts <= 16:
            raise ValueError("max_attempts must be an integer from 1 to 16")


def _array(value: object) -> list:
    if not isinstance(value, list):
        raise TypeError("expected a JSON array")
    return value


def load_task(path: str | Path) -> TaskDefinition:
    try:
        with Path(path).open("rb") as file:
            raw = file.read(MAX_TASK_BYTES + 1)
        if len(raw) > MAX_TASK_BYTES:
            raise ValueError("task file exceeds 1 MiB")
        data = json_object(raw)
        commands = []
        for obj in _array(data.pop("verification_commands")):
            if not isinstance(obj, dict):
                raise TypeError("verification command must be an object")
            obj["argv"] = tuple(_array(obj["argv"]))
            if "expected_exit_codes" in obj:
                obj["expected_exit_codes"] = tuple(_array(obj["expected_exit_codes"]))
            commands.append(VerificationCommand(**obj))
        return TaskDefinition(verification_commands=tuple(commands), **data)
    except (OSError, ValueError, TypeError, KeyError, RecursionError) as exc:
        raise ValueError(f"invalid task definition: {str(exc)[:512]}") from exc
