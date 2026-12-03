"""Trusted operator task definitions."""

import math
import os
import re
import stat
from dataclasses import dataclass
from pathlib import Path

from .json_data import json_object

MAX_OUTPUT_BYTES = 8192
MAX_ARGV_BYTES = 32 * 1024
MAX_TASK_BYTES = 1024 * 1024
MAX_REQUIREMENTS = 16
MAX_REQUIREMENT_DESCRIPTION_BYTES = 512
_REQUIREMENT_ID = re.compile(r"[a-z0-9]+(?:[._-][a-z0-9]+)*")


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
class RequirementDefinition:
    requirement_id: str
    description: str
    command: VerificationCommand

    def __post_init__(self) -> None:
        if (
            not isinstance(self.requirement_id, str)
            or len(self.requirement_id) > 64
            or _REQUIREMENT_ID.fullmatch(self.requirement_id) is None
        ):
            raise ValueError(
                "invalid requirement ID (expected 1 to 64 ASCII characters)"
            )
        description = _text(
            self.description,
            "requirement description",
            MAX_REQUIREMENT_DESCRIPTION_BYTES,
        )
        if not description.isprintable():
            raise ValueError(
                "requirement description must be printable single-line text"
            )
        if not isinstance(self.command, VerificationCommand):
            raise TypeError("requirement command must be a VerificationCommand")
        if (
            self.command.expected_exit_codes != (0,)
            or self.command.expected_stdout is not None
        ):
            raise ValueError(
                "requirement commands use the requirement completion protocol"
            )


@dataclass(frozen=True)
class TaskDefinition:
    task_id: str
    description: str
    implementation_prompt: str
    verification_commands: tuple[VerificationCommand, ...]
    agent_timeout_seconds: float = 300
    max_attempts: int = 1
    task_timeout_seconds: float = 600
    requirements: tuple[RequirementDefinition, ...] = ()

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
        if (
            not isinstance(self.requirements, tuple)
            or len(self.requirements) > MAX_REQUIREMENTS
            or any(
                not isinstance(item, RequirementDefinition)
                for item in self.requirements
            )
        ):
            raise ValueError(
                f"requirements must contain up to {MAX_REQUIREMENTS} definitions"
            )
        if len({item.requirement_id for item in self.requirements}) != len(
            self.requirements
        ):
            raise ValueError("duplicate requirement ID")


def _array(value: object) -> list:
    if not isinstance(value, list):
        raise TypeError("expected a JSON array")
    return value


def _command(value: object) -> VerificationCommand:
    if not isinstance(value, dict):
        raise TypeError("verification command must be an object")
    obj = value.copy()
    obj["argv"] = tuple(_array(obj["argv"]))
    if "expected_exit_codes" in obj:
        obj["expected_exit_codes"] = tuple(_array(obj["expected_exit_codes"]))
    return VerificationCommand(**obj)


def _requirement(value: object) -> RequirementDefinition:
    if not isinstance(value, dict):
        raise TypeError("requirement must be an object")
    obj = value.copy()
    obj["command"] = _command(obj["command"])
    return RequirementDefinition(**obj)


def _open_nonblocking(path: str, flags: int) -> int:
    # A FIFO may have replaced the path by the time it is opened.
    return os.open(path, flags | os.O_NONBLOCK)


def load_task(path: str | Path, *, require_regular: bool = False) -> TaskDefinition:
    """Load a task, optionally checking the opened file type before reading."""
    try:
        with open(
            Path(path), "rb", opener=_open_nonblocking if require_regular else None
        ) as file:
            if require_regular and not stat.S_ISREG(os.fstat(file.fileno()).st_mode):
                raise ValueError("task file must be a regular file")
            raw = file.read(MAX_TASK_BYTES + 1)
        if len(raw) > MAX_TASK_BYTES:
            raise ValueError("task file exceeds 1 MiB")
        data = json_object(raw)
        commands = _array(data.pop("verification_commands"))
        requirements = _array(data.pop("requirements", []))
        if not 1 <= len(commands) <= 16:
            raise ValueError("verification_commands must contain 1 to 16 commands")
        if len(requirements) > MAX_REQUIREMENTS:
            raise ValueError(
                f"requirements must contain up to {MAX_REQUIREMENTS} definitions"
            )
        return TaskDefinition(
            verification_commands=tuple(_command(obj) for obj in commands),
            requirements=tuple(_requirement(obj) for obj in requirements),
            **data,
        )
    except (OSError, ValueError, TypeError, KeyError, RecursionError) as exc:
        raise ValueError(f"invalid task definition: {str(exc)[:512]}") from exc
