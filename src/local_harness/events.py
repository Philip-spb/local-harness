"""Bounded parsing of the OpenCode v2.4.3 run protocol."""

from collections.abc import Callable
from dataclasses import dataclass, field

from .budget import BudgetUsage
from .json_data import json_object

PART_TYPES = {
    "step_start": "step-start",
    "step_finish": "step-finish",
    "tool_use": "tool",
    "text": "text",
    "reasoning": "reasoning",
}
MAX_LINE_BYTES = 1024 * 1024
MAX_TOOL_CALLS = 256
MAX_STEPS = 4096
MAX_ID = 256
MALFORMED_USAGE = "malformed token usage"


@dataclass
class ToolCall:
    name: str
    call_id: str | None
    status: str | None


@dataclass
class TokenUsage:
    input: int | None = 0
    output: int | None = 0
    reasoning: int | None = 0
    cache_read: int | None = 0
    cache_write: int | None = 0


@dataclass
class RunEvents:
    session_id: str | None = None
    tool_calls: list[ToolCall] = field(default_factory=list)
    omitted_tool_calls: int = 0
    tokens: TokenUsage = field(default_factory=TokenUsage)
    observed_tokens: TokenUsage = field(default_factory=TokenUsage)
    accepted_steps: int = 0
    budget_usage: BudgetUsage = field(default_factory=BudgetUsage)
    missing_token_fields: list[str] = field(default_factory=list)
    malformed_token_fields: list[str] = field(default_factory=list)
    finish_reason: str | None = None
    agent_error: str | None = None
    text_tail: str = ""
    invalid_records: int = 0
    protocol_error: str | None = None
    text_truncated: bool = False


def _identifier(value: object) -> str | None:
    return value if isinstance(value, str) and 0 < len(value) <= MAX_ID else None


_MISSING = object()


def _member(obj: object, key: str) -> object:
    if obj is _MISSING:
        return _MISSING
    return obj.get(key, _MISSING) if isinstance(obj, dict) else None


def _add_usage(events: RunEvents, tokens: object) -> bool:
    cache = _member(tokens, "cache")
    valid = True
    counters: list[int | None] = []
    for field_name, raw in (
        ("input", _member(tokens, "input")),
        ("output", _member(tokens, "output")),
        ("reasoning", _member(tokens, "reasoning")),
        ("cache_read", _member(cache, "read")),
        ("cache_write", _member(cache, "write")),
    ):
        if type(raw) is int and 0 <= raw <= 2**63 - 1:
            counters.append(raw)
            observed = getattr(events.observed_tokens, field_name)
            setattr(events.observed_tokens, field_name, observed + raw)
            previous = getattr(events.tokens, field_name)
            if previous is not None:
                setattr(events.tokens, field_name, previous + raw)
            continue
        counters.append(None)
        if raw is _MISSING:
            fields = events.missing_token_fields
        else:
            fields = events.malformed_token_fields
            valid = False
        if field_name not in fields:
            fields.append(field_name)
        setattr(events.tokens, field_name, None)
    events.budget_usage.record(*counters)
    return valid


class EventParser:
    def __init__(
        self, events: RunEvents, after_record: Callable[[], None] | None = None
    ) -> None:
        self._after_record = after_record
        self.events = events
        self._active: str | None = None
        self._started: set[str] = set()
        self._line = bytearray()
        self._discard = False

    @property
    def complete(self) -> bool:
        return (
            self.events.finish_reason == "stop"
            and self._active is None
            and self.events.protocol_error is None
            and self.events.agent_error is None
        )

    def _invalid(self, reason: str) -> None:
        self.events.invalid_records += 1
        self.events.protocol_error = self.events.protocol_error or reason

    def feed(self, chunk: bytes) -> None:
        for index, piece in enumerate(chunk.split(b"\n")):
            if index:
                self.finish()
            if self._discard:
                continue
            if len(self._line) + len(piece) > MAX_LINE_BYTES:
                self._invalid("oversized JSONL record")
                self._line.clear()
                self._discard = True
            else:
                self._line.extend(piece)

    def finish(self) -> None:
        if self._line.strip():
            try:
                event = json_object(self._line)
            except (ValueError, RecursionError):
                self._invalid("invalid JSONL record")
            else:
                self._record(event)
            if self._after_record is not None:
                self._after_record()
        self._line.clear()
        self._discard = False

    def _record(self, event: object) -> None:
        data = self.events
        if not isinstance(event, dict) or not isinstance(event.get("type"), str):
            self._invalid("expected a typed event")
            return
        kind = event["type"]
        session = _identifier(event.get("sessionID"))
        if session is None or data.session_id not in (None, session):
            self._invalid("invalid or conflicting session ID")
            return
        data.session_id = session
        if kind == "error":
            error = event.get("error")
            detail = error.get("data") if isinstance(error, dict) else None
            message = detail.get("message") if isinstance(detail, dict) else None
            if not isinstance(message, str) and isinstance(error, dict):
                message = error.get("message")
            data.agent_error = (
                message[:256]
                if isinstance(message, str)
                else "OpenCode reported an error"
            )
            return
        if kind not in PART_TYPES:
            return
        part = event.get("part")
        if (
            not isinstance(part, dict)
            or part.get("sessionID") != session
            or part.get("type") != PART_TYPES[kind]
        ):
            self._invalid("invalid part type or conflicting part session ID")
            return
        message = _identifier(part.get("messageID"))
        if message is None:
            self._invalid("invalid message ID")
            return
        if kind == "step_start":
            if (
                self._active is not None
                or message in self._started
                or data.finish_reason not in (None, "tool-calls")
                or len(self._started) >= MAX_STEPS
            ):
                self._invalid("unexpected or repeated step start")
                return
            self._started.add(message)
            self._active = message
            data.finish_reason = None
            return
        if self._active != message:
            self._invalid("event has no matching open step")
            return
        if kind == "step_finish":
            self._active = None
            reason = _identifier(part.get("reason"))
            data.finish_reason = reason
            if reason == "unknown":
                self._invalid("OpenCode reported an unknown finish reason")
                return
            if reason not in (
                "stop",
                "tool-calls",
                "length",
                "content-filter",
                "error",
            ):
                self._invalid("unknown finish reason")
                return
            data.accepted_steps += 1
            if not _add_usage(data, part.get("tokens", _MISSING)):
                self._invalid(MALFORMED_USAGE)
        elif kind == "text":
            text = part.get("text")
            if isinstance(text, str):
                data.text_truncated |= len(data.text_tail) + len(text) > 8192
                data.text_tail = (data.text_tail + text[-8192:])[-8192:]
            else:
                self._invalid("invalid text part")
        elif kind == "tool_use":
            name = _identifier(part.get("tool"))
            call_id = _identifier(part.get("id"))
            status = _identifier(_member(part.get("state"), "status"))
            if name is None or call_id is None or status not in ("completed", "error"):
                self._invalid("invalid tool event")
                return
            if len(data.tool_calls) < MAX_TOOL_CALLS:
                data.tool_calls.append(ToolCall(name, call_id, status))
            else:
                data.omitted_tool_calls += 1
            if status == "error":
                data.agent_error = "OpenCode reported a tool error"
