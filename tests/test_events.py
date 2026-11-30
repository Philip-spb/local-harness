import json

import pytest

from local_harness import events


def record(kind, message="m", session="s", **part):
    return (
        json.dumps(
            {
                "type": kind,
                "sessionID": session,
                "part": {
                    "type": {
                        "step_start": "step-start",
                        "step_finish": "step-finish",
                        "tool_use": "tool",
                    }.get(kind, kind),
                    "sessionID": session,
                    "messageID": message,
                    **part,
                },
            },
            ensure_ascii=False,
        ).encode()
        + b"\n"
    )


def parse(*records):
    data = events.RunEvents()
    parser = events.EventParser(data)
    for item in records:
        parser.feed(item)
    parser.finish()
    return parser


def test_split_utf8_and_multiple_records_per_chunk():
    stream = (
        record("step_start")
        + record("text", text="café")
        + b'{"type":"future_event","sessionID":"s"}\r\n\n'
        + record("step_finish", reason="stop").rstrip()
    )
    split = stream.index(b"\xc3") + 1
    parser = parse(stream[:split], stream[split:])
    assert parser.events.text_tail == "café"
    assert parser.complete


def test_invalid_and_oversized_records_resynchronize(monkeypatch):
    monkeypatch.setattr(events, "MAX_LINE_BYTES", 180)
    parser = parse(
        b"x" * 100,
        b"x" * 100,
        b'more\n[]\n\xff\n{"type":"tool_use","part":null}\n',
        record("step_start"),
        record("step_finish", reason="stop"),
    )
    assert parser.events.invalid_records == 4
    assert parser.events.session_id == "s"
    assert parser.events.finish_reason == "stop"
    assert not parser.complete


def test_bounded_tool_and_text_history(monkeypatch):
    monkeypatch.setattr(events, "MAX_TOOL_CALLS", 1)
    parser = parse(
        record("step_start"),
        record("text", text="A" * 9000),
        *(
            record("tool_use", tool="shell", id=i, state={"status": "completed"})
            for i in ("a", "b")
        ),
        record("step_finish", reason="stop"),
    )
    assert len(parser.events.tool_calls) == parser.events.omitted_tool_calls == 1
    assert parser.events.text_tail == "A" * 8192
    assert parser.complete


@pytest.mark.parametrize(
    "records",
    [
        [record("step_finish", reason="stop")],
        [record("step_start"), record("step_finish", "other", reason="stop")],
        [record("step_start"), record("step_finish", session="other", reason="stop")],
        [record("step_start"), record("text", session="other", text="x")],
        [record("step_start"), record("step_finish", sessionID="other", reason="stop")],
        [record("step_start"), record("step_start", "second")],
        [
            record("step_start"),
            record("step_finish", reason="stop"),
            record("step_start", "second"),
        ],
        [
            record("step_start"),
            record("step_finish", reason="stop"),
            record("text", text="late"),
        ],
        [record("text", text="early")],
        [record("step_start", message="")],
        [record("step_start", message="x" * 257)],
        [
            record("step_start", session="x" * 256),
            record("step_finish", session="x" * 256 + "y", reason="stop"),
        ],
        [record("step_start", session="x" * 257)],
        [b'{"type":"step_start","part":{"messageID":"m"}}'],
    ],
)
def test_invalid_lifecycle(records):
    parser = parse(*records)
    assert parser.events.protocol_error
    assert not parser.complete


def test_complete_session_id_is_preserved():
    session = "s" * events.MAX_ID
    parser = parse(
        record("step_start", session=session),
        record("step_finish", session=session, reason="stop"),
    )
    assert parser.complete
    assert parser.events.session_id == session


def test_duplicate_steps_and_replay_cannot_inflate_usage():
    start = record("step_start")
    end = record("step_finish", reason="tool-calls", tokens={"input": 7})
    parser = parse(start, start, end, end, start, end)
    assert parser.events.accepted_steps == 1
    assert parser.events.tokens.input == 7
    assert parser.events.budget_usage.observed_steps == 1
    assert parser.events.invalid_records == 4
    assert not parser.complete


def test_step_identity_history_is_bounded(monkeypatch):
    monkeypatch.setattr(events, "MAX_STEPS", 1)
    parser = parse(
        record("step_start"),
        record("step_finish", reason="tool-calls"),
        record("step_start", "next"),
    )
    assert parser.events.protocol_error


@pytest.mark.parametrize("reason", ["unknown", "other", "STOP", "", None, {}, 42])
def test_unknown_finish_is_rejected_without_counting_usage(reason):
    parser = parse(
        record("step_start"), record("step_finish", reason=reason, tokens={"input": 8})
    )
    assert not parser.complete
    assert parser.events.accepted_steps == parser.events.tokens.input == 0


@pytest.mark.parametrize("value", [-1, True, 2.5, "12", None, 2**64])
def test_malformed_usage_is_distinct_from_missing(value):
    parser = parse(
        record("step_start"),
        record(
            "step_finish",
            reason="stop",
            tokens={"input": value, "output": 2, "cache": {"read": 0}},
        ),
    )
    data = parser.events
    assert not parser.complete
    assert data.malformed_token_fields == ["input"]
    assert data.missing_token_fields == ["reasoning", "cache_write"]
    assert data.tokens.input is None and data.tokens.reasoning is None
    assert data.tokens.output == 2 and data.tokens.cache_read == 0


def test_missing_counter_stays_unknown_across_steps():
    parser = parse(
        record("step_start"),
        record("step_finish", reason="tool-calls"),
        record("step_start", "next"),
        record("step_finish", "next", reason="stop", tokens={"input": 9}),
    )
    assert parser.complete
    assert len(parser.events.missing_token_fields) == 5
    assert parser.events.tokens.input is None


@pytest.mark.parametrize(
    ("tokens", "bad_fields"), [(None, 5), ([], 5), ({"cache": None}, 2)]
)
def test_malformed_usage_containers(tokens, bad_fields):
    parser = parse(
        record("step_start"), record("step_finish", reason="stop", tokens=tokens)
    )
    assert len(parser.events.malformed_token_fields) == bad_fields
    assert not parser.complete


@pytest.mark.parametrize(
    "line",
    [
        b'{"type":"step_start","sessionID":"s","sessionID":"different"}',
        b'{"type":"future_event","sessionID":"s","value":NaN}',
        record("step_start", type="step-finish"),
    ],
)
def test_ambiguous_envelopes_fail(line):
    assert parse(line).events.invalid_records == 1


def test_budget_usage_keeps_peak_and_partial_totals_after_missing_fields():
    parser = parse(
        record("step_start"),
        record(
            "step_finish",
            reason="tool-calls",
            tokens={
                "input": 10,
                "output": 4,
                "reasoning": 3,
                "cache": {"read": 18, "write": 2},
            },
        ),
        record("step_start", "next"),
        record("step_finish", "next", reason="stop", tokens={"output": 2}),
    )
    usage = parser.events.budget_usage
    assert usage.observed_steps == 2
    assert usage.latest_context_estimate is None
    assert usage.peak_context_estimate == 37
    assert usage.steps_with_context_estimate == 1
    assert usage.generated_tokens is None
    assert usage.observed_generated_tokens == 9
