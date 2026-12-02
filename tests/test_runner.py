import json
import os
import signal
import subprocess
import sys
import time
from contextlib import ExitStack
from dataclasses import replace
from threading import Event, Thread
from unittest.mock import Mock

import pytest

from local_harness import cli, executor, preflight, process, runner
from local_harness.budget import BudgetLimits
from local_harness.events import EventParser
from local_harness.runner import RunnerConfig, run
from local_harness.task import TaskDefinition, VerificationCommand
from local_harness.verification import VerificationResult

WORKER_ID = "c552b500-78cc-429a-8ee8-c4784ae9a69d"
OTHER_ID = "90b1c88a-6c8c-4368-a849-4ae3baa16cd4"


def event(kind, message="m", **part):
    return (
        json.dumps(
            {
                "type": kind,
                "sessionID": "s",
                "part": {
                    "type": {
                        "step_start": "step-start",
                        "step_finish": "step-finish",
                        "tool_use": "tool",
                    }.get(kind, kind),
                    "sessionID": "s",
                    "messageID": message,
                    **part,
                },
            }
        ).encode()
        + b"\n"
    )


def step(reason="stop", message="m", **tokens):
    if not tokens:
        tokens = {
            "input": 0,
            "output": 0,
            "reasoning": 0,
            "cache": {"read": 0, "write": 0},
        }
    return event("step_start", message) + event(
        "step_finish", message, reason=reason, tokens=tokens
    )


@pytest.fixture
def child(monkeypatch):
    proc = Mock()
    stop = Mock()
    stop.return_value.wait.return_value = 0
    launch = Mock(return_value=proc)
    monkeypatch.setattr(runner, "inspect_sandbox", Mock(return_value=WORKER_ID))
    monkeypatch.setattr(runner, "check_sandbox_identity", Mock())
    monkeypatch.setattr(
        subprocess,
        "Popen",
        lambda args, **kw: (
            stop(args, **kw) if args[2] == "stop" else launch(args, **kw)
        ),
    )
    with ExitStack() as stack:

        def configure(stdout=b"", stderr=b"", code=0, hold=()):
            writers = {}
            for name, body in (("stdout", stdout), ("stderr", stderr)):
                read, write = os.pipe()
                reader = stack.enter_context(os.fdopen(read, "rb"))
                writer = stack.enter_context(os.fdopen(write, "wb", buffering=0))
                setattr(proc, name, reader)
                writers[name] = writer
                writer.write(body)
                if name not in hold:
                    writer.close()
            proc.returncode = code
            proc.poll.return_value = code
            return writers

        yield configure, proc, launch, stop


def test_run_aggregates_steps_and_preserves_argument_boundaries(child):
    configure, proc, launch, stop = child
    tokens = {
        "input": 20,
        "output": 5,
        "reasoning": 0,
        "cache": {"read": 0, "write": 0},
    }
    stream = (
        event("step_start")
        + event("tool_use", tool="shell", id="call_7", state={"status": "completed"})
        + event("step_finish", reason="tool-calls", tokens=tokens)
        + event("step_start", "next")
        + event("text", "next", text="OK")
        + event(
            "step_finish",
            "next",
            reason="stop",
            tokens={
                "input": 4,
                "output": 3,
                "reasoning": 1,
                "cache": {"read": 20, "write": 2},
            },
        ).rstrip()
    )
    configure(stream, b"diagnostic")
    prompt = "--help $(touch /tmp/example)\nsecond line"
    result = run(prompt, RunnerConfig("worker-2", "/work", "ollama/qwen3.5:9b", 20))
    assert launch.call_args.args[0] == [
        "sbx",
        "--no-input",
        "exec",
        "-w",
        "/work",
        "worker-2",
        "opencode",
        "run",
        "--standalone",
        "--model",
        "ollama/qwen3.5:9b",
        "--format",
        "json",
        "--",
        prompt,
    ]
    assert launch.call_args.kwargs["stdin"] == subprocess.DEVNULL
    assert "shell" not in launch.call_args.kwargs
    assert result.termination_reason == "completed" and result.protocol_complete
    assert result.returncode == 0 and result.duration_seconds >= 0
    assert result.stderr_tail == "diagnostic" and result.events.session_id == "s"
    assert result.events.text_tail == "OK" and result.events.finish_reason == "stop"
    (call,) = result.events.tool_calls
    assert (call.name, call.call_id, call.status) == ("shell", "call_7", "completed")
    assert vars(result.events.tokens) == {
        "input": 24,
        "output": 8,
        "reasoning": 1,
        "cache_read": 20,
        "cache_write": 2,
    }
    assert proc.stdout.closed and proc.stderr.closed
    stop.assert_not_called()


@pytest.mark.parametrize("generation_limit", [1, 8192])
def test_tool_error_can_recover_to_valid_completion(child, generation_limit):
    configure, _, _, stop = child
    configure(
        event("step_start")
        + event("tool_use", tool="glob", id="x", state={"status": "error"})
        + event(
            "step_finish",
            reason="tool-calls",
            tokens={
                "input": 1,
                "output": 1,
                "reasoning": 0,
                "cache": {"read": 0, "write": 0},
            },
        )
        + step(message="next")
    )
    result = run(
        "prompt",
        RunnerConfig(budgets=BudgetLimits(max_task_generated_tokens=generation_limit)),
    )
    assert result.events.agent_error is None
    assert result.events.tool_errors == 1
    if generation_limit == 1:
        assert result.termination_reason == "budget_exhausted"
        assert not result.protocol_complete and result.events.accepted_steps == 1
        stop.assert_called_once()
    else:
        assert result.termination_reason == "completed" and result.protocol_complete
        assert result.events.accepted_steps == 2
        stop.assert_not_called()


@pytest.mark.parametrize(
    ("stdout", "code", "reason"),
    [
        (b"", 125, "nonzero_exit"),
        (b"", 0, "invalid_output"),
        (step(), 7, "nonzero_exit"),
        (
            b'{"sessionID":"s","type":"error","error":{"data":{"message":"provider offline"}}}',
            0,
            "agent_error",
        ),
        (
            event("step_start")
            + event("tool_use", tool="shell", id="x", state={"status": "error"}),
            0,
            "invalid_output",
        ),
        (step("tool-calls"), 0, "invalid_output"),
        (step("unknown"), 0, "invalid_output"),
        (step("other"), 0, "invalid_output"),
        (step("error"), 0, "agent_error"),
        (step("length"), 0, "truncated"),
        (step("content-filter"), 0, "content_filter"),
        (event("step_finish", reason="stop"), 0, "invalid_output"),
        (step() + event("step_start", "next"), 0, "invalid_output"),
        (b"malformed\n" + step(), 0, "invalid_output"),
    ],
)
def test_failure_results(child, stdout, code, reason):
    configure, _, _, stop = child
    configure(stdout, b"\xff", code)
    result = run("prompt")
    assert result.returncode == code and result.termination_reason == reason
    assert result.stderr_tail == "\ufffd"
    assert result.protocol_complete is (stdout == step() and code == 7)
    if result.protocol_complete:
        stop.assert_not_called()
    else:
        stop.assert_called_once()


@pytest.mark.parametrize("interrupt", ["timeout", "cancelled"])
def test_stops_sandbox_and_reaps_client(child, monkeypatch, interrupt):
    configure, proc, _, stop = child
    configure(event("step_start"), code=None, hold=("stdout", "stderr"))
    clock = Mock(return_value=10.0)
    monkeypatch.setattr(time, "monotonic", clock)
    cancel = Event()
    feed = EventParser.feed

    def interrupt_after_event(self, chunk):
        feed(self, chunk)
        clock.return_value += 6
        if interrupt == "cancelled":
            cancel.set()

    monkeypatch.setattr(EventParser, "feed", interrupt_after_event)
    result = run(
        "prompt", RunnerConfig(sandbox="worker", timeout_seconds=5), cancel=cancel
    )
    assert result.termination_reason == interrupt and result.events.session_id == "s"
    proc.kill.assert_called_once_with()
    proc.wait.assert_called_once_with(timeout=5)
    assert stop.call_args.args == (["sbx", "--no-input", "stop", "worker"],)
    assert result.sandbox_stop == "succeeded" and result.cleanup_error is None


def test_timeout_when_both_pipes_close_before_exit(child):
    configure, proc, _, stop = child
    configure(step(), code=None)
    result = run("prompt", RunnerConfig(timeout_seconds=0.1))
    assert result.termination_reason == "timeout" and result.protocol_complete
    proc.kill.assert_called_once()
    stop.assert_called_once()


def test_exited_client_with_inherited_stderr_pipe(child):
    configure, _, _, stop = child
    configure(step(), code=0, hold=("stderr",))
    result = run("prompt", RunnerConfig(timeout_seconds=0.1))
    assert result.termination_reason == "timeout" and result.returncode == 0
    stop.assert_called_once()


def test_final_pipe_read_crosses_deadline(child, monkeypatch):
    configure, _, _, stop = child
    configure(step())
    clock = Mock(return_value=1.0)
    monkeypatch.setattr(time, "monotonic", clock)
    read = os.read
    closed = set()

    def late_read(fd, size):
        block = read(fd, size)
        if not block:
            closed.add(fd)
            if len(closed) == 2:
                clock.return_value = 8.0
        return block

    monkeypatch.setattr(os, "read", late_read)
    result = run("prompt", RunnerConfig(timeout_seconds=5))
    assert result.termination_reason == "timeout" and result.returncode == 0
    stop.assert_called_once()


def test_concurrent_pipe_backpressure(child):
    configure, _, _, stop = child
    writers = configure(hold=("stdout", "stderr"))
    stdout = b'{"type":"future","sessionID":"s"}\n' * 32768 + step()
    stderr = b"e" * 1048576 + b"END"

    def send(which, body):
        with writers[which] as pipe:
            pipe.write(body)

    threads = [
        Thread(target=send, args=args, daemon=True)
        for args in (("stdout", stdout), ("stderr", stderr))
    ]
    for thread in threads:
        thread.start()
    result = run("prompt", RunnerConfig(timeout_seconds=8))
    for thread in threads:
        thread.join(timeout=1)
        assert not thread.is_alive()
    assert result.termination_reason == "completed"
    assert result.stderr_tail == stderr[-8192:].decode()
    stop.assert_not_called()


def test_stream_and_cleanup_failures_remain_independent(child, monkeypatch):
    configure, proc, _, stop = child
    configure(
        step(
            "tool-calls", input=9, output=0, reasoning=0, cache={"read": 0, "write": 0}
        ),
        b"partial diagnostic",
        code=17,
    )
    fd = proc.stdout.fileno()
    read = os.read

    def fail_on_eof(f, size):
        block = read(f, size)
        if f == fd and not block:
            raise OSError("pipe unavailable")
        return block

    monkeypatch.setattr(os, "read", fail_on_eof)
    order = []

    def fail_stop(*a, **kw):
        order.append("stop")
        raise OSError("daemon unreachable")

    def fail_kill():
        order.append("kill")
        raise PermissionError("kill denied")

    stop.side_effect = fail_stop
    proc.kill.side_effect = fail_kill
    proc.wait.side_effect = subprocess.TimeoutExpired("exec", 5)
    result = run("prompt")
    assert order == ["stop", "kill"]
    proc.wait.assert_called_once()
    assert result.termination_reason == "io_error" and result.returncode == 17
    assert (
        result.error == "pipe unavailable"
        and result.stderr_tail == "partial diagnostic"
    )
    assert result.events.tokens.input == 9
    assert result.sandbox_stop == "failed"
    for error in ("daemon unreachable", "kill denied", "sbx exec reap"):
        assert error in result.cleanup_error


@pytest.mark.parametrize("failure", ["select", "register", "unregister"])
def test_selector_errors_yield_json(child, monkeypatch, capsys, failure):
    configure, proc, _, stop = child
    configure(step())
    monkeypatch.setattr(
        process.selectors.DefaultSelector,
        failure,
        Mock(side_effect=ValueError("bad descriptor")),
    )
    monkeypatch.setattr(sys, "argv", ["local-harness", "prompt"])
    assert cli.main() == 1
    result = json.loads(capsys.readouterr().out)
    assert result["termination_reason"] == "io_error"
    assert result["error"] == "bad descriptor"
    stop.assert_called_once()
    proc.wait.assert_called_once()


@pytest.mark.parametrize("failure", [13, subprocess.TimeoutExpired("stop", 30)])
def test_stop_command_failure_is_visible(child, failure):
    configure, proc, _, stop = child
    configure(b"bad\n")
    wait = stop.return_value.wait
    if isinstance(failure, int):
        wait.return_value = failure
    else:
        wait.side_effect = [failure, 0]
    result = run("prompt")
    assert result.sandbox_stop == "failed" and "sbx stop" in result.cleanup_error
    proc.kill.assert_called_once()
    proc.wait.assert_called_once()
    if not isinstance(failure, int):
        stop.return_value.kill.assert_called_once()


def test_pre_cancelled_does_not_inspect_launch_or_stop(child):
    _, _, launch, stop = child
    cancel = Event()
    cancel.set()
    assert run("x", cancel=cancel).termination_reason == "cancelled"
    runner.inspect_sandbox.assert_not_called()
    launch.assert_not_called()
    stop.assert_not_called()


def test_missing_sbx_after_preflight(child):
    _, _, launch, stop = child
    launch.side_effect = FileNotFoundError("missing sbx")
    result = run("prompt")
    assert result.termination_reason == "launch_error" and result.returncode is None
    assert "missing sbx" in result.error
    stop.assert_not_called()


@pytest.mark.parametrize(
    "kwargs",
    [
        {"timeout_seconds": 0},
        {"timeout_seconds": float("nan")},
        {"timeout_seconds": float("inf")},
        {"sandbox": "--cloud"},
        {"workdir": "relative"},
    ],
)
def test_rejects_invalid_configuration(kwargs):
    with pytest.raises(ValueError):
        RunnerConfig(**kwargs)


def test_cli_json_and_exit_status(child, monkeypatch, capsys):
    configure, _, _, _ = child
    configure(code=127)
    monkeypatch.setattr(
        sys, "argv", ["local-harness", "--timeout", "12", "--", "--help"]
    )
    assert cli.main() == 1
    assert json.loads(capsys.readouterr().out)["returncode"] == 127


@pytest.mark.parametrize("sig", [signal.SIGINT, signal.SIGTERM])
def test_cli_signals_cancel_active_run(child, monkeypatch, capsys, sig):
    configure, _, _, stop = child
    configure(event("step_start"), code=None, hold=("stdout", "stderr"))
    previous = signal.getsignal(sig)
    monkeypatch.setattr(EventParser, "feed", lambda *_: signal.raise_signal(sig))
    monkeypatch.setattr(sys, "argv", ["local-harness", "prompt"])
    assert cli.main() == 130
    assert json.loads(capsys.readouterr().out)["termination_reason"] == "cancelled"
    assert signal.getsignal(sig) == previous
    stop.assert_called_once()


def test_task_deadline_caps_agent_stream_and_allows_emergency_cleanup(
    child, monkeypatch
):
    configure, proc, _, stop = child
    configure(step(), hold=("stderr",))
    clock = Mock(side_effect=[10.0, 10.0, 10.0, 12.0, 12.0, 13.0])
    monkeypatch.setattr(time, "monotonic", clock)
    result = run("prompt", RunnerConfig(timeout_seconds=300), execution_deadline=12.0)
    assert result.termination_reason == "timeout"
    assert result.duration_seconds == 3
    stop.assert_called_once()
    stop.return_value.wait.assert_called_once_with(timeout=30)
    proc.wait.assert_called_once_with(timeout=5)


@pytest.mark.parametrize(
    ("kind", "limit", "observed"),
    [
        ("context_window", 30, 30),
        ("context_soft_limit", 30, 30),
        ("max_steps", 1, 1),
        ("max_attempt_generated_tokens", 5, 5),
        ("max_task_generated_tokens", 5, 5),
    ],
)
@pytest.mark.parametrize("reason", ["stop", "tool-calls"])
def test_budget_exact_boundary(child, kind, limit, observed, reason):
    configure, proc, _, stop = child
    tokens = {
        "input": 20,
        "output": 3,
        "reasoning": 2,
        "cache": {"read": 4, "write": 1},
    }
    stream = step(reason, **tokens)
    if reason == "tool-calls":
        # The next finish is already buffered in the same read.
        stream += step("stop", "next", **tokens)
    configure(stream, hold=("stdout",) if reason == "tool-calls" else ())
    result = run(
        "prompt", RunnerConfig(budgets=replace(BudgetLimits(), **{kind: limit}))
    )
    usage = result.events.budget_usage
    assert usage.observed_steps == 1
    assert usage.latest_context_estimate == usage.peak_context_estimate == 30
    assert usage.generated_tokens == 5
    if reason == "stop":
        assert result.termination_reason == "completed" and result.protocol_complete
        assert result.exhausted_budget is None
        stop.assert_not_called()
    else:
        assert result.termination_reason == "budget_exhausted"
        assert result.exhausted_budget.budget_type == kind
        assert (
            result.exhausted_budget.limit
            == result.exhausted_budget.observed
            == observed
        )
        assert result.exhausted_budget.boundary == "further_execution_blocked"
        assert result.budget_enforcement_seconds <= result.duration_seconds
        assert result.sandbox_stop == "succeeded"
        proc.kill.assert_called_once()
        proc.wait.assert_called_once()


def test_completed_step_over_budget_preserves_cleanup_failure(child):
    configure, proc, _, stop = child
    stop.return_value.wait.return_value = 1
    configure(
        step(input=0, output=6, reasoning=2, cache={"read": 0, "write": 0}),
        hold=("stdout",),
    )
    result = run(
        "prompt", RunnerConfig(budgets=BudgetLimits(max_attempt_generated_tokens=7))
    )
    assert result.termination_reason == "budget_exhausted"
    assert result.exhausted_budget.boundary == "completed_step_over_limit"
    assert result.exhausted_budget.observed == 8
    assert result.sandbox_stop == "failed"
    assert result.cleanup_error == "sbx stop exited 1"
    proc.wait.assert_called_once()


def test_missing_generated_counter_preserves_known_lower_bound(child):
    configure, _, _, _ = child
    configure(step("tool-calls", output=5))
    result = run(
        "prompt", RunnerConfig(budgets=BudgetLimits(max_attempt_generated_tokens=5))
    )
    assert result.termination_reason == "budget_unavailable"
    assert result.exhausted_budget is None
    assert result.events.budget_usage.observed_generated_tokens == 5
    assert result.events.budget_usage.generated_tokens is None
    assert result.events.budget_usage.latest_context_estimate is None


@pytest.mark.parametrize("cancelled", [False, True])
def test_interruption_takes_precedence_at_budget_boundary(
    child, monkeypatch, cancelled
):
    configure, _, _, stop = child
    configure(step("tool-calls"))
    cancel = Event()
    deadline = time.monotonic() + 10
    fake_deadline = deadline

    def stream(*_):
        nonlocal fake_deadline
        fake_deadline = deadline - 20
        if cancelled:
            cancel.set()
        yield True, step("tool-calls")

    monkeypatch.setattr(
        runner, "remaining", lambda *_: process.remaining(fake_deadline, cancel)
    )
    monkeypatch.setattr(runner, "chunks", stream)
    result = run(
        "prompt", RunnerConfig(budgets=BudgetLimits(max_steps=1)), cancel=cancel
    )
    assert result.termination_reason == ("cancelled" if cancelled else "timeout")
    assert result.exhausted_budget is None
    stop.assert_called_once()


def test_task_token_limit_includes_prior_attempt_usage(child):
    configure, _, _, _ = child
    configure(step(input=0, output=4, reasoning=2, cache={"read": 0, "write": 0}))
    result = run(
        "prompt",
        RunnerConfig(budgets=BudgetLimits(max_task_generated_tokens=10)),
        prior_task_generated_tokens=5,
    )
    assert result.termination_reason == "budget_exhausted"
    assert result.exhausted_budget.budget_type == "max_task_generated_tokens"
    assert result.exhausted_budget.observed == 11
    assert result.events.budget_usage.generated_tokens == 6


def test_malformed_counters_preserve_protocol_diagnostic_and_partial_usage(child):
    configure, _, _, stop = child
    configure(step(output=True, reasoning=3, input=8, cache={"read": 4, "write": 0}))
    result = run(
        "prompt", RunnerConfig(budgets=BudgetLimits(max_attempt_generated_tokens=1))
    )
    assert result.termination_reason == "budget_unavailable"
    assert result.events.protocol_error == "malformed token usage"
    assert result.unavailable_budget.malformed_token_fields == ("output",)
    assert result.events.malformed_token_fields == ["output"]
    assert result.events.budget_usage.generated_tokens is None
    assert result.events.budget_usage.observed_generated_tokens == 3
    assert result.exhausted_budget is None
    stop.assert_called_once()


@pytest.mark.parametrize("reason", ["tool-calls", "stop"])
@pytest.mark.parametrize(
    "missing", ["input", "cache_read", "cache_write", "output", "reasoning"]
)
def test_missing_usage_stops_at_the_affected_finish(child, reason, missing):
    configure, proc, _, stop = child
    tokens = {
        "input": 20,
        "output": 3,
        "reasoning": 2,
        "cache": {"read": 4, "write": 1},
    }
    first = step("tool-calls", **tokens)
    if missing.startswith("cache_"):
        del tokens["cache"][missing.removeprefix("cache_")]
    else:
        del tokens[missing]
    configure(
        first + step(reason, "next", **tokens) + step("stop", "buffered"),
        hold=("stdout",),
    )
    result = run("prompt")
    unavailable = result.unavailable_budget
    assert result.termination_reason == "budget_unavailable"
    assert unavailable.missing_token_fields == (missing,)
    assert unavailable.budget_types[:2] == ("context_window", "context_soft_limit")
    assert unavailable.unavailable_metrics[0] == "latest_context_estimate"
    assert getattr(result.events.tokens, missing) is None
    assert getattr(result.events.observed_tokens, missing) > 0
    usage = result.events.budget_usage
    assert usage.observed_steps == 2
    assert usage.latest_context_estimate is None and usage.peak_context_estimate == 30
    if missing in ("output", "reasoning"):
        assert unavailable.budget_types[2:] == (
            "max_attempt_generated_tokens",
            "max_task_generated_tokens",
        )
        assert unavailable.unavailable_metrics[1:] == ("generated_tokens",)
        assert usage.generated_tokens is None
        assert usage.observed_generated_tokens == (7 if missing == "output" else 8)
    else:
        assert len(unavailable.budget_types) == 2
        assert usage.generated_tokens == 10
    assert result.sandbox_stop == "succeeded"
    stop.assert_called_once()
    proc.kill.assert_called_once()
    proc.wait.assert_called_once()


def test_unsupported_provider_is_blocked_before_launch(child):
    _, _, launch, stop = child
    result = run("prompt", RunnerConfig(model="openai/example"))
    assert result.termination_reason == "budget_unavailable"
    assert result.unavailable_budget.reason == "unsupported_provider"
    assert result.events.budget_usage.metric_basis == "unsupported_provider"
    assert result.events.budget_usage.generated_tokens is None
    assert result.events.budget_usage.observed_steps == 0
    runner.inspect_sandbox.assert_not_called()
    launch.assert_not_called()
    stop.assert_not_called()


@pytest.mark.parametrize("stop_code", [0, 1])
def test_unavailable_task_never_verifies_or_retries(child, monkeypatch, stop_code):
    configure, proc, launch, stop = child
    configure(step(output=3), hold=("stdout",))
    stop.return_value.wait.return_value = stop_code
    verify = Mock()
    monkeypatch.setattr(executor, "verify", verify)
    task = TaskDefinition(
        "task",
        "Description",
        "Reply",
        (VerificationCommand(("true",)),),
        max_attempts=2,
    )
    result = executor.TaskExecutor().execute(task)
    assert result.status == ("cleanup_failed" if stop_code else "budget_unavailable")
    assert result.unavailable_budget is result.attempts[0].agent.unavailable_budget
    assert result.attempts[0].agent.termination_reason == "budget_unavailable"
    assert result.attempts[0].agent.cleanup_error == (
        "sbx stop exited 1" if stop_code else None
    )
    verify.assert_not_called()
    launch.assert_called_once()
    proc.wait.assert_called_once()


@pytest.mark.parametrize(
    ("limit", "first_check", "status", "attempts"),
    [
        (5, "passed", "functional_checks_passed", 1),
        (5, "mismatch", "budget_exhausted", 1),
        (10, "mismatch", "functional_checks_passed", 2),
    ],
)
def test_exact_generation_limit_verifies_and_only_task_limit_blocks_retry(
    child, monkeypatch, limit, first_check, status, attempts
):
    configure, _, _, stop = child
    calls = []

    def next_attempt(prompt, config, **kwargs):
        calls.append((config, kwargs))
        stream = step(input=20, output=3, reasoning=2, cache={"read": 4, "write": 1})
        stream = stream.replace(b'"s"', json.dumps(f"session-{len(calls)}").encode())
        configure(stream)
        return run(prompt, config, **kwargs)

    monkeypatch.setattr(executor, "run", next_attempt)
    verify = Mock(
        side_effect=[
            VerificationResult(status=first_check),
            VerificationResult(status="passed"),
        ]
    )
    monkeypatch.setattr(executor, "verify", verify)
    command = VerificationCommand(("true",), timeout_seconds=4)
    task = TaskDefinition(
        "task",
        "Description",
        "Reply",
        (command,),
        agent_timeout_seconds=8,
        max_attempts=2,
    )
    limits = BudgetLimits(30, 30, 1, 5, limit)
    result = executor.TaskExecutor(RunnerConfig(budgets=limits)).execute(task)

    assert result.status == status
    assert len(result.attempts) == verify.call_count == attempts
    assert result.session_ids == [f"session-{i + 1}" for i in range(attempts)]
    assert result.budget_usage.generated_tokens == 5 * attempts
    for i, (config, kwargs) in enumerate(calls):
        assert config.budgets == limits and config.timeout_seconds == 8
        assert kwargs["execution_deadline"] == calls[0][1]["execution_deadline"]
        assert kwargs["prior_task_generated_tokens"] == i * 5
        assert verify.call_args_list[i].args[0] == command
        assert (
            verify.call_args_list[i].kwargs["execution_deadline"]
            == kwargs["execution_deadline"]
        )
        usage = result.attempts[i].agent.events.budget_usage
        assert usage.observed_steps == 1
        assert usage.latest_context_estimate == usage.peak_context_estimate == 30
        assert usage.generated_tokens == 5
    stop.assert_not_called()


def test_observation_mode_keeps_reading_without_reactive_budget_stops(child):
    configure, _, _, stop = child
    configure(
        step("tool-calls", "first", output=10) + step("stop", "second", output=11)
    )
    result = run(
        "prompt",
        RunnerConfig(budgets=BudgetLimits(max_steps=1, max_attempt_generated_tokens=1)),
        observe_only=True,
    )
    assert result.termination_reason == "completed" and result.protocol_complete
    assert result.events.accepted_steps == 2
    assert result.events.tokens.output == 21
    assert result.events.tokens.reasoning is None
    assert result.exhausted_budget is None and result.unavailable_budget is None
    stop.assert_not_called()


def test_session_observer_starts_after_preflight_and_keeps_budget_enforcement(child):
    configure, _, _, stop = child
    observer = Mock()
    startup = Mock()
    startup.attach_mock(runner.inspect_sandbox, "inspect")
    startup.attach_mock(observer.start, "start")
    observed = []
    observer.observe.side_effect = lambda events: observed.append(
        (events.accepted_steps, len(events.tool_calls))
    )
    configure(
        event("step_start")
        + event("tool_use", tool="write", id="call_1", state={"status": "completed"})
        + event(
            "step_finish",
            reason="tool-calls",
            tokens={
                "input": 1,
                "output": 1,
                "reasoning": 0,
                "cache": {"read": 0, "write": 0},
            },
        )
    )
    result = run(
        "prompt",
        RunnerConfig(budgets=BudgetLimits(max_steps=1)),
        session_observer=observer,
    )
    assert [item[0] for item in startup.mock_calls] == ["inspect", "start"]
    assert observed == [(0, 0), (0, 1)]
    assert result.termination_reason == "budget_exhausted"
    stop.assert_called_once()


def test_failed_preflight_cannot_start_session_observer(child):
    _, _, launch, stop = child
    runner.inspect_sandbox.side_effect = runner.PreflightError("unsafe sandbox")
    observer = Mock()
    result = run("prompt", session_observer=observer)
    assert result.termination_reason == "preflight_error"
    observer.start.assert_not_called()
    launch.assert_not_called()
    stop.assert_not_called()


@pytest.mark.parametrize("recorded", [WORKER_ID, None])
def test_emergency_stop_skips_unresolved_worker_but_reaps_client(
    child, monkeypatch, recorded
):
    configure, proc, _, stop = child
    configure(step(), code=None)
    monkeypatch.setattr(
        runner, "check_sandbox_identity", preflight.check_sandbox_identity
    )
    runner.inspect_sandbox.return_value = recorded
    monkeypatch.setattr(preflight, "check_daemon_environment", Mock())
    read = Mock(
        side_effect=[
            b"sbx version v0.55.0 hash",
            json.dumps([{"name": "local-worker", "id": OTHER_ID}]).encode(),
        ]
    )
    monkeypatch.setattr(preflight, "_read_cli", read)
    result = run("prompt", RunnerConfig(timeout_seconds=0.1))
    assert result.termination_reason == "timeout"
    assert result.sandbox_stop == "failed"
    assert "identity unresolved" in result.cleanup_error
    assert read.call_count == (2 if recorded else 0)
    stop.assert_not_called()
    proc.kill.assert_called_once_with()
    proc.wait.assert_called_once_with(timeout=5)


def test_replacement_during_observer_start_prevents_agent_launch(child, monkeypatch):
    _, _, launch, stop = child
    observer = Mock()
    identity = Mock(
        side_effect=runner.PreflightError("sandbox identity no longer matches")
    )
    monkeypatch.setattr(runner, "check_sandbox_identity", identity)
    result = run("prompt", session_observer=observer)
    observer.start.assert_called_once()
    identity.assert_called_once()
    assert result.termination_reason == "launch_error"
    assert result.sandbox_id == WORKER_ID and "identity" in result.error
    launch.assert_not_called()
    stop.assert_not_called()
