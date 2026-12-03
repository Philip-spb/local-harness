import json
import os
import signal
import subprocess
import sys
import time
from contextlib import ExitStack, closing
from dataclasses import replace
from threading import Event, Thread
from unittest.mock import Mock, call

import pytest

from local_harness import cli, executor, preflight, process, runner, verification
from local_harness.budget import BudgetLimits
from local_harness.events import EventParser
from local_harness.preflight import check_sandbox_identity
from local_harness.process import CleanupCapture, CleanupReceipt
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
    monkeypatch.setattr(preflight, "check_sandbox_identity", Mock())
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


def test_prompt_cli_preserves_legacy_abbreviations(monkeypatch, capsys):
    run = Mock(
        return_value=runner.RunResult(returncode=0, termination_reason="completed")
    )
    monkeypatch.setattr(cli, "run", run)
    monkeypatch.setattr(
        sys,
        "argv",
        ["local-harness", "--s", "prompt-worker", "--ti", "12", "--", "--adaptive"],
    )
    assert cli.main() == 0
    prompt, config = run.call_args.args
    assert prompt == "--adaptive"
    assert config.sandbox == "prompt-worker"
    assert config.timeout_seconds == 12
    assert json.loads(capsys.readouterr().out)["termination_reason"] == "completed"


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

    def stream(*_, **__):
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
    monkeypatch.setattr(preflight, "check_sandbox_identity", check_sandbox_identity)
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


def lifecycle_report(**updates):
    report = {
        "name": "local-worker",
        "id": WORKER_ID,
        "daemon_version": preflight.VERSION,
        "image_digest": "sha256:" + "a" * 64,
        "state": "stopped",
        "sessions": 0,
    }
    return json.dumps(report | updates).encode()


def inventory_report(*ids):
    return json.dumps([{"name": "local-worker", "id": i} for i in ids]).encode()


@pytest.fixture
def cleanup_cli(child, monkeypatch):
    monkeypatch.setattr(preflight, "check_daemon_environment", Mock())
    monkeypatch.setattr(preflight, "check_sandbox_identity", check_sandbox_identity)
    reads = Mock()
    monkeypatch.setattr(preflight, "_read_cli", reads)
    version = b"sbx version v0.55.0 hash"
    inventory = inventory_report(WORKER_ID)
    reads.side_effect = [
        version,
        inventory,
        lifecycle_report(state="running", sessions=1),
        version,
        inventory,
        lifecycle_report(),
    ]
    return reads


@pytest.fixture(params=["run", "verify"])
def cleanup_operation(request, child, monkeypatch):
    if request.param == "run":

        def invoke(**kwargs):
            result = run("prompt", **kwargs)
            return result, result.termination_reason

        return runner, invoke

    monkeypatch.setattr(verification, "inspect_sandbox", runner.inspect_sandbox)
    command = VerificationCommand(("/bin/check",))

    def invoke(**kwargs):
        result = verification.verify(command, RunnerConfig(), **kwargs)
        return result, result.status

    return verification, invoke


@pytest.mark.parametrize(
    "diagnostics",
    [None, (), "diagnostic", [None]],
    ids=["none", "tuple", "str", "item"],
)
@pytest.mark.parametrize("strict", [True, False])
def test_malformed_stop_receipt_preserves_primary_and_reaps_locally(
    child, cleanup_operation, monkeypatch, diagnostics, strict
):
    api, invoke = cleanup_operation
    configure, proc, _, _ = child
    code = 4 if strict else 125
    configure(step() if strict else b"bad\n", code=code)
    malformed = CleanupReceipt(
        WORKER_ID,
        identity_confirmed_before_stop=True,
        stop_command="succeeded",
        stopped_confirmed=True,
        zero_sessions_confirmed=True,
        termination_confirmed=True,
        client_reaped=True,
        errors=diagnostics,
    )
    stop = Mock(return_value=malformed)
    monkeypatch.setattr(api, "stop_execution", stop)
    capture = CleanupCapture() if strict else None
    result, outcome = invoke(_cleanup=capture)

    if api is runner:
        assert outcome == ("nonzero_exit" if strict else "invalid_output")
    else:
        assert outcome == ("mismatch" if strict else "client_error")
    assert result.returncode == code
    assert result.sandbox_stop == "failed"
    assert "malformed cleanup receipt" in result.cleanup_error
    assert malformed.errors is diagnostics
    assert proc.stdout.closed and proc.stderr.closed
    proc.kill.assert_called_once()
    proc.wait.assert_called_once_with(timeout=5)
    stop.assert_called_once()
    if capture is not None:
        assert not capture.receipt.complete
        assert capture.receipt.client_reaped and capture.receipt.readers_closed


@pytest.mark.parametrize(
    ("final", "stopped", "quiescent", "diagnostic"),
    [
        (lifecycle_report(), True, True, None),
        (lifecycle_report(state="running"), False, True, "stop not confirmed"),
        (lifecycle_report(sessions=1), True, False, "stop not confirmed"),
        (lifecycle_report(sessions=False), False, False, "identity or state"),
        (
            lifecycle_report(image_digest="sha256:abc"),
            False,
            False,
            "identity or state",
        ),
        (
            lifecycle_report(image_digest="sha256:" + "b" * 64),
            True,
            True,
            "stop not confirmed",
        ),
        (b'{"sessions":1,"sessions":0}', False, False, "duplicate JSON object key"),
        (OSError("inspection unavailable"), False, False, "inspection unavailable"),
    ],
)
def test_strict_stop_receipt_uses_fresh_evidence(
    child, cleanup_cli, cleanup_operation, final, stopped, quiescent, diagnostic
):
    api, invoke = cleanup_operation
    configure, proc, _, stop = child
    configure(step())
    reads = list(cleanup_cli.side_effect)
    reads[-1] = final
    cleanup_cli.side_effect = reads
    capture = CleanupCapture()
    result, outcome = invoke(_cleanup=capture)
    receipt = capture.receipt
    assert outcome == ("completed" if api is runner else "passed")
    assert receipt.sandbox_id == result.sandbox_id == WORKER_ID
    assert receipt.identity_confirmed_before_stop and receipt.client_reaped
    assert receipt.readers_closed and proc.stdout.closed and proc.stderr.closed
    assert receipt.stop_command == result.sandbox_stop == "succeeded"
    assert receipt.stopped_confirmed is stopped
    assert receipt.zero_sessions_confirmed is quiescent
    assert receipt.complete is (diagnostic is None)
    assert result.cleanup_error == ("; ".join(receipt.errors) or None)
    if diagnostic is not None:
        assert diagnostic in result.cleanup_error
    assert [entry.args[0][0] for entry in cleanup_cli.call_args_list] == [
        "version",
        "ls",
        "inspect",
        "version",
        "ls",
        "inspect",
    ]
    stop.assert_called_once()
    proc.wait.assert_called_once()


@pytest.mark.parametrize(
    ("identity", "inventory", "inspect", "read_count"),
    [
        (None, None, None, 0),
        ("malformed", None, None, 0),
        (WORKER_ID, inventory_report(), None, 2),
        (WORKER_ID, inventory_report(OTHER_ID), None, 2),
        (WORKER_ID, inventory_report(WORKER_ID, OTHER_ID), None, 2),
        (WORKER_ID, inventory_report(WORKER_ID), lifecycle_report(id=OTHER_ID), 3),
        (WORKER_ID, inventory_report(WORKER_ID), lifecycle_report(state="unknown"), 3),
    ],
)
def test_strict_stop_skips_unresolved_worker_and_cleans_local_client(
    child, cleanup_cli, cleanup_operation, identity, inventory, inspect, read_count
):
    api, invoke = cleanup_operation
    configure, proc, _, stop = child
    configure(b"bad\n", code=125)
    runner.inspect_sandbox.return_value = identity
    cleanup_cli.side_effect = [b"sbx version v0.55.0 hash", inventory, inspect]
    capture = CleanupCapture()
    result, outcome = invoke(_cleanup=capture)
    receipt = capture.receipt
    assert outcome == ("invalid_output" if api is runner else "client_error")
    assert result.sandbox_stop == "failed" and "stop skipped" in result.cleanup_error
    assert receipt.stop_command == "not_requested" and not receipt.complete
    assert not receipt.identity_confirmed_before_stop
    assert receipt.client_reaped and receipt.readers_closed
    assert cleanup_cli.call_count == read_count
    stop.assert_not_called()
    proc.kill.assert_called_once()
    proc.wait.assert_called_once()


def test_strict_cleanup_cannot_confirm_a_replacement_after_stop(child, cleanup_cli):
    configure, _, _, stop = child
    configure(step())
    reads = list(cleanup_cli.side_effect)
    reads[4] = inventory_report(OTHER_ID)
    cleanup_cli.side_effect = reads
    capture = CleanupCapture()
    result = run("prompt", _cleanup=capture)
    receipt = capture.receipt
    assert result.termination_reason == "completed"
    assert (
        receipt.identity_confirmed_before_stop and receipt.stop_command == "succeeded"
    )
    assert not receipt.complete and not receipt.stopped_confirmed
    assert "no longer matches" in result.cleanup_error
    assert cleanup_cli.call_count == 5
    stop.assert_called_once()


def test_cleanup_capture_clears_previous_evidence_when_no_client_launches(
    child, cleanup_cli, cleanup_operation
):
    api, invoke = cleanup_operation
    configure, _, _, stop = child
    configure(step())
    capture = CleanupCapture()
    _, outcome = invoke(_cleanup=capture)
    assert outcome == ("completed" if api is runner else "passed")
    assert capture.receipt.complete
    runner.inspect_sandbox.side_effect = preflight.PreflightError("synthetic failure")
    _, outcome = invoke(_cleanup=capture)
    assert outcome == "preflight_error"
    assert capture.receipt is None
    stop.assert_called_once()


@pytest.mark.parametrize("failure", ["stop", "kill", "reap", "close"])
def test_strict_receipt_requires_successful_local_cleanup(
    child, cleanup_cli, monkeypatch, failure
):
    configure, proc, _, stop = child
    configure(b"bad\n")
    if failure == "stop":
        stop.return_value.wait.return_value = 5
    elif failure == "kill":
        proc.kill.side_effect = OSError("synthetic kill failure")
    elif failure == "reap":
        proc.wait.side_effect = subprocess.TimeoutExpired("exec", 5)
    else:
        monkeypatch.setattr(runner, "close_pipes", Mock(return_value=["close failed"]))
    capture = CleanupCapture()
    result = run("prompt", _cleanup=capture)
    receipt = capture.receipt
    assert result.termination_reason == "invalid_output"
    assert receipt.stopped_confirmed and receipt.zero_sessions_confirmed
    assert receipt.client_reaped is (failure != "reap")
    assert receipt.readers_closed is (failure != "close")
    assert not receipt.complete and failure in result.cleanup_error
    proc.wait.assert_called_once()


def test_cancellation_during_strict_cleanup_preserves_budget_evidence(
    child, cleanup_cli
):
    configure, proc, _, stop = child
    configure(step("tool-calls"))
    cancel = Event()

    def wait(**_):
        cancel.set()
        return 0

    stop.return_value.wait.side_effect = wait
    capture = CleanupCapture()
    result = run(
        "prompt",
        RunnerConfig(budgets=BudgetLimits(max_steps=1)),
        cancel=cancel,
        _cleanup=capture,
    )
    assert (
        result.termination_reason == "cancelled" and result.exhausted_budget is not None
    )
    assert capture.receipt.complete
    assert all(entry.args[2] is None for entry in cleanup_cli.call_args_list)
    assert proc.stdout.closed and proc.stderr.closed


def test_keyboard_interrupt_during_stop_wait_still_cleans_local_procs(
    child, cleanup_cli
):
    configure, proc, _, stop = child
    configure(b"bad\n")
    stop.return_value.wait.side_effect = [KeyboardInterrupt, 0]
    capture = CleanupCapture()
    result = run("prompt", _cleanup=capture)
    assert result.termination_reason == "invalid_output"
    assert "sbx stop wait: KeyboardInterrupt" in result.cleanup_error
    assert capture.receipt.client_reaped and capture.receipt.readers_closed
    assert not capture.receipt.complete
    assert proc.stdout.closed and proc.stderr.closed
    stop.return_value.kill.assert_called_once()
    assert stop.return_value.wait.call_count == 2


@pytest.mark.parametrize("stage", ["identity", "stop", "inspection"])
def test_strict_cleanup_deadline_cannot_authorize_continuation(
    child, cleanup_cli, cleanup_operation, monkeypatch, stage
):
    api, invoke = cleanup_operation
    configure, proc, _, stop = child
    configure(b"bad\n", code=125)
    clock = Mock(return_value=10.0)
    monkeypatch.setattr(time, "monotonic", clock)
    reads = cleanup_cli.side_effect

    def read(*_):
        report = next(reads)
        if (stage == "identity" and cleanup_cli.call_count == 3) or (
            stage == "inspection" and cleanup_cli.call_count == 6
        ):
            clock.return_value = 50.0
        return report

    def wait(**_):
        if stage == "stop":
            clock.return_value = 50.0
        return 0

    cleanup_cli.side_effect = read
    stop.return_value.wait.side_effect = wait
    capture = CleanupCapture()
    result, outcome = invoke(_cleanup=capture)
    assert outcome == ("invalid_output" if api is runner else "client_error")
    assert "DeadlineExpired" in result.cleanup_error
    receipt = capture.receipt
    assert not receipt.complete and not receipt.stopped_confirmed
    assert not receipt.deadline_met
    assert receipt.identity_confirmed_before_stop is (stage != "identity")
    assert stop.called is (stage != "identity")
    assert receipt.readers_closed and proc.stdout.closed and proc.stderr.closed
    proc.wait.assert_called_once_with(timeout=0 if stage == "identity" else 5)
    assert [entry.args[1] for entry in cleanup_cli.call_args_list] == [50.0] * (
        6 if stage == "inspection" else 3
    )


def test_strict_timeout_cleanup_uses_cleanup_deadline_for_identity(child, monkeypatch):
    configure, proc, _, stop = child
    tokens = {
        "input": 0,
        "reasoning": 0,
        "cache": {"read": 0, "write": 0},
    }
    data = b"".join(
        step("tool-calls", str(index), output=output, **tokens)
        for index, output in enumerate((188, 188, 188, 188, 184))
    )
    configure(data, code=None, hold=("stdout",))

    def reap_exec(**_):
        proc.returncode = -signal.SIGKILL
        return proc.returncode

    proc.wait.side_effect = reap_exec
    clock = Mock(return_value=100.0)
    monkeypatch.setattr(time, "monotonic", clock)
    monkeypatch.setattr(preflight, "check_daemon_environment", Mock())
    monkeypatch.setattr(preflight, "check_sandbox_identity", check_sandbox_identity)

    def expire_after_step_stream(*args, **kwargs):
        with closing(process.chunks(*args, **kwargs)) as stream:
            for stdout, chunk in stream:
                yield stdout, chunk
                if stdout and chunk:
                    clock.return_value = 250.0

    monkeypatch.setattr(runner, "chunks", expire_after_step_stream)
    exec_or_stop = subprocess.Popen
    from_cli = {
        "version": b"sbx version v0.55.0 hash",
        "ls": inventory_report(WORKER_ID),
        "inspect": lifecycle_report(state="running", sessions=1),
    }
    inspection_calls = []
    with ExitStack() as stack:

        def launch(argv, **kwargs):
            command = argv[2]
            if command in ("exec", "stop"):
                return exec_or_stop(argv, **kwargs)
            inspection_calls.append(command)
            if not stop.called:
                # Each read takes two seconds. Together they run past five.
                clock.return_value += 2.0
            report = (
                lifecycle_report()
                if command == "inspect" and stop.called
                else from_cli[command]
            )
            read, write = os.pipe()
            pipe = stack.enter_context(os.fdopen(read, "rb"))
            with os.fdopen(write, "wb") as writer:
                writer.write(report)
            empty_read, empty_write = os.pipe()
            empty = stack.enter_context(os.fdopen(empty_read, "rb"))
            os.close(empty_write)
            inspection = Mock(stdout=pipe, stderr=empty, returncode=0)
            inspection.poll.return_value = 0
            return inspection

        monkeypatch.setattr(subprocess, "Popen", launch)
        capture = CleanupCapture()
        result = run(
            "prompt",
            RunnerConfig(timeout_seconds=150, sandbox_id=WORKER_ID),
            execution_deadline=520.0,
            _cleanup=capture,
        )

    assert (
        result.termination_reason == "timeout" and result.returncode == -signal.SIGKILL
    )
    assert result.events.accepted_steps == 5
    assert result.events.budget_usage.observed_generated_tokens == 936
    receipt = capture.receipt
    assert receipt.client_reaped and receipt.readers_closed and receipt.deadline_met
    assert receipt.complete, receipt
    assert result.cleanup_error is None and result.sandbox_stop == "succeeded"
    assert inspection_calls == ["version", "ls", "inspect"] * 2
    stop.assert_called_once()
    proc.kill.assert_called_once_with()
    proc.wait.assert_called_once_with(timeout=5)


@pytest.mark.parametrize("reader", ["stdout", "stderr"])
def test_strict_cleanup_requires_each_exec_reader(
    child, cleanup_cli, cleanup_operation, reader
):
    _, invoke = cleanup_operation
    configure, proc, _, _ = child
    configure(step())
    other = proc.stderr if reader == "stdout" else proc.stdout
    setattr(proc, reader, None)

    capture = CleanupCapture()
    result, outcome = invoke(_cleanup=capture)

    assert outcome == "io_error"
    assert other.closed and capture.receipt.client_reaped
    assert capture.receipt.termination_confirmed
    assert not capture.receipt.readers_closed and not capture.receipt.complete
    assert f"required {reader} reader is missing" in result.cleanup_error


def test_reader_registration_failure_is_explicit_in_strict_cleanup(
    child, cleanup_cli, cleanup_operation, monkeypatch
):
    _, invoke = cleanup_operation
    configure, proc, _, _ = child
    configure(step())
    register = process.selectors.DefaultSelector.register

    def fail_stdout(selector, pipe, events):
        if pipe is proc.stdout:
            raise OSError("synthetic registration failure")
        return register(selector, pipe, events)

    monkeypatch.setattr(process.selectors.DefaultSelector, "register", fail_stdout)
    capture = CleanupCapture()
    result, outcome = invoke(_cleanup=capture)

    assert outcome == "io_error" and result.error == "synthetic registration failure"
    assert proc.stdout.closed and proc.stderr.closed
    assert capture.receipt.client_reaped and capture.receipt.termination_confirmed
    assert not capture.receipt.readers_closed and not capture.receipt.complete
    assert "readers did not initialize" in result.cleanup_error


def test_strict_cleanup_checks_closed_state_even_without_close_errors(
    child, cleanup_cli, cleanup_operation, monkeypatch
):
    _, invoke = cleanup_operation
    configure, proc, _, _ = child
    configure(step())
    with monkeypatch.context() as patch:
        patch.setattr(proc.stdout, "close", Mock(return_value=None))
        capture = CleanupCapture()
        result, _ = invoke(_cleanup=capture)

    assert proc.stderr.closed and not proc.stdout.closed
    assert not capture.receipt.readers_closed and not capture.receipt.complete
    assert "stdout reader closure not confirmed" in result.cleanup_error


@pytest.mark.parametrize("exit_code", [0, 4])
@pytest.mark.parametrize("strict", [True, False])
def test_close_failure_preserves_strict_outcomes_and_legacy_io_error(
    child, cleanup_cli, cleanup_operation, monkeypatch, exit_code, strict
):
    api, invoke = cleanup_operation
    configure, proc, _, stop = child
    configure(step(), code=exit_code)
    capture = CleanupCapture() if strict else None
    fail_close = Mock(side_effect=OSError("synthetic close failure"))
    with monkeypatch.context() as patch:
        patch.setattr(proc.stdout, "close", fail_close)
        result, outcome = invoke(_cleanup=capture)

    assert result.returncode == exit_code
    assert proc.stderr.closed and not proc.stdout.closed
    assert "synthetic close failure" in result.cleanup_error
    if api is runner:
        assert result.protocol_complete
        primary = "nonzero_exit" if exit_code else "completed"
    else:
        assert ("got 4" in (result.error or "")) is (exit_code == 4)
        primary = "mismatch" if exit_code else "passed"
    assert outcome == (primary if strict else "io_error")
    if strict:
        assert capture.receipt.termination_confirmed and capture.receipt.client_reaped
        assert not capture.receipt.readers_closed and not capture.receipt.complete
        assert cleanup_cli.call_count == 6
    else:
        assert result.cleanup_error == "pipe close: synthetic close failure"
        assert cleanup_cli.call_count == 2
    stop.assert_called_once()
    fail_close.assert_called_once()


@pytest.mark.parametrize("interruption", [process.Cancelled, process.DeadlineExpired])
def test_close_failure_preserves_strict_interruption(
    child, cleanup_cli, cleanup_operation, monkeypatch, interruption
):
    _, invoke = cleanup_operation
    configure, proc, _, _ = child
    configure(step())
    monkeypatch.setattr(
        process.selectors.DefaultSelector, "select", Mock(side_effect=interruption)
    )
    capture = CleanupCapture()
    with monkeypatch.context() as patch:
        patch.setattr(proc.stdout, "close", Mock(side_effect=OSError("close failure")))
        result, outcome = invoke(_cleanup=capture)

    assert outcome == ("cancelled" if interruption is process.Cancelled else "timeout")
    assert "close failure" in result.cleanup_error
    assert capture.receipt.termination_confirmed and not capture.receipt.complete


def test_close_failure_preserves_strict_budget_exhaustion(
    child, cleanup_cli, monkeypatch
):
    configure, proc, _, _ = child
    configure(step("tool-calls"))
    capture = CleanupCapture()
    with monkeypatch.context() as patch:
        patch.setattr(proc.stdout, "close", Mock(side_effect=OSError("close failure")))
        result = run(
            "prompt", RunnerConfig(budgets=BudgetLimits(max_steps=1)), _cleanup=capture
        )

    assert result.termination_reason == "budget_exhausted"
    assert result.exhausted_budget is not None
    assert "close failure" in result.cleanup_error
    assert capture.receipt.termination_confirmed and not capture.receipt.complete


@pytest.mark.parametrize("abort", [True, False])
@pytest.mark.parametrize("closure_time", [139.999, 140.0])
def test_strict_cleanup_deadline_includes_last_reader_close(
    child, cleanup_cli, cleanup_operation, monkeypatch, abort, closure_time
):
    api, invoke = cleanup_operation
    configure, proc, _, stop = child
    configure(b"bad\n" if abort else step(), code=125 if abort else 0)
    clock = Mock(return_value=100.0)
    monkeypatch.setattr(time, "monotonic", clock)
    close_stderr = proc.stderr.close

    def close_at_boundary():
        close_stderr()
        clock.return_value = closure_time

    monkeypatch.setattr(proc.stderr, "close", close_at_boundary)
    capture = CleanupCapture()
    result, outcome = invoke(_cleanup=capture, execution_deadline=110.0)

    if api is runner:
        assert outcome == ("invalid_output" if abort else "completed")
    else:
        assert outcome == ("client_error" if abort else "passed")
    receipt = capture.receipt
    assert receipt.termination_confirmed and receipt.client_reaped
    assert receipt.readers_closed and proc.stdout.closed and proc.stderr.closed
    assert receipt.deadline_met is (closure_time < 140.0)
    assert receipt.complete is receipt.deadline_met
    assert result.cleanup_error == ("; ".join(receipt.errors) or None)
    if closure_time == 140.0:
        assert "cleanup deadline reached" in result.cleanup_error
    assert [entry.args[1] for entry in cleanup_cli.call_args_list] == [140.0] * 6
    stop.assert_called_once()


def test_strict_cleanup_checks_deadline_at_publication(
    child, cleanup_cli, cleanup_operation, monkeypatch
):
    _, invoke = cleanup_operation
    configure, proc, _, _ = child
    configure(step())
    clock = Mock(return_value=100.0)
    monkeypatch.setattr(time, "monotonic", clock)
    capture = CleanupCapture()
    publish = capture._publish

    def publish_late(receipt, deadline):
        assert deadline == 140.0 and proc.stdout.closed and proc.stderr.closed
        clock.return_value = 141.0
        publish(receipt, deadline)

    monkeypatch.setattr(capture, "_publish", publish_late)
    result, _ = invoke(_cleanup=capture)

    assert capture.receipt.readers_closed and capture.receipt.termination_confirmed
    assert not capture.receipt.deadline_met and not capture.receipt.complete
    assert "cleanup deadline reached" in result.cleanup_error


@pytest.mark.parametrize("with_event", [False, True])
@pytest.mark.parametrize("stop_code", [0, 7])
def test_sigint_during_runner_receipt_publication(monkeypatch, with_event, stop_code):
    local_popen = subprocess.Popen
    clients = []

    def launch_cli(argv, **kwargs):
        if argv[2] == "stop":
            script = f"raise SystemExit({stop_code})"
        else:
            assert argv[2] == "exec"
            script = (
                f"import sys; sys.stdout.buffer.write({step()!r}); "
                "print('child diagnostic', file=sys.stderr); raise SystemExit(4)"
            )
        client = local_popen([sys.executable, "-c", script], **kwargs)
        clients.append(client)
        return client

    monkeypatch.setattr(subprocess, "Popen", launch_cli)
    monkeypatch.setattr(runner, "inspect_sandbox", Mock(return_value=WORKER_ID))
    monkeypatch.setattr(preflight, "check_sandbox_identity", Mock())
    monkeypatch.setattr(preflight, "_read_cli", Mock(return_value=lifecycle_report()))
    capture = CleanupCapture()
    publish = capture._publish

    def publish_with_sigint(receipt, deadline):
        signal.raise_signal(signal.SIGINT)
        publish(receipt, deadline)

    monkeypatch.setattr(capture, "_publish", publish_with_sigint)
    cancel = Event() if with_event else None
    previous = signal.signal(signal.SIGINT, signal.default_int_handler)
    try:
        result = run("prompt", cancel=cancel, _cleanup=capture)
        assert signal.getsignal(signal.SIGINT) is signal.default_int_handler
    finally:
        signal.signal(signal.SIGINT, previous)

    assert result.termination_reason == "nonzero_exit"
    assert result.returncode == 4 and result.protocol_complete
    assert result.stderr_tail == "child diagnostic\n"
    assert cancel is None or not cancel.is_set()
    assert result.sandbox_stop == ("failed" if stop_code else "succeeded")
    receipt = capture.receipt
    assert receipt.interrupted and not receipt.complete
    assert receipt.termination_confirmed and receipt.deadline_met
    assert receipt.client_reaped and receipt.readers_closed
    assert result.cleanup_error == (
        "sbx stop exited 7; cleanup interrupted by SIGINT"
        if stop_code
        else "cleanup interrupted by SIGINT"
    )
    assert [client.returncode for client in clients] == [4, stop_code]


@pytest.mark.parametrize("reaped", [True, False])
def test_strict_cleanup_gives_killed_client_bounded_emergency_reap(
    child, cleanup_cli, cleanup_operation, monkeypatch, reaped
):
    _, invoke = cleanup_operation
    configure, proc, _, stop = child
    configure(step())
    clock = Mock(return_value=100.0)
    monkeypatch.setattr(time, "monotonic", clock)

    def launch_stop(*args, **kwargs):
        clock.return_value = 138.0
        return stop.return_value

    def wait_for_exec(*, timeout):
        if timeout == 2:
            clock.return_value = 140.0
            raise subprocess.TimeoutExpired("exec", timeout)
        if not reaped:
            raise subprocess.TimeoutExpired("exec", timeout)
        return 0

    stop.side_effect = launch_stop
    proc.wait.side_effect = wait_for_exec
    capture = CleanupCapture()
    result, _ = invoke(_cleanup=capture)

    proc.kill.assert_called_once()
    assert proc.wait.call_args_list == [call(timeout=2), call(timeout=5)]
    stop.return_value.wait.assert_called_once_with(timeout=0)
    assert capture.receipt.client_reaped is reaped
    assert capture.receipt.readers_closed and not capture.receipt.complete
    assert "cleanup deadline reached" in result.cleanup_error
    assert ("sbx exec reap" in result.cleanup_error) is (not reaped)


def test_legacy_cli_stop_uses_command_outcome_without_strict_inspection(
    child, cleanup_cli, monkeypatch, capsys
):
    configure, _, _, stop = child
    configure(b"bad\n")
    monkeypatch.setattr(sys, "argv", ["local-harness", "prompt"])
    assert cli.main() == 1
    result = json.loads(capsys.readouterr().out)
    assert result["termination_reason"] == "invalid_output"
    assert result["sandbox_stop"] == "succeeded" and result["cleanup_error"] is None
    assert set(result) == {
        "events",
        "termination_reason",
        "returncode",
        "protocol_complete",
        "duration_seconds",
        "stderr_tail",
        "error",
        "sandbox_stop",
        "cleanup_error",
        "stderr_truncated",
        "budgets",
        "prior_task_generated_tokens",
        "exhausted_budget",
        "unavailable_budget",
        "budget_enforcement_seconds",
        "sandbox_id",
    }
    assert [entry.args[0][0] for entry in cleanup_cli.call_args_list] == [
        "version",
        "ls",
    ]
    stop.assert_called_once()
