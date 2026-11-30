import json
import os
import signal
import subprocess
import sys
import time
from contextlib import ExitStack
from threading import Event, Thread
from unittest.mock import Mock

import pytest

from local_harness import cli, process, runner
from local_harness.events import EventParser
from local_harness.runner import RunnerConfig, run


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
    return event("step_start", message) + event(
        "step_finish", message, reason=reason, tokens=tokens
    )


@pytest.fixture
def child(monkeypatch):
    proc = Mock()
    stop = Mock()
    stop.return_value.wait.return_value = 0
    launch = Mock(return_value=proc)
    monkeypatch.setattr(runner, "inspect_sandbox", Mock())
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
            "agent_error",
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
    configure(step("tool-calls", input=9), b"partial diagnostic", code=17)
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
    clock = Mock(side_effect=[10.0, 10.0, 10.0, 12.0, 13.0])
    monkeypatch.setattr(time, "monotonic", clock)
    result = run("prompt", RunnerConfig(timeout_seconds=300), execution_deadline=12.0)
    assert result.termination_reason == "timeout"
    assert result.duration_seconds == 3
    stop.assert_called_once()
    stop.return_value.wait.assert_called_once_with(timeout=30)
    proc.wait.assert_called_once_with(timeout=5)
