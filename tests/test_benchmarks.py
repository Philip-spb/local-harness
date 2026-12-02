import hashlib
import importlib
import json
import sys
from pathlib import Path
from unittest.mock import Mock

import pytest

from local_harness.events import ToolCall
from local_harness.runner import RunResult
from local_harness.task import load_task
from local_harness.verification import VerificationResult

BENCHMARKS = Path(__file__).resolve().parents[1] / "benchmarks"
CASES = (
    "calculator",
    "csv-parser",
    "lru-cache",
    "sqlite-repository",
    "async-rate-limiter",
    "async-task-queue",
)


@pytest.fixture
def benchmark(monkeypatch):
    monkeypatch.syspath_prepend(str(BENCHMARKS))
    return importlib.import_module("run_case")


@pytest.mark.parametrize("name", CASES)
def test_case_keeps_canonical_acceptance_outside_starter(name):
    case = BENCHMARKS / "cases" / name
    task = load_task(case / "task.json")
    assert task.task_id == name
    assert task.max_attempts == 2
    assert "python3 -B smoke.py" in task.implementation_prompt
    assert len(task.verification_commands) == 1
    command = task.verification_commands[0]
    assert command.argv[:4] == ("/usr/local/bin/python3", "-I", "-B", "-c")
    assert command.expected_stdout == "acceptance passed\n"
    code = command.argv[-1]
    compile(code, "<canonical acceptance>", "exec")
    assert "acceptance passed" not in task.implementation_prompt
    files = sorted((case / "start").iterdir())
    assert len(files) == 2
    assert "smoke.py" in {file.name for file in files}
    for file in files:
        source = file.read_text()
        compile(source, str(file), "exec")
        assert "acceptance passed" not in source


def test_standalone_stages_only_starter_and_scores_confirmed_mismatch(
    benchmark, monkeypatch
):
    agent = RunResult(
        termination_reason="completed", returncode=0, protocol_complete=True
    )
    agent.events.finish_reason = "stop"
    agent.events.tool_calls.append(ToolCall("glob", "call_1", "error"))
    agent.events.tool_errors = 1
    run = Mock(return_value=agent)
    check = Mock(
        side_effect=[
            VerificationResult(
                status="passed",
                returncode=0,
                sandbox_id="c552b500-78cc-429a-8ee8-c4784ae9a69d",
            ),
            VerificationResult(status="mismatch", returncode=1, duration_seconds=1),
        ]
    )
    stop = Mock(return_value={"status": "succeeded"})
    monkeypatch.setattr(benchmark, "run", run)
    monkeypatch.setattr(benchmark, "verify", check)
    monkeypatch.setattr(benchmark, "stop", stop)

    case = benchmark.CASES / "calculator"
    model = benchmark.MODELS["ornith"]
    result = benchmark.run_case(case, model, "standalone", "fresh-worker")
    task = load_task(case / "task.json")
    staged = json.loads(check.call_args_list[0].args[0].argv[-1])
    assert set(staged) == {"calculator.py", "smoke.py"}
    assert check.call_args.args[0] == task.verification_commands[0]
    assert (
        run.call_args.args[0] == f"{task.description}\n\n{task.implementation_prompt}"
    )
    assert run.call_args.kwargs["observe_only"] is True
    assert (
        run.call_args.kwargs["execution_deadline"]
        == check.call_args.kwargs["execution_deadline"]
    )
    assert result["attempt_count"] == 1
    assert result["tool_errors"] == result["tool_errors_in_completed_sessions"] == 1
    assert result["outcome"] == "functional_mismatch"
    assert result["functional_pass"] is result["first_attempt_success"] is False
    assert result["verification_seconds"] == 1
    assert all(v is None for v in result["tokens"].values())
    stop.assert_called_once_with("fresh-worker", result["sandbox_id"])
    assert run.call_args.args[1].sandbox_id == result["sandbox_id"]
    assert check.call_args.args[1].sandbox_id == result["sandbox_id"]


def test_rejected_preflight_preserves_unscored_setup_error(benchmark, monkeypatch):
    monkeypatch.setattr(
        benchmark,
        "verify",
        Mock(return_value=VerificationResult(status="preflight_error")),
    )
    stop = Mock()
    monkeypatch.setattr(benchmark, "stop", stop)

    result = benchmark.run_case(
        benchmark.CASES / "calculator", benchmark.MODELS["qwen"], "harness", "unsafe"
    )
    assert result["status"] == "setup_error"
    assert result["functional_pass"] is None
    assert result["attempt_count"] == 0
    stop.assert_not_called()


def test_cli_refuses_to_reuse_a_sandbox_name(benchmark, monkeypatch, tmp_path):
    def run_case(*args, **kwargs):
        sandbox = args[3]
        benchmark.ACTIVE.get().workers[sandbox]["final_state"] = "stopped"
        return {
            "status": "functional_checks_passed",
            "final_success": True,
            "cleanup": {"status": "succeeded"},
        }

    execute = Mock(side_effect=run_case)
    monkeypatch.setattr(benchmark, "check_daemon", Mock())
    monkeypatch.setattr(
        benchmark,
        "inventory_id",
        Mock(return_value="c552b500-78cc-429a-8ee8-c4784ae9a69d"),
    )
    monkeypatch.setattr(
        benchmark,
        "inspect_identity",
        Mock(return_value={"image_digest": "sha256:" + "a" * 64}),
    )
    monkeypatch.setattr(benchmark, "run_case", execute)
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    argv = [
        "run_case.py",
        "calculator",
        "--model",
        "ornith",
        "--mode",
        "standalone",
        "--fresh-sandbox",
        "fresh-worker",
        "--output",
    ]
    tmp_path.chmod(0o700)
    first = tmp_path / "first.json"
    second = tmp_path / "second.json"
    monkeypatch.setattr(sys, "argv", [*argv, str(first)])
    assert benchmark.main() == 0
    assert json.loads(first.read_text())["final_success"]
    monkeypatch.setattr(sys, "argv", [*argv, str(second)])
    with pytest.raises(SystemExit) as exc:
        benchmark.main()
    assert exc.value.code == 2
    assert not second.exists()
    assert execute.call_count == 1


def test_profile_is_staged_and_hashed_separately(benchmark, monkeypatch):
    monkeypatch.setattr(
        benchmark,
        "verify",
        check := Mock(return_value=VerificationResult(status="preflight_error")),
    )
    case = benchmark.CASES / "calculator"
    model = benchmark.MODELS["ornith"]
    baseline = benchmark.run_case(case, model, "harness", "baseline")
    selected = benchmark.run_case(
        case, model, "harness", "profiled", profile="python-lightweight"
    )
    staged = json.loads(check.call_args.args[0].argv[-1])
    profile = (benchmark.PROFILES / "python-lightweight" / "AGENTS.md").read_bytes()
    assert staged.pop("AGENTS.md").encode("utf-8") == profile
    assert staged == json.loads(check.call_args_list[0].args[0].argv[-1])
    assert selected["profile"] == "python-lightweight"
    assert selected["profile_sha256"] == hashlib.sha256(profile).hexdigest()
    assert selected["starting_files_sha256"] == baseline["starting_files_sha256"]
    assert baseline["profile"] is baseline["profile_sha256"] is None


@pytest.mark.parametrize("missing", [False, True])
def test_case_cleanup_refuses_replaced_or_unidentified_worker(
    benchmark, monkeypatch, missing
):
    from benchmark_support import sandbox

    monkeypatch.setattr(sandbox, "check_daemon", Mock())
    monkeypatch.setattr(
        sandbox,
        "inventory_id",
        Mock(return_value="90b1c88a-6c8c-4368-a849-4ae3baa16cd4"),
    )
    client = Mock()
    monkeypatch.setattr(sandbox, "sbx", client)
    result = benchmark.stop(
        "fresh-worker", None if missing else "c552b500-78cc-429a-8ee8-c4784ae9a69d"
    )
    assert result["status"] == "failed" and result["identity_unresolved"]
    client.assert_not_called()
