"""Regression cases for benchmark persistence, isolation and measurement."""

import base64
import importlib
import importlib.util
import json
import os
import random
import subprocess
import sys
import time
from contextlib import nullcontext
from dataclasses import replace
from datetime import datetime
from pathlib import Path
from threading import Event, Timer
from types import SimpleNamespace
from unittest.mock import Mock, call

import pytest

from local_harness import artifact_runtime, verification
from local_harness._workers import artifacts
from local_harness.preflight import PreflightError
from local_harness.process import (
    Cancelled,
    CleanupReceipt,
    DeadlineExpired,
    kill_and_reap,
    remaining,
)
from local_harness.requirements import RequirementVerifier, python_requirement_command
from local_harness.runner import RunResult
from local_harness.task import (
    RequirementDefinition,
    TaskDefinition,
    VerificationCommand,
    load_task,
)
from local_harness.verification import VerificationResult

RESULTS = Path(__file__).resolve().parents[1] / "benchmark-results"
CASE = "csv-parser"
WORKER_ID = "c552b500-78cc-429a-8ee8-c4784ae9a69d"
OTHER_ID = "90b1c88a-6c8c-4368-a849-4ae3baa16cd4"
CLEAN_RECEIPT = {"complete": True, "issues": []}
CLEAN_CLIENT = {"returncode": 0, "cleanup_error": None, "sandbox_stop": "not_requested"}


def strict_receipt(worker_id):
    return CleanupReceipt(
        worker_id,
        identity_confirmed_before_stop=True,
        stop_command="succeeded",
        stopped_confirmed=True,
        zero_sessions_confirmed=True,
        termination_confirmed=True,
        client_reaped=True,
        readers_closed=True,
        deadline_met=True,
    )


@pytest.fixture
def benchmark_modules(monkeypatch, tmp_path):
    for directory in (
        RESULTS,
        RESULTS / "ornith-early-stopping",
        RESULTS / "ornith-execution-analysis",
        RESULTS / "ornith-targeted",
        RESULTS / "ornith-adaptive",
        RESULTS / "ornith-bounded",
    ):
        monkeypatch.syspath_prepend(str(directory))
    names = (
        "run_checkpoints",
        "benchmark_support.output",
        "benchmark_support.sandbox",
        "benchmark_support.transport",
    )
    modules = tuple(importlib.import_module(name) for name in names)
    monkeypatch.setattr(
        modules[1], "state_directory", lambda: tmp_path.resolve() / "journal"
    )
    return modules


@pytest.fixture
def private_output(tmp_path):
    path = tmp_path.resolve() / "output"
    path.mkdir(mode=0o700)
    return path


def load_benchmark_script(directory, filename):
    spec = importlib.util.spec_from_file_location(
        "benchmark_under_test", RESULTS / directory / filename
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_output_publication_is_exclusive_and_ignores_old_temp_name(
    benchmark_modules, private_output
):
    _, output, _, _ = benchmark_modules
    victim = private_output.parent / "unrelated.txt"
    victim.write_bytes(b"untouched")
    (private_output / "result.tmp").symlink_to(victim)
    with output.OutputDirectory(private_output) as records:
        records.publish("result.json", b"first")
        with pytest.raises(FileExistsError):
            records.publish("result.json", b"replacement")
        with pytest.raises(ValueError):
            records.exists("result.tmp")
        with pytest.raises(OSError):
            records.read("result.tmp")
    assert victim.read_bytes() == b"untouched"
    assert (private_output / "result.json").read_bytes() == b"first"
    assert sorted(path.name for path in private_output.iterdir()) == [
        "result.json",
        "result.tmp",
    ]


def test_output_refuses_unsafe_directory_and_ancestor(
    benchmark_modules, private_output
):
    _, output, _, _ = benchmark_modules
    symlink = private_output.with_name("alias")
    symlink.symlink_to(private_output, target_is_directory=True)
    with pytest.raises(OSError), output.OutputDirectory(symlink):
        pytest.fail("accepted a symlink")
    private_output.chmod(0o770)
    with (
        pytest.raises(ValueError, match="private"),
        output.OutputDirectory(private_output),
    ):
        pytest.fail("accepted group access")
    child = private_output / "private-child"
    child.mkdir(mode=0o700)
    with (
        pytest.raises(ValueError, match="unsafe parent"),
        output.OutputDirectory(child),
    ):
        pytest.fail("accepted a writable ancestor")


def test_output_refuses_directory_replacement_at_publication(
    benchmark_modules, private_output, monkeypatch
):
    _, output, _, _ = benchmark_modules
    displaced = private_output.with_name("displaced")
    fsync = os.fsync

    def replace_before_publication(fd):
        fsync(fd)
        private_output.rename(displaced)
        private_output.mkdir(mode=0o700)

    with output.OutputDirectory(private_output) as records:
        monkeypatch.setattr(output.os, "fsync", replace_before_publication)
        with pytest.raises(ValueError, match="path changed"):
            records.publish("record", b"only through the pinned directory")
    assert not list(private_output.iterdir())
    assert not list(displaced.iterdir())


def checkpoint_fixture(checkpoints):
    task_path = checkpoints.pilot.bench.CASES / CASE / "task.json"
    baseline, verdicts = checkpoints.load_baseline(CASE, task_path)
    raw = b"\xef\xbb\xbf\xff\r\n"
    sha = checkpoints.digest(raw)
    return raw, {
        "case": CASE,
        "status": "collected",
        "lifecycle": CLEAN_RECEIPT,
        "task_sha256": checkpoints.digest(task_path.read_bytes()),
        "snapshot_sha256": checkpoints.digest(baseline),
        "probe_sha256": checkpoints.targeted.legacy_probe_sha(CASE),
        "baseline": {key: verdicts[key] for key in ("canonical", "requirements")},
        "workers": {
            "recorded": {
                "role": "checkpoint-agent",
                "sandbox_id": WORKER_ID,
                "final_state": "stopped",
            }
        },
        "agent_worker": "recorded",
        "agent": {
            "termination_reason": "timeout",
            "cleanup_error": None,
            "returncode": 143,
            "sandbox_stop": "succeeded",
            "invalid_records": 0,
            "session_id": "recorded-session",
        },
        "collection": {
            "cleanup_errors": [],
            "shutdown_requested": True,
            "shutdown_acknowledged": True,
            "client_exit": 0,
            "reader_eof_monotonic_seconds": 2.0,
            "incomplete": 0,
        },
        "artifacts": {sha: checkpoints.encode_artifact(raw)},
        "checkpoints": [
            {"sha256": sha, "size_bytes": len(raw), "tool_call_id": "tool-id"}
        ],
        "final": {"sha256": sha, "size_bytes": len(raw)},
    }


@pytest.mark.parametrize("interrupt", [Cancelled, KeyboardInterrupt, OSError])
def test_interrupted_checkpoint_assessment_can_resume_from_exact_bytes(
    benchmark_modules, private_output, monkeypatch, interrupt
):
    checkpoints, output, _, _ = benchmark_modules
    raw, collection = checkpoint_fixture(checkpoints)
    collection_name = f"{CASE}-B.json"
    assessment = f"{CASE}-B.assessment.json"
    assess = Mock(side_effect=interrupt)
    monkeypatch.setattr(checkpoints.targeted, "assess", assess)
    monkeypatch.setattr(
        checkpoints, "experiment", Mock(side_effect=AssertionError("inference"))
    )
    with output.OutputDirectory(private_output) as records:
        records.publish_json(collection_name, collection)
        original = records.read(collection_name)
        with pytest.raises(interrupt):
            checkpoints.run_case(records, CASE, 1, rescore=True)
        assert not records.exists(assessment)
        assert records.read(collection_name) == original

        def pass_checks(case, task, module, data, workers, evidence, **kwargs):
            assert data == raw
            workers["verifier"] = {"sandbox_id": OTHER_ID, "final_state": "stopped"}
            evidence.update(
                canonical="passed",
                requirements=dict.fromkeys(
                    collection["baseline"]["requirements"], "pass"
                ),
            )

        assess.side_effect = pass_checks
        checkpoints.run_case(records, CASE, 1, rescore=True)
        result = records.read_json(assessment)
        assert result["status"] == "scored"
        assert result["collection_sha256"] == checkpoints.digest(original)
        assert result["final"]["canonical"] == "passed"
        assert result["summary"]["first_passing_both_checkpoint"] == 0
        assert records.read(collection_name) == original
        checkpoints.run_case(records, CASE, 1, rescore=True)
        assert assess.call_count == 2


@pytest.mark.parametrize(
    ("key", "value"),
    [
        ("case", "wrong"),
        ("status", "reserved"),
        ("task_sha256", "wrong"),
        ("probe_sha256", "wrong"),
        ("snapshot_sha256", "wrong"),
        ("final", {"sha256": "unknown", "size_bytes": 4}),
        ("agent", {"termination_reason": "launch_error"}),
        (
            "workers",
            {"recorded": {"role": "checkpoint-agent", "final_state": "running"}},
        ),
        ("collection", {"cleanup_errors": ["failed pipe cleanup"]}),
    ],
)
def test_invalid_checkpoint_resume_creates_no_assessment(
    benchmark_modules, private_output, monkeypatch, key, value
):
    checkpoints, output, sandbox, _ = benchmark_modules
    _, collection = checkpoint_fixture(checkpoints)
    collection[key] = value
    scorer = Mock()
    monkeypatch.setattr(checkpoints, "score", scorer)
    with output.OutputDirectory(private_output) as records:
        name = f"{CASE}-B.json"
        records.publish_json(name, collection)
        original = records.read(name)
        with pytest.raises(sandbox.PilotFailure):
            checkpoints.run_case(records, CASE, 1, rescore=True)
        assert records.read(name) == original
    scorer.assert_not_called()
    assert [path.name for path in private_output.iterdir()] == [name]


def test_checkpoint_resume_rejects_changed_encoded_bytes(
    benchmark_modules, private_output
):
    checkpoints, output, sandbox, _ = benchmark_modules
    _, collection = checkpoint_fixture(checkpoints)
    collection["artifacts"][collection["final"]["sha256"]]["base64"] = "AAAA"
    with output.OutputDirectory(private_output) as records:
        records.publish_json(f"{CASE}-B.json", collection)
        with pytest.raises(sandbox.PilotFailure, match="digest and size"):
            checkpoints.run_case(records, CASE, 1, rescore=True)


@pytest.mark.parametrize("changed", ["file", "ancestor", "sibling"])
def test_artifact_rejects_path_changes_after_descriptor_validation(
    benchmark_modules, tmp_path, monkeypatch, changed
):
    from benchmark_support import artifacts

    parent = tmp_path.resolve() / "parent"
    directory = parent / "workspace"
    directory.mkdir(parents=True)
    artifact = directory / "inventory.py"
    original = b"# synthetic evidence"
    artifact.write_bytes(original)
    monkeypatch.setattr(artifacts, "DIRECTORIES", directory.parts[1:])
    fdopen = os.fdopen

    class RacingRead:
        def __init__(self, fd, mode):
            self.stream = fdopen(fd, mode)

        def __enter__(self):
            return self

        def __exit__(self, *_):
            self.stream.close()

        def fileno(self):
            return self.stream.fileno()

        def read(self, limit):
            if changed == "file":
                artifact.rename(directory / "old.py")
                artifact.write_bytes(original)
            elif changed == "ancestor":
                displaced = parent.with_name("displaced")
                parent.rename(displaced)
                parent.symlink_to(displaced, target_is_directory=True)
            else:
                (directory / "new.py").write_bytes(b"fixture")
            return self.stream.read(limit)

    monkeypatch.setattr(os, "fdopen", RacingRead)
    with pytest.raises((ValueError, OSError), match="changed"):
        artifacts.snapshot("inventory.py")


def test_worst_case_artifact_roundtrips_within_capture_and_argv_limits(
    benchmark_modules,
):
    _, _, _, transport = benchmark_modules
    from benchmark_support.artifacts import MAX_BYTES, digest

    raw = random.Random(123).randbytes(MAX_BYTES)
    encoded = base64.b64encode(raw).decode("ascii")
    stdout = f"{digest(raw)}\n{encoded}\n"
    assert len(stdout.encode()) == transport.ARTIFACT_CAPTURE
    assert transport.unpack_recovery(stdout) == raw
    overlay, *chunks = transport.stage_args(
        {"inventory.py": raw, "smoke.py": b"fixture"}, ""
    )
    assert not overlay and len(chunks) > 1
    assert base64.b64decode(json.loads("".join(chunks))["inventory.py"]) == raw
    VerificationCommand(("python", "-c", transport.STAGE, overlay, *chunks))
    with pytest.raises(ValueError, match="digest"):
        transport.unpack_recovery(stdout.replace(digest(raw), "0" * 64))


@pytest.mark.parametrize(
    "var", ["DOCKER_SANDBOXES_API", "SANDBOXES_STORAGE_ROOT", "XDG_CONFIG_HOME"]
)
def test_provision_blocks_custom_daemon_before_any_client_operation(
    benchmark_modules, monkeypatch, var
):
    _, _, sandbox, _ = benchmark_modules
    monkeypatch.setattr(sandbox, "enroll", Mock())
    launch = Mock()
    monkeypatch.setenv(var, "/synthetic")
    monkeypatch.setattr(sandbox, "command", launch)
    with pytest.raises(PreflightError, match="unsupported custom daemon"):
        sandbox.provision(time.monotonic() + 10, {}, "verify", False)
    launch.assert_not_called()


def test_daemon_version_mismatch_is_rejected_before_provisioning(
    benchmark_modules, monkeypatch
):
    _, _, sandbox, _ = benchmark_modules
    monkeypatch.setattr(sandbox, "enroll", Mock())
    client = Mock(
        side_effect=[
            b"sbx version v0.55.0 build",
            json.dumps(
                {
                    "status": "running",
                    "socket": str(sandbox.RUNTIME_DIR.parent / "sandboxd.sock"),
                    "update": {"running_version": "v0.56.0"},
                }
            ).encode(),
        ]
    )
    monkeypatch.setattr(sandbox, "sbx", client)
    with pytest.raises(PreflightError, match="unavailable local sandbox daemon"):
        sandbox.provision(time.monotonic() + 10, {}, "verify", False)
    assert [entry.args[1] for entry in client.call_args_list] == ["version", "daemon"]


@pytest.mark.parametrize("has_cache", [False, True])
def test_offline_verifier_requires_local_pinned_cache_and_forbids_source_build(
    benchmark_modules, monkeypatch, has_cache
):
    _, _, sandbox, _ = benchmark_modules
    images = (
        [
            {"repository": sandbox.TEMPLATE_REPO, "digest": dig}
            for dig in (sandbox.IMAGE, sandbox.BUILTIN_KIT.split("@")[1])
        ]
        if has_cache
        else []
    )
    client = Mock(
        side_effect=[
            json.dumps({"key": "kit.shortcuts.opencode", "value": ""}).encode(),
            json.dumps(images).encode(),
        ]
    )
    monkeypatch.setattr(sandbox, "sbx", client)
    if has_cache:
        assert sandbox.offline_create_args(100) == (
            "--pull",
            "never",
            "--template",
            sandbox.OFFLINE_TEMPLATE,
            "--deny-network",
            "**",
            "opencode",
        )
    else:
        with pytest.raises(sandbox.PilotFailure, match="local cache"):
            sandbox.offline_create_args(100)


@pytest.mark.parametrize("old_worker", [{}, {"sandbox_id": WORKER_ID}])
def test_historical_replacement_is_never_inspected_or_stopped(
    benchmark_modules, monkeypatch, old_worker
):
    _, _, sandbox, _ = benchmark_modules
    check_daemon = Mock()
    inventory = Mock(return_value=OTHER_ID)
    client = Mock()
    monkeypatch.setattr(sandbox, "check_daemon", check_daemon)
    monkeypatch.setattr(sandbox, "inventory_id", inventory)
    monkeypatch.setattr(sandbox, "sbx", client)
    with pytest.raises(sandbox.PilotFailure, match="identity"):
        sandbox.checked_workload(100, "recorded-work", old_worker, stopped=True)
    with pytest.raises(sandbox.PilotFailure, match="identity"):
        sandbox.stop("recorded-work", {"recorded-work": old_worker})
    assert old_worker["cleanup_unresolved"]
    if "sandbox_id" not in old_worker:
        check_daemon.assert_not_called()
        inventory.assert_not_called()
    client.assert_not_called()


@pytest.mark.parametrize("age", [0, 60])
def test_cancelled_create_reconciles_matching_instance_only(
    benchmark_modules, monkeypatch, age
):
    _, _, sandbox, _ = benchmark_modules
    monkeypatch.setattr(sandbox, "enroll", Mock())
    workers = {}
    cancel = Event()
    worker = "cancelled-create"
    stop = Mock()
    monkeypatch.setattr(sandbox, "check_daemon", Mock())
    inventory = Mock(side_effect=[None, WORKER_ID])
    monkeypatch.setattr(sandbox, "inventory_id", inventory)
    monkeypatch.setattr(sandbox, "stop", stop)
    monkeypatch.setattr(
        sandbox,
        "inspect_identity",
        Mock(
            return_value={
                "created_at": datetime.fromtimestamp(time.time() - age)
                .astimezone()
                .isoformat(),
                "created_version": sandbox.VERSION,
                "image_digest": sandbox.IMAGE,
            }
        ),
    )
    deadline = time.monotonic() + 10
    with (
        pytest.raises(Cancelled),
        sandbox.track_creation(
            deadline, worker, workers, {}, expected_image=sandbox.IMAGE, cancel=cancel
        ),
    ):
        cancel.set()
        sandbox.remaining(deadline, cancel)
    state = workers[worker]
    if age:
        assert "sandbox_id" not in state and "creation_unconfirmed" in state
        stop.assert_not_called()
    else:
        assert state["sandbox_id"] == WORKER_ID
        stop.assert_called_once_with(worker, workers)
    assert inventory.call_args_list[0] == call(deadline, worker, cancel)
    assert inventory.call_args.args[2] is None


def test_provisioning_client_wait_is_cancellable(benchmark_modules):
    _, _, sandbox, _ = benchmark_modules
    cancel = Event()
    started = time.monotonic()
    timer = Timer(0.1, cancel.set)
    timer.start()
    try:
        with pytest.raises(Cancelled):
            sandbox.command(
                started + 10,
                (sys.executable, "-c", "import time; time.sleep(30)"),
                cancel=cancel,
            )
    finally:
        timer.cancel()
        timer.join()
    assert time.monotonic() - started < 5


def identity_report(sandbox, worker, **overrides):
    return {
        "name": worker,
        "id": WORKER_ID,
        "daemon_version": sandbox.VERSION,
        "image_digest": sandbox.IMAGE,
        "state": "stopped",
        "sessions": 0,
        **overrides,
    }


@pytest.mark.parametrize(
    ("initial", "final", "message"),
    [
        ("stopped", {}, None),
        ("running", {}, None),
        ("running", {"state": "running"}, "stop not confirmed"),
        ("stopped", {"sessions": 1}, "stop not confirmed"),
        ("running", {"sessions": False}, "state could not be confirmed"),
        ("running", {"id": OTHER_ID}, "state could not be confirmed"),
        ("running", {"id": None}, "state could not be confirmed"),
        ("running", {"image_digest": "sha256:" + "a" * 64}, "stop not confirmed"),
        ("running", b'{"sessions":1,', "malformed"),
    ],
)
def test_stop_requires_positive_inspection_evidence(
    benchmark_modules, monkeypatch, initial, final, message
):
    _, _, sandbox, _ = benchmark_modules
    worker = "cleanup-worker"
    inventory = json.dumps([{"name": worker, "id": WORKER_ID}]).encode()
    malformed = isinstance(final, bytes)
    if malformed:
        stopped = final + json.dumps(identity_report(sandbox, worker)).encode()[1:]
    else:
        stopped = json.dumps(identity_report(sandbox, worker, **final)).encode()
    replies = [inventory, stopped]
    if initial == "running":
        running = json.dumps(identity_report(sandbox, worker, state=initial)).encode()
        replies = [inventory, running, b"", *replies]
    client = Mock(side_effect=replies)
    monkeypatch.setattr(sandbox, "check_daemon", Mock())
    monkeypatch.setattr(sandbox, "sbx", client)
    state = {"sandbox_id": WORKER_ID, "expected_image": sandbox.IMAGE}
    workers = {worker: state}

    if message:
        expected = PreflightError if malformed else sandbox.PilotFailure
        with pytest.raises(expected, match=message):
            sandbox.stop(worker, workers)
        assert state["cleanup_unresolved"] is True
        assert message in state["cleanup_errors"][0]
        assert "final_state" not in state
    else:
        sandbox.stop(worker, workers)
        assert state["final_state"] == "stopped"
        assert "cleanup_unresolved" not in state
    commands = [entry.args[1] for entry in client.call_args_list]
    assert commands == (
        ["ls", "inspect", "stop", "ls", "inspect"]
        if initial == "running"
        else ["ls", "inspect"]
    )
    assert len({entry.args[0] for entry in client.call_args_list}) == 1
    assert all(entry.kwargs["cancel"] is None for entry in client.call_args_list)


def test_cleanup_failure_preserves_cancellation(benchmark_modules, monkeypatch):
    _, _, sandbox, _ = benchmark_modules
    worker = "cancelled-worker"
    report = json.dumps(identity_report(sandbox, worker, state="running")).encode()
    monkeypatch.setattr(sandbox, "check_daemon", Mock())
    monkeypatch.setattr(sandbox, "inventory_id", Mock(return_value=WORKER_ID))
    monkeypatch.setattr(sandbox, "sbx", Mock(side_effect=[report, b"", report]))
    state = {"sandbox_id": WORKER_ID}
    with (
        pytest.raises(Cancelled) as caught,
        sandbox.stop_after(worker, {worker: state}),
    ):
        raise Cancelled
    assert caught.value.__notes__ == ["sandbox cleanup: sandbox stop not confirmed"]
    assert state["cleanup_unresolved"] is True
    assert state["cleanup_errors"] == ["sandbox stop not confirmed"]


@pytest.mark.parametrize(
    ("status", "code", "stdout", "verdict"),
    [
        ("passed", 0, "requirement:passed\n", "pass"),
        ("passed", 0, "", "operational_failure"),
        ("mismatch", 1, "requirement:mismatch\n", "fail"),
        ("mismatch", 1, "", "operational_failure"),
        ("mismatch", 124, "requirement:watchdog\n", "timeout"),
        ("mismatch", 124, "", "operational_failure"),
        ("client_error", 125, "", "operational_failure"),
    ],
)
def test_probe_verdict_requires_matching_exit_and_completion_evidence(
    benchmark_modules, status, code, stdout, verdict
):
    checkpoints, _, _, _ = benchmark_modules
    check = VerificationResult(status=status, returncode=code, stdout=stdout)
    assert checkpoints.targeted.probe_outcome(check) == verdict


def test_probe_cancellation_propagates_and_is_not_correction_feedback(
    benchmark_modules,
):
    checkpoints, _, sandbox, _ = benchmark_modules
    targeted = checkpoints.targeted
    with pytest.raises(Cancelled):
        targeted.probe_outcome(VerificationResult(status="cancelled"))
    outcomes = dict.fromkeys(targeted.CHECKS[CASE][1], "pass")
    outcomes[next(iter(outcomes))] = "timeout"
    with pytest.raises(sandbox.PilotFailure, match="confirmed verdicts"):
        targeted.feedback(CASE, "B", outcomes)


def test_scoring_uses_fresh_offline_bytes_per_probe(benchmark_modules, monkeypatch):
    checkpoints, _, sandbox, _ = benchmark_modules
    targeted = checkpoints.targeted
    workers = {}
    staged = {}
    raw = b"# original candidate"
    task = load_task(checkpoints.pilot.bench.CASES / CASE / "task.json")

    def provision(deadline, states, role, network):
        assert network is False
        worker = f"{role}-{len(states)}"
        states[worker] = {"role": role, "sandbox_id": WORKER_ID}
        return worker

    def stage(worker, deadline, files, overlay, evidence, *, sandbox_id):
        assert sandbox_id == WORKER_ID
        assert files == {"inventory.py": raw} and overlay == ""
        staged[worker] = files.copy()

    def verify(command, config, **kwargs):
        assert staged[config.sandbox]["inventory.py"] == raw
        staged[config.sandbox]["inventory.py"] = b"# changed during probe"
        if config.sandbox.startswith("verify-"):
            assert command == task.verification_commands[0]
            return VerificationResult(status="passed", returncode=0)
        return VerificationResult(
            status="passed", returncode=0, stdout="requirement:passed\n"
        )

    stop = Mock()
    monkeypatch.setattr(checkpoints.pilot, "provision", provision)
    monkeypatch.setattr(checkpoints.pilot, "stage", stage)
    monkeypatch.setattr(targeted, "verify", verify)
    monkeypatch.setattr(sandbox, "stop", stop)
    outcome = {}
    targeted.assess(CASE, task, "inventory.py", raw, workers, outcome)
    assert len(staged) == 1 + len(targeted.CHECKS[CASE][1])
    assert stop.call_args_list == [call(worker, workers) for worker in staged]
    assert outcome["independently_verified"] is False
    assert all(value == "pass" for value in outcome["requirements"].values())


@pytest.mark.parametrize(
    "field", ["WATCHDOG_SECONDS", "PROBE_SECONDS", "ASSESSMENT_SECONDS"]
)
def test_verification_fingerprint_includes_effective_timeouts(
    benchmark_modules, monkeypatch, field
):
    checkpoints, _, _, _ = benchmark_modules
    targeted = checkpoints.targeted
    task = load_task(checkpoints.pilot.bench.CASES / CASE / "task.json")
    original = targeted.verification_sha(CASE, task, True)
    command = task.verification_commands[0]
    changed = replace(
        task,
        verification_commands=(
            replace(command, timeout_seconds=command.timeout_seconds + 1),
        ),
    )
    assert targeted.verification_sha(CASE, changed, True) != original
    monkeypatch.setattr(targeted, field, getattr(targeted, field) + 1)
    assert targeted.verification_sha(CASE, task, True) != original


def test_targeted_missing_rescore_never_starts_an_agent(
    benchmark_modules, private_output, monkeypatch
):
    checkpoints, output, sandbox, _ = benchmark_modules
    start = Mock()
    monkeypatch.setattr(checkpoints.targeted, "correct", start)
    with (
        output.OutputDirectory(private_output) as records,
        pytest.raises(sandbox.PilotFailure, match="no saved collection"),
    ):
        checkpoints.targeted.run_arm(
            records,
            "missing.json",
            {"case": CASE, "arm": "B", "before": {}},
            None,
            b"",
            rescore=True,
        )
    start.assert_not_called()
    assert not list(private_output.iterdir())


@pytest.mark.parametrize(
    "reason", ["launch_error", "client_error", "budget_unavailable", "observer_error"]
)
def test_agent_operational_outcome_is_ineligible_for_recovery(
    benchmark_modules, reason
):
    checkpoints, _, sandbox, _ = benchmark_modules
    agent = SimpleNamespace(
        termination_reason=reason,
        protocol_complete=False,
        returncode=1,
        sandbox_stop="succeeded",
        cleanup_error=None,
        events=SimpleNamespace(
            session_id="test",
            protocol_error=None,
            invalid_records=0,
            agent_error=None,
            finish_reason=None,
        ),
    )
    with pytest.raises(sandbox.PilotFailure, match="ineligible"):
        checkpoints.pilot.require_agent(agent)


def test_saved_activity_reports_mentions_without_execution_or_exit_attribution(
    benchmark_modules,
):
    collector = importlib.import_module("collect_evidence")
    activity = {
        "extra_workspace_scripts": [],
        "activity": [
            {
                "status": "completed",
                "shell_exit": 7,
                "public_test_invocations": 2,
                "mentions_smoke": True,
                "tool": "shell",
                "script_destinations": [],
                "inline_python": False,
            },
        ],
    }
    summary = collector.summarize(
        "inventory.py", activity, {"first_direct_edit_s": None}
    )
    assert summary["public_test_command_mentions"] == 2
    assert summary["public_test_executions"] is None
    assert "public_test_shell_exit_codes" not in summary


def test_unstarted_checkpoint_thread_does_not_skip_client_cleanup(
    benchmark_modules, monkeypatch
):
    from subprocess import PIPE, Popen

    observer_module = importlib.import_module("checkpoint_observer")
    cancel = Event()
    observer = observer_module.CheckpointObserver(
        "synthetic-worker", "inventory.py", b"", cancel
    )
    process = Popen(
        (
            sys.executable,
            "-c",
            "import sys, time; sys.stdin.buffer.read(); time.sleep(20)",
        ),
        stdin=PIPE,
        stdout=PIPE,
        stderr=PIPE,
    )
    launch = Mock(return_value=process)
    unstarted_thread = Mock(ident=None)
    unstarted_thread.start.side_effect = RuntimeError("thread unavailable")
    unstarted_thread.is_alive.return_value = False
    monkeypatch.setattr(observer_module.subprocess, "Popen", launch)
    monkeypatch.setattr(observer_module, "Thread", Mock(return_value=unstarted_thread))
    try:
        with pytest.raises(OSError, match="thread failed to start"):
            observer.start(time.monotonic() + 10)
    finally:
        observer.close()
        if process.poll() is None:
            process.kill()
            process.wait()
    unstarted_thread.join.assert_not_called()
    assert observer.client_exit is not None
    assert all(
        stream.closed for stream in (process.stdin, process.stdout, process.stderr)
    )


@pytest.mark.parametrize("stage", ["credentials", "workload"])
def test_failed_preflight_precedes_provisioning_boot_or_policy_mutation(
    benchmark_modules, monkeypatch, stage
):
    _, _, sandbox, _ = benchmark_modules
    monkeypatch.setattr(sandbox, "enroll", Mock())
    workers = {}
    monkeypatch.setattr(sandbox, "check_daemon", Mock())
    monkeypatch.setattr(sandbox, "audit", Mock())
    monkeypatch.setattr(sandbox, "inventory_id", Mock(side_effect=[None, WORKER_ID]))
    monkeypatch.setattr(
        sandbox, "inspect_identity", Mock(return_value={"image_digest": sandbox.IMAGE})
    )
    stop = Mock()
    monkeypatch.setattr(sandbox, "stop", stop)
    client = Mock(return_value=b"")
    monkeypatch.setattr(sandbox, "sbx", client)
    unsafe = Mock(side_effect=PreflightError("synthetic missing security evidence"))
    monkeypatch.setattr(
        sandbox,
        "check_global_credentials",
        unsafe if stage == "credentials" else Mock(),
    )
    monkeypatch.setattr(
        sandbox, "checked_workload", unsafe if stage == "workload" else Mock()
    )
    with pytest.raises(PreflightError, match="security evidence"):
        sandbox.provision(time.monotonic() + 10, workers, "initial", True)
    commands = [entry.args[1] for entry in client.call_args_list]
    assert commands == ([] if stage == "credentials" else ["create"])
    assert stop.called == (stage == "workload")


def test_running_historical_worker_is_not_opened_for_recovery(
    benchmark_modules, monkeypatch
):
    _, _, sandbox, _ = benchmark_modules
    monkeypatch.setattr(sandbox, "check_daemon", Mock())
    monkeypatch.setattr(
        sandbox, "inspect_identity", Mock(return_value={"state": "running"})
    )
    inspect = Mock()
    monkeypatch.setattr(sandbox, "inspect_sandbox_report", inspect)
    with pytest.raises(sandbox.PilotFailure, match="must already be stopped"):
        sandbox.checked_workload(
            100, "recorded-work", {"sandbox_id": WORKER_ID}, stopped=True
        )
    inspect.assert_not_called()


def test_adaptive_historical_task_hash_is_checked_before_sandbox_access(
    benchmark_modules, monkeypatch
):
    _, _, sandbox, _ = benchmark_modules
    review = importlib.import_module("review_budget_stops")
    workload = Mock()
    monkeypatch.setattr(review, "checked_workload", workload)
    with pytest.raises(sandbox.PilotFailure, match="historical task differs"):
        review.review({"case": CASE, "task_sha256": "wrong"}, {})
    workload.assert_not_called()


def test_bounded_incomplete_reservation_cannot_be_treated_as_completion(
    benchmark_modules, private_output, monkeypatch
):
    _, output, sandbox, _ = benchmark_modules
    from contextlib import nullcontext

    comparison = importlib.import_module("run_comparison")
    monkeypatch.setattr(comparison, "PLAN", [(CASE, "A")])
    monkeypatch.setattr(
        comparison, "starting_conditions", Mock(return_value=(None, b"", b"", "", {}))
    )
    monkeypatch.setattr(comparison, "benchmark_lock", lambda *_: nullcontext())
    monkeypatch.setattr(comparison.signal, "signal", Mock())
    monkeypatch.setattr(
        sys, "argv", ["comparison", "--output-dir", str(private_output)]
    )
    execute = Mock()
    monkeypatch.setattr(comparison, "execute", execute)
    with output.OutputDirectory(private_output) as records:
        records.publish_json(f"{CASE}-A.reservation.json", {"status": "reserved"})
    with pytest.raises(sandbox.PilotFailure, match="incomplete reservation"):
        comparison.main()
    execute.assert_not_called()


@pytest.mark.parametrize(
    "scenario", ["valid", "missing_deny", "udp_only", "unexpected_allow"]
)
def test_offline_policy_requires_full_explicit_deny_and_only_known_kit_allow(
    benchmark_modules, monkeypatch, scenario
):
    _, _, sandbox, _ = benchmark_modules
    worker = "offline-verifier"
    scope = f"sandbox:{worker}"
    fallback = {
        "id": "default-deny-all",
        "decision": "deny",
        "status": "active",
        "scope": "global",
        "resource_type": "network",
        "resources": ["**"],
    }
    rules = [
        fallback,
        {
            "name": f"kit:{worker}",
            "decision": "allow",
            "status": "active",
            "scope": scope,
            "resource_type": "network",
            "editable": False,
            "provenance": {"created_via": "provisioned", "source": "sandboxes"},
            "id": "kit-provisioned",
            "resources": ["synthetic.example:443"],
        },
    ]
    if scenario != "missing_deny":
        rules.append(
            {
                **fallback,
                "id": "explicit-deny",
                "scope": scope,
                "actions": ["net:connect:udp"]
                if scenario == "udp_only"
                else ["net:connect:tcp", "net:connect:udp"],
            }
        )
    if scenario == "unexpected_allow":
        rules.append({**rules[1], "id": "unrelated", "editable": True})
    monkeypatch.setattr(
        sandbox, "sbx", Mock(return_value=json.dumps({"rules": rules}).encode())
    )
    if scenario == "valid":
        sandbox.audit(100, worker, (), offline_template=True)
    else:
        with pytest.raises(sandbox.PilotFailure):
            sandbox.audit(100, worker, (), offline_template=True)


def test_checkpoint_collection_is_published_before_initial_scoring(
    benchmark_modules, private_output, monkeypatch
):
    checkpoints, output, sandbox, _ = benchmark_modules
    lifecycle = importlib.import_module("benchmark_support.lifecycle")
    raw, collection = checkpoint_fixture(checkpoints)
    collection_name = f"{CASE}-B.json"
    assessment = f"{CASE}-B.assessment.json"

    def collect(case, row):
        row.update(collection)
        worker = row["agent_worker"]
        state = row["workers"][worker]
        state["expected_image"] = sandbox.IMAGE
        lifecycle.enroll(worker, state, phase="identified")

    monkeypatch.setattr(checkpoints, "experiment", collect)
    with output.OutputDirectory(private_output) as records:

        def interrupt_after_publication(case, task, prior, artifacts, row):
            assert records.read_json(collection_name)["status"] == "collected"
            assert artifacts == {checkpoints.digest(raw): raw}
            raise Cancelled

        monkeypatch.setattr(checkpoints, "score", interrupt_after_publication)
        with pytest.raises(Cancelled):
            checkpoints.run_case(records, CASE, 1, rescore=False)
        assert not records.exists(assessment)
        assert (
            records.read_json(collection_name)["artifacts"] == collection["artifacts"]
        )


def test_targeted_rescore_uses_saved_bytes_and_keeps_failed_attempt_separate(
    benchmark_modules, private_output, monkeypatch
):
    checkpoints, output, _, _ = benchmark_modules
    targeted = checkpoints.targeted
    task_path = checkpoints.pilot.bench.CASES / CASE / "task.json"
    task = load_task(task_path)
    raw = b"# synthetic candidate\r\n"
    expected = {
        "case": CASE,
        "arm": "B",
        "before": {},
        "task_sha256": checkpoints.digest(task_path.read_bytes()),
    }
    collection = {
        **expected,
        "agent_worker": "original-worker",
        "status": "collected",
        "lifecycle": CLEAN_RECEIPT,
        "workers": {
            "original-worker": {"sandbox_id": WORKER_ID, "final_state": "stopped"}
        },
        "artifact_recovery_eligible": True,
        "artifact_sha256": checkpoints.digest(raw),
        "artifact_base64": base64.b64encode(raw).decode("ascii"),
    }
    saved_name = "trial.collection.json"
    score = Mock(side_effect=OSError("synthetic verifier failure"))
    monkeypatch.setattr(targeted, "score", score)
    for action in ("correct", "recover", "preload"):
        monkeypatch.setattr(targeted, action, Mock(side_effect=AssertionError(action)))
    with output.OutputDirectory(private_output) as records:
        records.publish_json(saved_name, collection)
        original = records.read(saved_name)
        with pytest.raises(OSError):
            targeted.run_arm(records, "trial.json", expected, task, b"", rescore=True)
        assert records.read(saved_name) == original
        assert not records.exists("trial.json")
        assert list(private_output.glob("trial.failed-*.json"))
        assert score.call_args.args[3] == raw

        def finish_score(case, task, module, raw, row):
            row["workers"]["verifier"] = {
                "sandbox_id": OTHER_ID,
                "final_state": "stopped",
            }

        score.side_effect = finish_score
        targeted.run_arm(records, "trial.json", expected, task, b"", rescore=True)
        assert records.read(saved_name) == original
        assert records.read_json("trial.json")[
            "collection_sha256"
        ] == checkpoints.digest(original)


@pytest.mark.parametrize(
    ("exit_code", "read_artifact"), [(7, False), (7, True), (0, False)]
)
def test_checkpoint_reader_premature_exit_with_real_pipe(
    benchmark_modules, monkeypatch, exit_code, read_artifact
):
    from local_harness.events import RunEvents, ToolCall

    checkpoints, _, _, _ = benchmark_modules
    observer_module = importlib.import_module("checkpoint_observer")
    script = "import sys; print('R', flush=True); "
    if read_artifact:
        script += "sys.stdin.buffer.read(1); print('DYQ==', flush=True); "
    script += f"sys.exit({exit_code})"
    real_popen = subprocess.Popen
    monkeypatch.setattr(
        observer_module.subprocess,
        "Popen",
        lambda argv, **kwargs: real_popen((sys.executable, "-c", script), **kwargs),
    )
    observer = checkpoints.CheckpointObserver(
        "synthetic-worker", "inventory.py", b"", Event()
    )
    try:
        try:
            observer.start(time.monotonic() + 5)
        except ValueError:
            assert not read_artifact
        if read_artifact:
            events = RunEvents()
            events.tool_calls.append(ToolCall("write", "call_1", "completed"))
            observer.observe(events)
        assert observer._proc.wait(timeout=2) == exit_code
    finally:
        observer.close()
    assert observer.client_exit == exit_code
    assert observer.reader_eof is not None
    assert observer.error
    assert observer.shutdown_requested and not observer.shutdown_acknowledged
    assert list(observer.artifacts.values()) == ([b"a"] if read_artifact else [])


@pytest.mark.parametrize("exit_code", [0, 7])
def test_checkpoint_reader_checks_exit_after_shutdown_acknowledgement(
    benchmark_modules, monkeypatch, exit_code
):
    checkpoints, _, _, _ = benchmark_modules
    observer_module = importlib.import_module("checkpoint_observer")
    real_popen = subprocess.Popen
    script = (
        "import sys; print('R', flush=True); sys.stdin.buffer.read(); "
        f"print('Q', flush=True); sys.exit({exit_code})"
    )
    monkeypatch.setattr(
        observer_module.subprocess,
        "Popen",
        lambda argv, **kwargs: real_popen((sys.executable, "-c", script), **kwargs),
    )
    observer = checkpoints.CheckpointObserver(
        "synthetic-worker", "inventory.py", b"", Event()
    )
    try:
        observer.start(time.monotonic() + 5)
    finally:
        observer.close()
    assert (observer.error is None) == (exit_code == 0)
    assert observer.shutdown_requested and observer.shutdown_acknowledged
    assert observer.client_exit == exit_code and observer.reader_eof is not None


@pytest.mark.parametrize(
    ("key", "value"),
    [
        ("client_exit", 7),
        ("shutdown_acknowledged", False),
        ("shutdown_requested", None),
        ("reader_eof_monotonic_seconds", None),
        ("incomplete", 1),
    ],
)
def test_checkpoint_resume_requires_clean_reader_lifecycle(
    benchmark_modules, private_output, monkeypatch, key, value
):
    checkpoints, output, sandbox, _ = benchmark_modules
    _, collection = checkpoint_fixture(checkpoints)
    collection["collection"][key] = value
    score = Mock()
    monkeypatch.setattr(checkpoints, "score", score)
    with output.OutputDirectory(private_output) as records:
        name = f"{CASE}-B.json"
        records.publish_json(name, collection)
        original = records.read(name)
        with pytest.raises(sandbox.PilotFailure, match="eligible agent"):
            checkpoints.run_case(records, CASE, 1, rescore=True)
        assert records.read(name) == original
        assert not records.exists(f"{CASE}-B.assessment.json")
    score.assert_not_called()


def recovery_clock(sandbox, monkeypatch):
    clock = SimpleNamespace(now=0.0, sleeps=[])

    def sleep(seconds):
        clock.sleeps.append(seconds)
        clock.now += seconds

    fake_time = SimpleNamespace(
        monotonic=lambda: clock.now, sleep=sleep, time=time.time
    )
    monkeypatch.setattr(sandbox, "time", fake_time)
    monkeypatch.setattr(
        importlib.import_module("local_harness.process"), "time", fake_time
    )
    return clock


@pytest.mark.parametrize("bad_inventory", [b"[7]", b"[{}]", b"{}", b"[[[]]]"])
def test_persistent_malformed_inventory_expires_reconciliation(
    benchmark_modules, monkeypatch, bad_inventory
):
    _, _, sandbox, _ = benchmark_modules
    monkeypatch.setattr(sandbox, "enroll", Mock())
    clock = recovery_clock(sandbox, monkeypatch)
    replies = iter([b"[]", b""])
    client = Mock(side_effect=lambda *args, **kwargs: next(replies, bad_inventory))
    monkeypatch.setattr(sandbox, "sbx", client)
    monkeypatch.setattr(sandbox, "check_daemon", Mock())
    monkeypatch.setattr(sandbox, "audit", Mock())
    monkeypatch.setattr(sandbox, "check_global_credentials", Mock())
    stop = Mock()
    monkeypatch.setattr(sandbox, "stop", stop)
    workers = {}
    with pytest.raises(PreflightError, match="sandbox inventory"):
        sandbox.provision(10, workers, "initial", True)
    state = next(iter(workers.values()))
    assert state["creation_unconfirmed"] == "DeadlineExpired"
    assert "sandbox_id" not in state
    assert clock.now == 5
    assert len(clock.sleeps) > 2
    assert all(0 < delay <= 0.1 for delay in clock.sleeps)
    assert {entry.args[0] for entry in client.call_args_list[3:]} == {5}
    stop.assert_not_called()


@pytest.mark.parametrize("scenario", ["matching", "unexpected_image", "replaced"])
def test_baseline_reconciles_only_its_pinned_image_after_malformed_inventory(
    benchmark_modules, monkeypatch, scenario
):
    _, _, sandbox, _ = benchmark_modules
    monkeypatch.setattr(sandbox, "enroll", Mock())
    baseline = load_benchmark_script("ornith-2026-12-01", "run_round.py")
    clock = recovery_clock(sandbox, monkeypatch)
    worker = "baseline-worker"
    inventory = json.dumps([{"name": worker, "id": WORKER_ID}]).encode()
    later_inventory = (
        json.dumps([{"name": worker, "id": OTHER_ID}]).encode()
        if scenario == "replaced"
        else inventory
    )
    report = json.dumps(
        {
            "id": WORKER_ID,
            "name": worker,
            "state": "running",
            "sessions": 0,
            "created_at": datetime.now().astimezone().isoformat(),
            "created_version": sandbox.VERSION,
            "daemon_version": sandbox.VERSION,
            "image_digest": sandbox.IMAGE
            if scenario == "unexpected_image"
            else baseline.IMAGE,
        }
    ).encode()
    client = Mock(
        side_effect=[
            b"[]",
            b"",
            b"not-json",
            b"[{}]",
            inventory,
            b"{}",
            later_inventory,
            later_inventory,
            report,
        ]
    )
    monkeypatch.setattr(sandbox, "sbx", client)
    monkeypatch.setattr(baseline, "sbx", client)
    monkeypatch.setattr(baseline, "check_daemon", Mock())
    monkeypatch.setattr(baseline, "audit_policy", Mock())
    monkeypatch.setattr(baseline, "check_global_credentials", Mock())
    monkeypatch.setattr(sandbox, "check_daemon", Mock())
    stop = Mock()
    monkeypatch.setattr(sandbox, "stop", stop)
    workers = {}
    with pytest.raises(PreflightError, match="sandbox inventory"):
        baseline.create_worker(worker, workers, 10)
    assert baseline.IMAGE != sandbox.IMAGE
    assert clock.now == pytest.approx(0.2)
    assert {entry.args[0] for entry in client.call_args_list[3:]} == {5}
    if scenario == "matching":
        assert workers[worker]["sandbox_id"] == WORKER_ID
        assert workers[worker]["created"] is True
        stop.assert_called_once_with(worker, workers)
    else:
        assert "sandbox_id" not in workers[worker]
        reason = "identity changed" if scenario == "replaced" else "reservation"
        assert reason in workers[worker]["creation_unconfirmed"]
        stop.assert_not_called()


def test_unexpected_post_create_parse_exception_recovers_matching_id(
    benchmark_modules, monkeypatch
):
    _, _, sandbox, _ = benchmark_modules
    monkeypatch.setattr(sandbox, "enroll", Mock())
    monkeypatch.setattr(sandbox, "check_daemon", Mock())
    monkeypatch.setattr(sandbox, "audit", Mock())
    monkeypatch.setattr(sandbox, "check_global_credentials", Mock())
    inventory = Mock(side_effect=[None, TypeError("parse exception"), WORKER_ID])
    monkeypatch.setattr(sandbox, "inventory_id", inventory)
    monkeypatch.setattr(sandbox, "sbx", Mock(return_value=b""))
    monkeypatch.setattr(
        sandbox,
        "inspect_identity",
        Mock(
            return_value={
                "created_at": datetime.now().astimezone().isoformat(),
                "created_version": sandbox.VERSION,
                "image_digest": sandbox.IMAGE,
            }
        ),
    )
    stop = Mock()
    monkeypatch.setattr(sandbox, "stop", stop)
    workers = {}
    with pytest.raises(TypeError, match="parse exception"):
        sandbox.provision(time.monotonic() + 10, workers, "initial", True)
    worker, state = next(iter(workers.items()))
    assert state["sandbox_id"] == WORKER_ID
    stop.assert_called_once_with(worker, workers)


@pytest.mark.parametrize("role", ["wire-probe", "nothink"])
def test_no_thinking_records_provisioning_failure_before_agent_execution(
    benchmark_modules, private_output, monkeypatch, role
):
    _, output, sandbox, _ = benchmark_modules
    experiment = load_benchmark_script("ornith-no-thinking", "run_experiment.py")
    recovery_clock(sandbox, monkeypatch)
    monkeypatch.setattr(sandbox, "check_daemon", Mock())
    monkeypatch.setattr(sandbox, "audit", Mock())
    monkeypatch.setattr(sandbox, "check_global_credentials", Mock())

    def sbx(deadline, command, *args, **kwargs):
        if command == "create":
            raise OSError("create response lost")
        return b"[]" if deadline != 5 else b"{}"

    monkeypatch.setattr(sandbox, "sbx", sbx)
    stop, guest, run_case = Mock(), Mock(), Mock()
    monkeypatch.setattr(sandbox, "stop", stop)
    monkeypatch.setattr(experiment.pilot, "guest", guest)
    monkeypatch.setattr(experiment.pilot.bench, "run_case", run_case)
    with output.OutputDirectory(private_output) as records:
        with pytest.raises(OSError, match="create response lost"):
            if role == "wire-probe":
                experiment.probe(records)
            else:
                experiment.run("calculator", "calculator.py", records)
        name = "wire-probe.json" if role == "wire-probe" else "calculator.meta.json"
        diagnostic = records.read_json(name)
    worker = diagnostic["worker"]
    assert worker.startswith(f"orn-adapt-{role}-")
    assert list(diagnostic["workers"]) == [worker]
    state = diagnostic["workers"][worker]
    assert state["creation_unconfirmed"] == "DeadlineExpired"
    assert "sandbox_id" not in state
    assert diagnostic["operator_error"] == "create response lost"
    assert diagnostic["cleanup_failed"] is True
    assert sorted(path.name for path in private_output.iterdir()) == [name]
    stop.assert_not_called()
    guest.assert_not_called()
    run_case.assert_not_called()


@pytest.mark.parametrize("resumed", [False, True])
@pytest.mark.parametrize(
    "cleanup", ["failure", "creation", "unresolved", "missing", "confirmed"]
)
def test_adaptive_entry_point_requires_confirmed_cleanup(
    benchmark_modules, private_output, monkeypatch, resumed, cleanup
):
    checkpoints, output, sandbox, _ = benchmark_modules
    pilot = checkpoints.pilot
    good = {
        "status": "passed",
        "final_functional_acceptance": True,
        "lifecycle": CLEAN_RECEIPT,
        "workers": {
            "calculator-worker": {"sandbox_id": WORKER_ID, "final_state": "stopped"}
        },
    }
    first = json.loads(json.dumps(good))
    state = first["workers"]["calculator-worker"]
    if cleanup == "failure":
        first["cleanup_failed"] = True
    elif cleanup == "creation":
        state["creation_unconfirmed"] = "inventory unresolved"
    elif cleanup == "unresolved":
        state["cleanup_unresolved"] = True
    elif cleanup == "missing":
        state.pop("final_state")

    def run_arm(case, arm, records):
        result = first if arm == "A" else good
        records.publish_json(f"{case}-{arm}.json", result)
        return result

    run = Mock(side_effect=run_arm)
    monkeypatch.setattr(pilot, "run_arm", run)
    monkeypatch.setattr(pilot, "benchmark_lock", lambda *_: nullcontext())
    monkeypatch.setattr(pilot.signal, "signal", Mock())
    monkeypatch.setattr(
        sys,
        "argv",
        ["adaptive", "--phase", "regression", "--output-dir", str(private_output)],
    )
    if resumed:
        with output.OutputDirectory(private_output) as records:
            records.publish_json("calculator-A.json", first)
    if cleanup == "confirmed":
        pilot.main()
    else:
        with pytest.raises(sandbox.PilotFailure, match="cleanup unresolved"):
            pilot.main()
    assert json.loads((private_output / "calculator-A.json").read_text()) == first
    assert [entry.args[1] for entry in run.call_args_list] == (
        ([] if resumed else ["A"]) + (["B", "C"] if cleanup == "confirmed" else [])
    )


@pytest.mark.parametrize(
    ("cleanup", "saved_arm"),
    [
        ("failure", False),
        ("creation", False),
        ("missing_worker", False),
        ("missing_result_cleanup", False),
        ("confirmed", False),
        ("failure", True),
        ("null_result", True),
        ("confirmed", True),
    ],
)
def test_lightweight_remaining_requires_pilot_and_prior_arm_cleanup(
    benchmark_modules, private_output, monkeypatch, cleanup, saved_arm
):
    lightweight = load_benchmark_script("ornith-lightweight", "run_round.py")
    monkeypatch.setattr(lightweight, "OUT", private_output)
    monkeypatch.setattr(
        lightweight,
        "PLAN",
        (lightweight.PILOT, ("calculator", "A"), ("calculator", "D")),
    )
    monkeypatch.setattr(
        sys, "argv", ["lightweight", "remaining", "--output-dir", str(private_output)]
    )
    run = Mock()
    monkeypatch.setattr(lightweight, "run", run)

    def save(arm, cleanup):
        worker = f"orn-light-calculator-{arm.lower()}"
        result = {
            "final_success": True,
            "setup": CLEAN_CLIENT,
            "attempts": [],
            "cleanup": {"status": "succeeded"},
            "sandbox": worker,
            "sandbox_id": WORKER_ID,
        }
        state = {"sandbox_id": WORKER_ID, "final_state": "stopped"}
        meta = {
            "workers": {worker: state},
            "final_sandbox_state": "stopped",
            "lifecycle": CLEAN_RECEIPT,
        }
        if cleanup == "failure":
            result["cleanup"]["status"] = "failed"
        elif cleanup == "creation":
            state["creation_unconfirmed"] = "inventory unresolved"
        elif cleanup == "missing_worker":
            meta.pop("workers")
        elif cleanup == "missing_result_cleanup":
            result.pop("cleanup")
        (private_output / f"calculator-{arm}.json").write_text(
            json.dumps(None if cleanup == "null_result" else result)
        )
        (private_output / f"calculator-{arm}.meta.json").write_text(json.dumps(meta))

    save("C", "confirmed" if saved_arm else cleanup)
    for path in private_output.iterdir():
        path.chmod(0o600)
    if saved_arm:
        save("A", cleanup)
        for path in private_output.iterdir():
            path.chmod(0o600)
    if cleanup == "confirmed":
        lightweight.main()
        assert run.call_args_list == (
            ([] if saved_arm else [call("calculator", "A", run.call_args.args[-1])])
            + [call("calculator", "D", run.call_args.args[-1])]
        )
    else:
        with pytest.raises(SystemExit) as exc:
            lightweight.main()
        assert exc.value.code == 2
        run.assert_not_called()
    assert json.loads((private_output / "calculator-C.json").read_text())[
        "final_success"
    ]


@pytest.mark.parametrize("primary", [Cancelled, OSError("execution failed"), None])
def test_adaptive_cleanup_preserves_outcome_and_attempts_all_workers(
    benchmark_modules, private_output, monkeypatch, primary
):
    checkpoints, output, sandbox, _ = benchmark_modules
    pilot = checkpoints.pilot

    def run_session(deadline, data, *args, **kwargs):
        data["workers"].update(
            {
                "first-worker": {"created": True, "sandbox_id": WORKER_ID},
                "other-worker": {"created": True, "sandbox_id": OTHER_ID},
            }
        )
        if primary:
            raise primary
        return None, "passed"

    def stop(worker, workers):
        if worker == "first-worker":
            raise PreflightError("identity could not be verified")
        workers[worker]["final_state"] = "stopped"

    stop = Mock(side_effect=stop)
    monkeypatch.setattr(pilot, "run_session", run_session)
    monkeypatch.setattr(sandbox, "stop", stop)
    with output.OutputDirectory(private_output) as records:
        with pytest.raises(
            sandbox.PilotFailure, match="unresolved benchmark operation"
        ):
            pilot.run_arm(CASE, "A", records)
        result = records.read_json(f"{CASE}-A.json")
    assert result["status"] == (
        "cancelled"
        if primary is Cancelled
        else "operational_failure"
        if primary
        else "passed"
    )
    if isinstance(primary, OSError):
        assert result["error"] == "execution failed"
    assert result["cleanup_failed"] is True
    assert result["workers"]["first-worker"]["cleanup_errors"] == [
        "identity could not be verified"
    ]
    assert result["workers"]["other-worker"]["final_state"] == "stopped"
    assert [entry.args[0] for entry in stop.call_args_list] == [
        "first-worker",
        "other-worker",
    ]


@pytest.mark.parametrize("spelling", ["/", "//", "///", "//.", "/private/.."])
def test_output_refuses_root_spellings(benchmark_modules, spelling):
    _, output, _, _ = benchmark_modules
    with (
        pytest.raises(ValueError, match="explicit private"),
        output.OutputDirectory(Path(spelling)),
    ):
        pytest.fail("accepted a filesystem root")


def test_double_slash_cannot_bypass_output_privacy(benchmark_modules, private_output):
    _, output, _, _ = benchmark_modules
    nested = Path("/" + str(private_output))
    with output.OutputDirectory(nested):
        pass
    private_output.chmod(0o755)
    with pytest.raises(ValueError, match="private"), output.OutputDirectory(nested):
        pytest.fail("accepted a public directory")


@pytest.mark.parametrize(
    "setting", ["WATCHDOG_SECONDS", "PROBE_SECONDS", "ASSESSMENT_SECONDS"]
)
def test_bounded_resume_rejects_changed_effective_verification_settings(
    benchmark_modules, private_output, monkeypatch, setting
):
    from contextlib import nullcontext

    _, output, sandbox, _ = benchmark_modules
    comparison = importlib.import_module("run_comparison")
    _, _, _, _, conditions = comparison.starting_conditions(CASE, "A")
    name = f"{CASE}-A.json"
    with output.OutputDirectory(private_output) as records:
        records.publish_json(
            name,
            {
                "case": CASE,
                "arm": "A",
                "order": 1,
                "status": "scored",
                "lifecycle": CLEAN_RECEIPT,
                "workers": {
                    "benchmark-worker": {
                        "sandbox_id": WORKER_ID,
                        "final_state": "stopped",
                    }
                },
                **conditions,
            },
        )
        original = records.read(name)
    monkeypatch.setattr(comparison, "PLAN", [(CASE, "A")])
    monkeypatch.setattr(comparison, "benchmark_lock", lambda *_: nullcontext())
    monkeypatch.setattr(comparison.signal, "signal", Mock())
    monkeypatch.setattr(
        sys, "argv", ["comparison", "--output-dir", str(private_output)]
    )
    execute = Mock()
    monkeypatch.setattr(comparison, "execute", execute)
    comparison.main()
    monkeypatch.setattr(
        comparison.targeted, setting, getattr(comparison.targeted, setting) + 1
    )
    with pytest.raises(sandbox.PilotFailure, match="incomplete or mismatched"):
        comparison.main()
    execute.assert_not_called()
    assert (private_output / name).read_bytes() == original


@pytest.mark.parametrize(
    ("setup", "body", "expected"),
    [
        ("raise TimeoutError('setup')", "", "operational_failure"),
        (
            "def candidate(): raise TimeoutError('candidate')",
            "candidate()",
            "operational_failure",
        ),
        ("import time", "time.sleep(5)", "timeout"),
        ("", "assert False", "fail"),
        ("", "pass", "pass"),
    ],
)
def test_requirement_watchdog_uses_real_wrapper(
    benchmark_modules, setup, body, expected
):
    checkpoints, _, _, _ = benchmark_modules
    targeted = checkpoints.targeted
    proc = subprocess.run(
        [sys.executable, "-I", "-B", "-c", targeted.PROBE_WRAPPER, "1", setup, body],
        capture_output=True,
        text=True,
        timeout=4,
        check=False,
    )
    check = VerificationResult(
        status="passed" if proc.returncode == 0 else "mismatch",
        returncode=proc.returncode,
        stdout=proc.stdout,
        stderr=proc.stderr,
    )
    assert targeted.probe_outcome(check) == expected
    if expected == "operational_failure":
        assert (
            "TimeoutError" in proc.stderr and "requirement:watchdog" not in proc.stdout
        )
    if expected == "timeout":
        assert proc.returncode == 124 and proc.stdout == "requirement:watchdog\n"


@pytest.mark.parametrize(
    ("result", "late_cancel", "expected"),
    [
        (
            VerificationResult(
                status="cancelled", cleanup_error="verification cleanup"
            ),
            False,
            "cancelled",
        ),
        (VerificationResult(status="timeout"), False, "operational_failure"),
        (
            VerificationResult(status="passed", stdout_truncated=True),
            False,
            "operational_failure",
        ),
        (
            VerificationResult(
                status="passed",
                stdout='{"session_id":"recorded-session","metadata_query_capped":true}',
            ),
            False,
            "operational_failure",
        ),
        (
            VerificationResult(
                status="passed",
                stdout='{"session_id":"recorded-session","metadata_query_capped":false}',
            ),
            True,
            "cancelled",
        ),
    ],
)
def test_saved_session_failure_is_published_without_scoring(
    benchmark_modules, private_output, monkeypatch, result, late_cancel, expected
):
    checkpoints, output, sandbox, _ = benchmark_modules
    saved = importlib.import_module("inspect_saved")
    _, collection = checkpoint_fixture(checkpoints)
    worker = "orn-adapt-checkpoint-agent-" + "0" * 32
    state = collection["workers"].pop("recorded")
    state["sandbox_id"] = WORKER_ID
    collection.update(agent_worker=worker, workers={worker: state})
    monkeypatch.setattr(checkpoints.pilot, "checked_workload", Mock())
    cancel = Event()
    monkeypatch.setattr(checkpoints.pilot, "CANCEL", cancel)

    def guest(*args, **kwargs):
        assert kwargs["sandbox_id"] == WORKER_ID
        return result

    def stop(worker, workers):
        if late_cancel:
            cancel.set()
            workers[worker]["final_state"] = "stopped"
        else:
            raise PreflightError("outer cleanup identity failure")

    monkeypatch.setattr(checkpoints.pilot, "guest", guest)
    monkeypatch.setattr(sandbox, "stop", stop)
    name = "saved-session.json"
    with output.OutputDirectory(private_output) as records:
        with pytest.raises(
            Cancelled if expected == "cancelled" else sandbox.PilotFailure
        ):
            checkpoints.targeted.record(records, name, {}, saved.inspect, collection)
        evidence = records.read_json(name)
    assert evidence["status"] == expected
    assert evidence["inspection"]["status"] == result.status
    assert evidence["inspection"]["cleanup_error"] == result.cleanup_error
    if not late_cancel:
        assert evidence["cleanup_failed"]
        assert evidence["workers"][worker]["cleanup_errors"] == [
            "outer cleanup identity failure"
        ]


@pytest.mark.parametrize("missing", [True, False])
@pytest.mark.parametrize(
    "entry", ["execution_resume", "historical_recovery", "saved_session"]
)
def test_recovery_entry_points_refuse_missing_or_replaced_sandbox(
    benchmark_modules, private_output, monkeypatch, missing, entry
):
    checkpoints, output, sandbox, _ = benchmark_modules
    execution = importlib.import_module("pilot")
    worker = "orn-adapt-checkpoint-agent-" + "0" * 32
    worker_id = None if missing else WORKER_ID
    inventory = Mock(return_value=OTHER_ID)
    client = Mock()
    monkeypatch.setattr(sandbox, "inventory_id", inventory)
    monkeypatch.setattr(sandbox, "check_daemon", Mock())
    monkeypatch.setattr(sandbox, "sbx", client)
    guest = Mock()
    monkeypatch.setattr(execution, "collect", guest)
    monkeypatch.setattr(checkpoints.pilot, "guest", guest)
    task_path = checkpoints.pilot.bench.CASES / CASE / "task.json"
    result = {
        "sandbox": worker,
        "sandbox_id": worker_id,
        "task_sha256": checkpoints.digest(task_path.read_bytes()),
        "setup": CLEAN_CLIENT,
        "cleanup": {"status": "succeeded"},
        "attempts": [
            {
                "agent": {**CLEAN_CLIENT, "events": {"session_id": "recorded-session"}},
                "verification": [],
            }
        ],
    }
    with pytest.raises(sandbox.PilotFailure, match="identity|lifecycle evidence"):
        if entry == "execution_resume":
            execution.collect_pilot(f"{CASE}-A", "csv", result, None)
        elif entry == "historical_recovery":
            history = importlib.import_module("historical")
            monkeypatch.setattr(history, "collect", guest)
            with output.OutputDirectory(private_output) as source:
                source.publish_json("recorded.json", result)
                source.publish_json(
                    "recorded.meta.json",
                    {
                        "lifecycle": CLEAN_RECEIPT,
                        "workers": {
                            worker: {
                                "sandbox_id": worker_id,
                                "final_state": "stopped",
                                "expected_image": sandbox.IMAGE,
                            }
                        },
                    },
                )
                history.analyze(source, "recorded", CASE, None)
        else:
            _, collection = checkpoint_fixture(checkpoints)
            state = collection["workers"].pop("recorded")
            state["sandbox_id"] = worker_id
            collection.update(agent_worker=worker, workers={worker: state})
            importlib.import_module("inspect_saved").inspect(
                collection, {"workers": {}}
            )
    guest.assert_not_called()
    client.assert_not_called()
    if missing:
        inventory.assert_not_called()


def test_premature_checkpoint_exit_publishes_diagnostic_samples_only(
    benchmark_modules, private_output, monkeypatch
):
    from local_harness.events import RunEvents, ToolCall
    from local_harness.runner import RunResult

    checkpoints, output, sandbox, _ = benchmark_modules
    observer_module = importlib.import_module("checkpoint_observer")
    pilot = checkpoints.pilot
    case = pilot.bench.CASES / CASE / "task.json"
    baseline, _ = checkpoints.load_baseline(CASE, case)
    ready = b"R" + base64.b64encode(baseline) + b"\n"
    real_popen = subprocess.Popen
    script = (
        "import sys; sys.stdout.buffer.write(bytes.fromhex(sys.argv[1])); "
        "sys.stdout.flush(); sys.stdin.buffer.read(1); "
        "print('DYQ==', flush=True); sys.exit(7)"
    )

    def provision(deadline, workers, role, network):
        lifecycle = importlib.import_module("benchmark_support.lifecycle")
        workers["owned-worker"] = {
            "role": role,
            "sandbox_id": WORKER_ID,
            "expected_image": sandbox.IMAGE,
        }
        lifecycle.enroll("owned-worker", workers["owned-worker"], phase="create")
        return "owned-worker"

    def run(prompt, config, *, execution_deadline, cancel, session_observer):
        session_observer.start(execution_deadline)
        events = RunEvents(session_id="a-session", finish_reason="stop")
        events.tool_calls.append(ToolCall("write", "call_1", "completed"))
        session_observer.observe(events)
        assert session_observer._proc.wait(timeout=2) == 7
        return RunResult(
            events=events,
            termination_reason="completed",
            returncode=0,
            protocol_complete=True,
        )

    monkeypatch.setattr(pilot, "provision", provision)
    monkeypatch.setattr(pilot, "stage", Mock())
    monkeypatch.setattr(pilot, "cmd", Mock(return_value="synthetic"))
    monkeypatch.setattr(checkpoints.targeted, "preload", Mock())
    monkeypatch.setattr(checkpoints, "run", run)
    monkeypatch.setattr(
        sandbox,
        "stop",
        lambda worker, workers: workers[worker].update(final_state="stopped"),
    )
    monkeypatch.setattr(
        observer_module.subprocess,
        "Popen",
        lambda argv, **kwargs: real_popen(
            (sys.executable, "-c", script, ready.hex()), **kwargs
        ),
    )
    recover = Mock()
    monkeypatch.setattr(checkpoints.targeted, "recover", recover)
    with output.OutputDirectory(private_output) as records:
        with pytest.raises(sandbox.PilotFailure, match="checkpoint reader incomplete"):
            checkpoints.run_case(records, CASE, 1, rescore=False)
        row = records.read_json(f"{CASE}-B.json")
        assert not records.exists(f"{CASE}-B.assessment.json")
    assert row["status"] == "operational_failure"
    assert row["collection"]["client_exit"] == 7
    assert row["collection"]["error"]
    assert row["artifacts"] == {
        checkpoints.digest(b"a"): checkpoints.encode_artifact(b"a")
    }
    recover.assert_not_called()


@pytest.mark.parametrize(
    ("field", "conflict"),
    [
        ("id", OTHER_ID),
        ("name", "different-worker"),
        ("image_digest", "sha256:" + "a" * 64),
    ],
)
def test_conflicting_serialized_inspect_cannot_authorize_reconciliation_stop(
    benchmark_modules, monkeypatch, field, conflict
):
    _, _, sandbox, _ = benchmark_modules
    lifecycle = importlib.import_module("benchmark_support.lifecycle")
    worker = "ambiguous-create"
    report = {
        "id": WORKER_ID,
        "name": worker,
        "image_digest": sandbox.IMAGE,
        "state": "running",
        "sessions": 0,
        "created_at": datetime.now().astimezone().isoformat(),
        "created_version": sandbox.VERSION,
        "daemon_version": sandbox.VERSION,
    }
    # The final occurrence is the expected value. A permissive parser would authorize stop.
    conflicting = (
        "{"
        + json.dumps(field)
        + ":"
        + json.dumps(conflict)
        + ","
        + json.dumps(report)[1:]
    ).encode()
    client = Mock(return_value=conflicting)
    monkeypatch.setattr(sandbox, "check_daemon", Mock())
    monkeypatch.setattr(
        sandbox, "inventory_id", Mock(side_effect=[None, WORKER_ID, WORKER_ID])
    )
    monkeypatch.setattr(sandbox, "sbx", client)
    workers = {}
    with (
        pytest.raises(Cancelled),
        lifecycle.operation("synthetic create"),
        sandbox.track_creation(
            time.monotonic() + 10, worker, workers, {}, expected_image=sandbox.IMAGE
        ),
    ):
        raise Cancelled
    assert "malformed" in workers[worker]["creation_unconfirmed"]
    assert "sandbox_id" not in workers[worker]
    assert [item.args[1] for item in client.call_args_list] == ["inspect"]


def test_nested_conflicting_policy_evidence_is_rejected(benchmark_modules, monkeypatch):
    _, _, sandbox, _ = benchmark_modules
    policy = b'{"rules":[{"id":"default-deny-all","decision":"allow","decision":"deny","status":"active","resources":["**"],"scope":"global","resource_type":"network"}]}'
    monkeypatch.setattr(sandbox, "sbx", Mock(return_value=policy))
    with pytest.raises(ValueError, match="duplicate JSON object key"):
        sandbox.audit(100, None, ())


@pytest.mark.parametrize("entry", ["adaptive", "bounded"])
@pytest.mark.parametrize("reap_failed", [True, False])
def test_fresh_entry_point_blocks_on_client_reap_failure(
    benchmark_modules, private_output, monkeypatch, entry, reap_failed
):
    from local_harness.events import RunEvents
    from local_harness.runner import RunResult

    checkpoints, output, sandbox, _ = benchmark_modules
    lifecycle = importlib.import_module("benchmark_support.lifecycle")
    pilot = checkpoints.pilot
    comparison = importlib.import_module("run_comparison")
    used = []

    def provision(deadline, workers, role, network):
        lifecycle.require_continuation()
        worker = f"synthetic-{len(used)}"
        used.append((role, worker))
        state = workers[worker] = {
            "sandbox_id": f"c552b500-78cc-429a-8ee8-{len(used):012x}",
            "expected_image": sandbox.IMAGE,
        }
        lifecycle.enroll(worker, state, phase="create")
        return worker

    monkeypatch.setattr(pilot, "provision", provision)
    monkeypatch.setattr(pilot, "stage", Mock())
    monkeypatch.setattr(pilot, "checked_workload", Mock())

    def sandbox_evidence(deadline, command, *args, **kwargs):
        active = lifecycle.ACTIVE.get()
        if command == "ls":
            evidence = [
                {"name": worker, "id": state["sandbox_id"]}
                for worker, state in active.workers.items()
            ]
        else:
            assert command == "inspect"
            worker = args[0]
            evidence = identity_report(
                sandbox, worker, id=active.workers[worker]["sandbox_id"]
            )
        return json.dumps(evidence).encode()

    monkeypatch.setattr(sandbox, "check_daemon", Mock())
    monkeypatch.setattr(sandbox, "sbx", sandbox_evidence)
    monkeypatch.setattr(
        pilot,
        "cmd",
        lambda deadline, *argv, **kw: {
            ("ollama", "ps"): "ornith-1.5:9b 49152",
            ("ollama", "list"): "NAME ID\nornith-1.5:9b e5df7dcdd8a2",
            ("ollama", "--version"): "synthetic",
        }.get(argv, '{"done":true}'),
    )
    monkeypatch.setattr(pilot, "candidate", Mock(return_value=b"candidate"))
    monkeypatch.setattr(
        pilot,
        "verify",
        Mock(return_value=VerificationResult(status="passed", returncode=0)),
    )
    monkeypatch.setattr(comparison.targeted, "preload", Mock())

    def recover(worker, deadline, module, evidence, **kwargs):
        evidence.update(CLEAN_CLIENT)
        return b"candidate"

    monkeypatch.setattr(comparison.targeted, "recover", recover)
    monkeypatch.setattr(
        comparison.targeted,
        "assess",
        lambda *args, **kwargs: args[-1].update(
            canonical="passed",
            requirements=dict.fromkeys(comparison.targeted.CHECKS[CASE][1], "pass"),
        ),
    )
    agent = RunResult(
        termination_reason="completed",
        protocol_complete=True,
        returncode=0,
        events=RunEvents(session_id="test-session", finish_reason="stop"),
        cleanup_error="client reap failed" if reap_failed else None,
    )
    module = pilot if entry == "adaptive" else comparison
    model_run = Mock(return_value=agent)
    monkeypatch.setattr(module, "run", model_run)
    if entry == "adaptive":
        monkeypatch.setattr(pilot, "PLAN", {"calculator": pilot.PLAN["calculator"]})
        key = "calculator-A.json"
    else:
        monkeypatch.setattr(comparison, "PLAN", [(CASE, "A"), (CASE, "B")])
        key = f"{CASE}-A.json"
    monkeypatch.setattr(module.signal, "signal", Mock())
    monkeypatch.setattr(sys, "argv", [entry, "--output-dir", str(private_output)])

    if reap_failed:
        with pytest.raises(
            sandbox.PilotFailure, match="cleanup|ineligible agent|unresolved"
        ):
            module.main()
        record = json.loads((private_output / key).read_bytes())
        assert record["workers"][used[0][1]]["final_state"] == "stopped"
        assert any(
            "client reap failed" in issue for issue in record["lifecycle"]["issues"]
        )
        assert not sandbox.cleanup_confirmed(record)
        assert len(used) == model_run.call_count == 1
        with pytest.raises(
            sandbox.PilotFailure, match="unresolved benchmark operation"
        ):
            module.main()
        assert len(used) == model_run.call_count == 1
    else:
        module.main()
        count = 3 if entry == "adaptive" else 2
        assert model_run.call_count == count
        module.main()
        assert model_run.call_count == count
        with output.OutputDirectory(private_output) as records:
            assert sandbox.cleanup_confirmed(records.read_json(key))


def test_execution_resume_blocks_metadata_only_unresolved_create(
    benchmark_modules, private_output, monkeypatch
):
    _, output, sandbox, _ = benchmark_modules
    execution = importlib.import_module("pilot")
    key = f"{CASE}-A"
    name = f"{key}.meta.json"
    with output.OutputDirectory(private_output) as records:
        records.publish_json(
            name, {"workers": {"lost-worker": {"creation_unconfirmed": "timeout"}}}
        )
        original = records.read(name)
    run = Mock()
    monkeypatch.setattr(execution, "PLAN", [(CASE, "a", "csv")])
    monkeypatch.setattr(execution, "run", run)
    monkeypatch.setattr(execution.signal, "signal", Mock())
    monkeypatch.setattr(
        sys, "argv", ["execution-analysis", "--output-dir", str(private_output)]
    )
    with pytest.raises(sandbox.PilotFailure, match="incomplete benchmark record"):
        execution.main()
    run.assert_not_called()
    assert (private_output / name).read_bytes() == original
    assert not (private_output / f"{key}.json").exists()


@pytest.mark.parametrize("entry", ["targeted", "checkpoint"])
def test_rescore_entry_point_cannot_bypass_previous_assessment_cleanup(
    benchmark_modules, private_output, monkeypatch, entry
):
    checkpoints, output, sandbox, _ = benchmark_modules
    module = checkpoints.targeted if entry == "targeted" else checkpoints
    name = (
        f"{CASE}-B-A.failed-previous.json"
        if entry == "targeted"
        else f"{CASE}-B.assessment.failed-previous.json"
    )
    with output.OutputDirectory(private_output) as records:
        records.publish_json(
            name,
            {
                "workers": {
                    "verifier": {
                        "sandbox_id": WORKER_ID,
                        "final_state": "stopped",
                        "cleanup_unresolved": True,
                    }
                },
                "cleanup_failed": True,
            },
        )
        original = records.read(name)
    action = Mock()
    monkeypatch.setattr(
        module, "run_arm" if entry == "targeted" else "run_case", action
    )
    monkeypatch.setattr(module.signal, "signal", Mock())
    monkeypatch.setattr(
        sys,
        "argv",
        [entry, "--rescore", "--case", CASE, "--output-dir", str(private_output)],
    )
    with pytest.raises(sandbox.PilotFailure, match="unresolved prior assessment"):
        module.main()
    action.assert_not_called()
    assert (private_output / name).read_bytes() == original


def test_budget_stop_review_durably_records_lost_verifier_create(
    benchmark_modules, private_output, monkeypatch
):
    _, output, sandbox, _ = benchmark_modules
    review = importlib.import_module("review_budget_stops")
    lifecycle = importlib.import_module("benchmark_support.lifecycle")
    worker = "original-agent"
    task_path = review.bench.CASES / CASE / "task.json"
    session = {
        **CLEAN_CLIENT,
        "worker": worker,
        "termination_reason": "budget_exhausted",
        "sandbox_stop": "succeeded",
        "correction": False,
        "invalid_records": 0,
    }
    result = {
        "case": CASE,
        "task_sha256": review.hashlib.sha256(task_path.read_bytes()).hexdigest(),
        "profile_sha256": "synthetic",
        "lifecycle": CLEAN_RECEIPT,
        "sessions": [session],
        "workers": {
            worker: {
                "sandbox_id": WORKER_ID,
                "final_state": "stopped",
                "expected_image": sandbox.IMAGE,
            }
        },
    }
    with output.OutputDirectory(private_output) as records:
        records.publish_json(f"{CASE}-A.json", result)

    recovery_clock(sandbox, monkeypatch)
    monkeypatch.setattr(sandbox, "check_daemon", Mock())
    monkeypatch.setattr(sandbox, "audit", Mock())
    monkeypatch.setattr(sandbox, "check_global_credentials", Mock())
    monkeypatch.setattr(sandbox, "offline_create_args", Mock(return_value=()))
    monkeypatch.setattr(review, "checked_workload", Mock())
    monkeypatch.setattr(
        review,
        "guest",
        Mock(
            return_value=VerificationResult(
                status="passed",
                returncode=0,
                stdout="ses_synthetic",
            )
        ),
    )
    monkeypatch.setattr(review, "candidate", Mock(return_value=b"candidate"))
    monkeypatch.setattr(
        sandbox,
        "stop",
        lambda worker, workers: workers[worker].update(final_state="stopped"),
    )
    creates = []

    def sbx(deadline, command, *args, **kwargs):
        if command == "create":
            name = args[args.index("--name") + 1]
            active = lifecycle.ACTIVE.get()
            reservation = active.journal.read_json(active.reservations[-1])
            assert reservation["worker"] == name and reservation["phase"] == "create"
            creates.append(name)
            raise OSError("verifier create reply lost")
        return b"[]" if deadline != 5 else b"{}"

    monkeypatch.setattr(sandbox, "sbx", sbx)
    monkeypatch.setattr(review.signal, "signal", Mock())
    monkeypatch.setattr(
        sys, "argv", ["budget-review", "--output-dir", str(private_output)]
    )
    with pytest.raises(OSError, match="verifier create reply lost"):
        review.main()
    (diagnostic,) = private_output.glob(f"{CASE}-A-initial-offline.failed-*.json")
    original = diagnostic.read_bytes()
    assert (
        json.loads(original)["workers"][creates[0]]["creation_unconfirmed"]
        == "DeadlineExpired"
    )
    assert not (private_output / f"{CASE}-A-initial-offline.json").exists()
    for path in (private_output, private_output.parent / "fresh"):
        path.mkdir(mode=0o700, exist_ok=True)
        monkeypatch.setattr(sys, "argv", ["budget-review", "--output-dir", str(path)])
        with pytest.raises(
            sandbox.PilotFailure, match="unresolved benchmark operation"
        ):
            review.main()
    assert len(creates) == 1
    assert diagnostic.read_bytes() == original


def test_pending_operation_requires_explicit_resolution_before_fresh_entry_point(
    benchmark_modules, private_output, monkeypatch
):
    checkpoints, output, sandbox, _ = benchmark_modules
    resolver = importlib.import_module("resolve_operation")
    pilot = checkpoints.pilot
    prefix = "operation-" + "0" * 32
    start = f"{prefix}.start.json"
    worker_record = f"{prefix}.worker-0.json"
    with output.benchmark_lock() as journal:
        journal.publish_json(start, {"operation": "interrupted create"})
        journal.publish_json(
            worker_record,
            {
                "phase": "create",
                "worker": "pending-worker",
                "sandbox_id": None,
                "expected_image": sandbox.IMAGE,
            },
        )
        original = journal.read(worker_record)

    arm = Mock()
    monkeypatch.setattr(pilot, "run_arm", arm)
    monkeypatch.setattr(pilot, "PLAN", {})
    monkeypatch.setattr(pilot.signal, "signal", Mock())
    run_command = ["adaptive", "--output-dir", str(private_output)]
    resolve_command = [
        "resolve",
        start,
        "--creation-settled",
        "--clients-and-readers-cleaned",
        "--note",
        "synthetic cleanup",
    ]
    monkeypatch.setattr(sys, "argv", run_command)
    with pytest.raises(sandbox.PilotFailure, match="unresolved benchmark operation"):
        pilot.main()
    arm.assert_not_called()

    monkeypatch.setattr(resolver, "check_daemon", Mock())
    inventory = Mock(return_value=OTHER_ID)
    monkeypatch.setattr(resolver, "inventory_id", inventory)
    inspect = Mock()
    monkeypatch.setattr(resolver, "inspect_identity", inspect)
    monkeypatch.setattr(sys, "argv", resolve_command)
    with pytest.raises(sandbox.PilotFailure, match="unconfirmed identity"):
        resolver.main()
    inspect.assert_not_called()
    inventory.return_value = None
    resolver.main()
    with output.benchmark_lock() as journal:
        assert journal.read(worker_record) == original
        assert journal.exists(f"{prefix}.resolution.json")
    monkeypatch.setattr(sys, "argv", run_command)
    pilot.main()


@pytest.mark.parametrize("existing_resolution", [False, True])
def test_missing_referenced_reservation_blocks_resolution_and_continuation(
    benchmark_modules, private_output, monkeypatch, existing_resolution
):
    checkpoints, output, sandbox, _ = benchmark_modules
    lifecycle = importlib.import_module("benchmark_support.lifecycle")
    resolver = importlib.import_module("resolve_operation")
    with (
        output.OutputDirectory(private_output) as records,
        output.benchmark_lock(records) as journal,
    ):
        with pytest.raises(Cancelled), lifecycle.operation("interrupted create"):
            active = lifecycle.ACTIVE.get()
            lifecycle.enroll(
                "pending-worker",
                {
                    "expected_image": sandbox.IMAGE,
                    "creation_attempted": True,
                    "creation_unconfirmed": "timeout",
                },
                phase="create",
            )
            raise Cancelled
        prefix = active.prefix
        start = f"{prefix}.start.json"
        finish = f"{prefix}.finish.json"
        resolution = f"{prefix}.resolution.json"
        (reservation,) = journal.read_json(finish)["reservations"]
        original_finish = journal.read(finish)
        (journal.path / reservation).unlink()
        if existing_resolution:
            # Reproduce a resolution an earlier resolver could have published.
            _, fingerprint = lifecycle.manifest(journal, prefix, journal.names())
            journal.publish_json(
                resolution,
                {
                    "manifest_sha256": fingerprint,
                    "creation_settled": True,
                    "client_and_reader_cleanup_confirmed": True,
                    "operator_note": "synthetic cleanup",
                },
            )

    check_daemon = Mock()
    inventory = Mock(return_value=None)
    inspect = Mock()
    monkeypatch.setattr(resolver, "check_daemon", check_daemon)
    monkeypatch.setattr(resolver, "inventory_id", inventory)
    monkeypatch.setattr(resolver, "inspect_identity", inspect)
    if not existing_resolution:
        monkeypatch.setattr(
            sys,
            "argv",
            [
                "resolve",
                start,
                "--creation-settled",
                "--clients-and-readers-cleaned",
                "--note",
                "synthetic cleanup",
            ],
        )
        with pytest.raises(sandbox.PilotFailure, match="structurally invalid"):
            resolver.main()
    check_daemon.assert_not_called()
    inventory.assert_not_called()
    inspect.assert_not_called()

    pilot = checkpoints.pilot
    arm = Mock()
    monkeypatch.setattr(pilot, "run_arm", arm)
    monkeypatch.setattr(pilot.signal, "signal", Mock())
    fresh = private_output.with_name("fresh")
    fresh.mkdir(mode=0o700)
    for path in (private_output, fresh):
        monkeypatch.setattr(sys, "argv", ["adaptive", "--output-dir", str(path)])
        with pytest.raises(sandbox.PilotFailure, match="structurally invalid"):
            pilot.main()
    arm.assert_not_called()
    with output.benchmark_lock(resolving=True) as journal:
        assert journal.exists(resolution) is existing_resolution
        assert journal.read(finish) == original_finish


@pytest.mark.parametrize("historical", [False, True])
def test_terminal_operation_resolution_checks_every_reserved_worker(
    benchmark_modules, monkeypatch, historical
):
    _, output, sandbox, _ = benchmark_modules
    lifecycle = importlib.import_module("benchmark_support.lifecycle")
    resolver = importlib.import_module("resolve_operation")
    with output.benchmark_lock() as journal:
        with pytest.raises(Cancelled), lifecycle.operation("interrupted create"):
            active = lifecycle.ACTIVE.get()
            lifecycle.enroll(
                "absent-worker",
                {"expected_image": sandbox.IMAGE, "creation_unconfirmed": "timeout"},
                phase="create",
            )
            lifecycle.enroll(
                "surviving-worker",
                {"expected_image": sandbox.IMAGE, "sandbox_id": WORKER_ID},
                phase="identified",
            )
            raise Cancelled
        resolution = f"{active.prefix}.resolution.json"
        if historical:
            for name in (f"{active.prefix}.start.json", *active.reservations):
                record = journal.read_json(name)
                del record["worker_completion"]
                (journal.path / name).unlink()
                journal.publish_json(name, record)

    def worker_inventory(deadline, worker, cancel):
        return {"absent-worker": None, "surviving-worker": WORKER_ID}[worker]

    inventory = Mock(side_effect=worker_inventory)
    report = {"state": "stopped", "sessions": 1, "image_digest": sandbox.IMAGE}
    inspect = Mock(return_value=report)
    monkeypatch.setattr(resolver, "check_daemon", Mock())
    monkeypatch.setattr(resolver, "inventory_id", inventory)
    monkeypatch.setattr(resolver, "inspect_identity", inspect)
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "resolve",
            f"{active.prefix}.start.json",
            "--creation-settled",
            "--clients-and-readers-cleaned",
            "--note",
            "synthetic cleanup",
        ],
    )
    with pytest.raises(sandbox.PilotFailure, match="cleanup not confirmed"):
        resolver.main()
    with output.benchmark_lock(resolving=True) as journal:
        assert not journal.exists(resolution)

    inventory.reset_mock()
    inspect.reset_mock()
    report["sessions"] = 0
    resolver.main()
    assert [entry.args[1] for entry in inventory.call_args_list] == [
        "absent-worker",
        "surviving-worker",
    ]
    assert inspect.call_args.args[1:] == ("surviving-worker", WORKER_ID)
    with output.benchmark_lock() as journal:
        assert "inventory_absence_confirmed" not in journal.read_json(resolution)


def test_failed_assessment_publication_still_blocks_later_operation(
    benchmark_modules, private_output, monkeypatch
):
    checkpoints, output, sandbox, _ = benchmark_modules
    targeted = checkpoints.targeted

    class RejectPublication(output.OutputDirectory):
        def publish_json(self, name, data):
            raise OSError("synthetic filesystem error")

    with RejectPublication(private_output) as records, pytest.raises(Cancelled):
        targeted.assessment(
            records, "trial.json", b"sample", Mock(side_effect=Cancelled)
        )
    assert not list(private_output.iterdir())
    action = Mock()
    with (
        output.OutputDirectory(private_output) as records,
        pytest.raises(sandbox.PilotFailure, match="unresolved benchmark operation"),
    ):
        targeted.assessment(records, "trial.json", b"sample", action)
    action.assert_not_called()


@pytest.fixture
def artifact_workers(benchmark_modules, monkeypatch, tmp_path):
    """Use the benchmark journal, fake daemon reports, and harmless pipe clients."""
    _, _, sandbox, transport = benchmark_modules
    root = tmp_path.resolve() / "guests"
    root.mkdir()
    agent_dir = root / "agent-worker" / "benchmark-case"
    agent_dir.mkdir(parents=True)
    identity = {"agent-worker": WORKER_ID}
    receipts = []
    launches = []
    options = SimpleNamespace(
        stage=None, recovery=None, failed_receipt=None, removal=None, reservation=None
    )
    cancel = Event()
    deadline = time.monotonic() + 10

    def report(worker):
        return identity_report(
            sandbox,
            worker,
            id=identity[worker],
            cpus=2,
            memory="2g",
            kits=[sandbox.BUILTIN_KIT],
            mcp_mode="static",
            mcp_servers=[],
            created_at=datetime.now().astimezone().isoformat(),
            created_version=sandbox.VERSION,
        )

    def sbx(deadline, command, *args, cancel=None, **kwargs):
        remaining(deadline, cancel)
        if command == "version":
            return f"sbx version {sandbox.VERSION} test".encode()
        if command == "daemon":
            value = {
                "status": "running",
                "socket": str(sandbox.RUNTIME_DIR.parent / "sandboxd.sock"),
                "update": {"running_version": sandbox.VERSION},
            }
        elif command == "secret":
            value = {
                "secrets": [],
                "custom_secrets": [],
                "shadowed_services": [],
                "env_only_count": 0,
            }
        elif command == "settings":
            if options.reservation == "cancel":
                cancel.set()
                remaining(deadline, cancel)
            value = {"key": "kit.shortcuts.opencode", "value": ""}
        elif command == "template":
            value = [
                {"repository": sandbox.TEMPLATE_REPO, "digest": dig}
                for dig in (sandbox.IMAGE, sandbox.BUILTIN_KIT.split("@")[1])
            ]
        elif command == "policy":
            deny = {
                "id": "default-deny-all",
                "decision": "deny",
                "status": "active",
                "scope": "global",
                "resource_type": "network",
                "resources": ["**"],
            }
            value = {"rules": [deny]}
            if args[1] != "--json":
                value["rules"].append(
                    {
                        **deny,
                        "id": "explicit-deny",
                        "scope": f"sandbox:{args[1]}",
                        "actions": ["net:connect:tcp", "net:connect:udp"],
                    }
                )
        elif command == "create":
            worker = args[1]
            (root / worker).mkdir()
            identity[worker] = f"00000000-0000-0000-0000-{len(creations):012x}"
            creations.append(worker)
            if options.reservation == "ambiguous":
                identity.clear()
                raise Cancelled
            return b""
        elif command == "ls":
            value = [
                {"name": name, "id": worker_id} for name, worker_id in identity.items()
            ]
        elif command == "inspect":
            value = report(args[0])
        elif command == "rm":
            assert args[0] == "--force" and cancel is None
            if options.removal == "error":
                raise OSError("synthetic disposal error")
            if options.removal is None:
                del identity[args[1]]
            return b""
        else:
            raise AssertionError((command, args))
        return json.dumps(value).encode()

    def inspect(worker, deadline, cancel, env, *, expected_id, **kwargs):
        remaining(deadline, cancel)
        info = report(worker)
        assert info["id"] == expected_id
        return info

    real_popen = subprocess.Popen

    def popen(argv, **kwargs):
        assert argv[:5] == ["sbx", "--no-input", "exec", "--no-progress", "-w"]
        assert argv[6] == "--"
        worker, _, *python = argv[7:]
        assert python[:3] == ["-I", "-B", "-c"]
        code = python[3]
        if code == transport.STAGE_CHECKED:
            kind = "stage"
        elif code == transport.RECOVER_SET:
            kind = "recovery"
        else:
            kind = "verification"
        launches.append((kind, worker))
        case = root / worker / "benchmark-case"
        assert artifacts.DIRECTORIES == ("home", "agent", "workspace", "benchmark-case")
        code = code.replace(
            'DIRECTORIES = ("home", "agent", "workspace", "benchmark-case")',
            f"DIRECTORIES = {case.parts[1:]!r}",
        )
        if kind == "stage" and options.stage == "digest":
            code += "\nprint('unconfirmed digest')\n"
        if kind == "stage" and options.stage == "cancel":
            cancel.set()
            code = "import time; time.sleep(20)"
        if kind == "stage" and options.stage == "partial":
            code = code.replace(
                "        out.write(",
                "        raise OSError('synthetic write failure')\n        out.write(",
            )
        if kind == "recovery" and options.recovery is not None:
            code = options.recovery
        cwd = root / worker if kind != "verification" else case
        return real_popen(
            (sys.executable, *python[:3], code, *python[4:]), cwd=cwd, **kwargs
        )

    def stop_execution(proc, worker, worker_id, env, *, deadline):
        assert identity[worker] == worker_id
        errors = kill_and_reap(proc, "synthetic guest", deadline)
        cleanup = strict_receipt(worker_id)
        cleanup.errors.extend(errors)
        if options.failed_receipt == launches[-1][0]:
            cleanup.zero_sessions_confirmed = False
        receipts.append(cleanup)
        return cleanup

    client = Mock(side_effect=sbx)
    creations = []
    monkeypatch.setattr(sandbox, "sbx", client)
    monkeypatch.setattr(sandbox, "inspect_sandbox_report", inspect)
    monkeypatch.setattr(verification, "inspect_sandbox_report", inspect)
    monkeypatch.setattr(verification, "stop_execution", stop_execution)
    monkeypatch.setattr(verification.subprocess, "Popen", popen)
    issue = Mock(wraps=artifact_runtime._issue_staged_verifier)
    monkeypatch.setattr(artifact_runtime, "_issue_staged_verifier", issue)

    agent = RunResult(
        sandbox_id=WORKER_ID,
        sandbox_stop="succeeded",
        returncode=0,
        termination_reason="completed",
    )
    cleanup = strict_receipt(WORKER_ID)

    def recover(*, paths=frozenset({"inventory.py"}), **kwargs):
        supplied = {"execution_deadline": deadline, "cancel": cancel, **kwargs}
        return artifact_runtime.recover_artifacts(
            "agent-worker",
            agent,
            cleanup,
            paths=paths,
            image_digest=sandbox.IMAGE,
            **supplied,
        )

    return SimpleNamespace(
        recover=recover,
        agent=agent,
        agent_cleanup=cleanup,
        agent_dir=agent_dir,
        identity=identity,
        options=options,
        launches=launches,
        creations=creations,
        sandbox=sandbox,
        deadline=deadline,
        cancel=cancel,
        issue=issue,
        receipts=receipts,
        client=client,
    )


def test_runtime_recovers_exact_allowed_artifact_set(artifact_workers):
    guest = artifact_workers
    files = {"inventory.py": b"\xef\xbb\xbf\xff\r\n" * 1000, "custom.py": b"\0\xff"}
    for path, raw in files.items():
        (guest.agent_dir / path).write_bytes(raw)
    (guest.agent_dir / "unrequested.py").write_text("outside the allowlist")
    snapshot = guest.recover(paths=frozenset(files))
    assert snapshot.files == files
    assert (
        snapshot.sha256
        == artifact_runtime.ArtifactSnapshot(dict(reversed(list(files.items())))).sha256
    )
    assert (
        snapshot.sha256
        != artifact_runtime.ArtifactSnapshot(
            {"other.py": files["inventory.py"], "custom.py": files["custom.py"]}
        ).sha256
    )
    with pytest.raises(TypeError):
        snapshot.files["inventory.py"] = b"changed"
    assert guest.launches == [("recovery", "agent-worker")]
    assert guest.receipts[0].complete
    assert guest.identity["agent-worker"] == WORKER_ID


@pytest.mark.parametrize(
    "kind", ["missing", "unsafe", "symlink", "fifo", "oversize", "directory"]
)
def test_runtime_rejects_bad_artifact_paths_and_files(artifact_workers, kind):
    guest = artifact_workers
    path = guest.agent_dir / "inventory.py"
    if kind == "unsafe":
        with pytest.raises(ValueError, match="artifact paths"):
            guest.recover(paths=frozenset({"../inventory.py"}))
        assert not guest.client.called
        return
    if kind == "symlink":
        target = path.with_name("target.py")
        target.write_bytes(b"synthetic")
        path.symlink_to(target)
    elif kind == "fifo":
        os.mkfifo(path)
    elif kind == "oversize":
        path.write_bytes(b"x" * (artifacts.MAX_BYTES + 1))
    elif kind == "directory":
        path.mkdir()
    with pytest.raises(guest.sandbox.PilotFailure, match="bounded guest operation"):
        guest.recover()
    assert guest.receipts[0].complete


@pytest.mark.parametrize(
    ("response", "message"),
    [
        ("other.py\n" + "0" * 64 + "\neA==\n", "unexpected recovered artifact"),
        ("inventory.py\n" + "0" * 64 + "\n%%\n", "base64|padding|Only base64"),
        ("inventory.py\n" + "0" * 64 + "\neA==\n", "digest mismatch"),
        ("inventory.py\n", "malformed artifact"),
    ],
)
def test_runtime_rejects_malformed_recovery_envelopes(
    artifact_workers, response, message
):
    guest = artifact_workers
    guest.options.recovery = f"print({response!r}, end='')"
    with pytest.raises(ValueError, match=message):
        guest.recover()
    assert guest.receipts[0].complete


@pytest.mark.parametrize(
    "problem", ["receipt", "receipt_id", "interrupted", "cancelled", "identity"]
)
def test_runtime_recovers_only_a_confirmed_uninterrupted_agent(
    artifact_workers, problem
):
    guest = artifact_workers
    if problem == "receipt":
        guest.agent_cleanup.readers_closed = False
    elif problem == "receipt_id":
        guest.agent_cleanup.sandbox_id = OTHER_ID
    elif problem == "interrupted":
        guest.agent_cleanup.interrupted = True
    elif problem == "cancelled":
        guest.agent.termination_reason = "cancelled"
    else:
        guest.identity["agent-worker"] = OTHER_ID
    with pytest.raises(
        guest.sandbox.PilotFailure,
        match="lifecycle evidence|identity no longer matches",
    ):
        guest.recover()
    assert not guest.launches
    assert not any(entry.args[1] == "rm" for entry in guest.client.call_args_list)


@pytest.mark.parametrize("expired", [False, True])
def test_runtime_recovery_interruption_stops_and_reaps(artifact_workers, expired):
    guest = artifact_workers
    guest.options.recovery = "import time; time.sleep(20)"
    timer = Timer(0.15, guest.cancel.set)
    if not expired:
        timer.start()
    try:
        with pytest.raises(DeadlineExpired if expired else Cancelled):
            guest.recover(execution_deadline=time.monotonic() + (0.4 if expired else 5))
    finally:
        timer.cancel()
    assert guest.launches == [("recovery", "agent-worker")]
    assert guest.receipts[0].complete


def verifier_inputs(guest, snapshot=None):
    files = {"inventory.py": b"\xff\0\r\n"}
    fixtures = {"AGENTS.md": b"trusted\r\n", "smoke.py": b"# exact fixture\xff"}
    source = "\n".join(
        f"assert open({name!r}, 'rb').read() == {raw!r}"
        for name, raw in (files | fixtures).items()
    )
    probe = python_requirement_command(source)
    task = TaskDefinition(
        "exact-bytes",
        "Verify exact bytes",
        "Implement the candidate",
        (probe,),
        requirements=(RequirementDefinition("exact", "Preserve bytes", probe),),
    )
    if snapshot is None:
        snapshot = artifact_runtime.ArtifactSnapshot(files)
    setup = artifact_runtime.VerifierSetup(fixtures)
    assessment = RequirementVerifier(
        task,
        snapshot.sha256,
        setup.environment,
        execution_deadline=guest.deadline,
        cancel=guest.cancel,
    )

    def provision():
        return artifact_runtime.provision_verifier(
            snapshot, setup, execution_deadline=guest.deadline, cancel=guest.cancel
        )

    return provision, assessment, snapshot, setup


def test_runtime_provisions_fresh_offline_worker_for_each_check(artifact_workers):
    guest = artifact_workers
    (guest.agent_dir / "inventory.py").write_bytes(b"\xff\0\r\n")
    provision, assessment, snapshot, setup = verifier_inputs(guest, guest.recover())
    for check in ("canonical", "requirement"):
        with provision() as worker:
            issued = guest.issue.call_args.kwargs
            assert issued["cleanup"] is guest.receipts[-1]
            assert issued["cleanup"].complete
            assert issued["artifact_sha256"] == snapshot.sha256
            assert issued["environment"] == setup.environment
            with (
                pytest.raises(guest.sandbox.PilotFailure, match="cannot overlap"),
                provision(),
            ):
                pytest.fail("overlapping verifier")
            result = (
                worker.verify_canonical(assessment, 1)
                if check == "canonical"
                else worker.verify_requirement(assessment, "exact")
            )
            assert result.status == "passed"
            assert result.verification_level == "shared_sandbox"
            assert result.independently_verified is False
            with pytest.raises(ValueError, match="single-use|already used"):
                worker.verify_canonical(assessment, 1)
        assert guest.creations[-1] not in guest.identity
    assert guest.issue.call_count == 2
    assert len(set(guest.creations)) == 2
    assert [kind for kind, _ in guest.launches] == [
        "recovery",
        "stage",
        "verification",
        "stage",
        "verification",
    ]
    creates = [
        entry for entry in guest.client.call_args_list if entry.args[1] == "create"
    ]
    for entry in creates:
        assert entry.args[-7:] == (
            "--pull",
            "never",
            "--template",
            guest.sandbox.OFFLINE_TEMPLATE,
            "--deny-network",
            "**",
            "opencode",
        )
        assert entry.kwargs["builder"] is False
        assert entry.kwargs["cancel"] is guest.cancel


def test_runtime_revokes_abandoned_verifier_handoff(artifact_workers):
    guest = artifact_workers
    provision, assessment, _, _ = verifier_inputs(guest)
    with provision() as worker:
        issued = worker._staged
    assert guest.creations[0] not in guest.identity
    with pytest.raises(guest.sandbox.PilotFailure, match="ownership"):
        worker.verify_canonical(assessment, 1)
    with pytest.raises(ValueError, match="already used"):
        assessment.verify_canonical(1, issued)
    with provision() as fresh:
        assert fresh.verify_canonical(assessment, 1).status == "passed"


@pytest.mark.parametrize(
    ("scenario", "message"),
    [
        ("digest", "digest does not match"),
        ("partial", "bounded guest operation"),
        ("receipt", "cleanup could not be confirmed"),
    ],
)
def test_runtime_staging_failure_never_issues_admission(
    artifact_workers, scenario, message
):
    guest = artifact_workers
    provision, _, _, _ = verifier_inputs(guest)
    if scenario == "receipt":
        guest.options.failed_receipt = "stage"
    else:
        guest.options.stage = scenario
    with pytest.raises(guest.sandbox.PilotFailure, match=message), provision():
        pytest.fail("unconfirmed staging handoff")
    assert guest.creations[0] not in guest.identity
    guest.issue.assert_not_called()
    if scenario == "receipt":
        with (
            pytest.raises(
                guest.sandbox.PilotFailure, match="unresolved benchmark operation"
            ),
            provision(),
        ):
            pytest.fail("unresolved staging permitted continuation")
        assert len(guest.creations) == 1


@pytest.mark.parametrize("kind", ["recovery", "verification"])
def test_runtime_unresolved_client_cleanup_blocks_continuation(artifact_workers, kind):
    guest = artifact_workers
    provision, assessment, _, _ = verifier_inputs(guest)
    guest.options.failed_receipt = kind
    if kind == "recovery":
        (guest.agent_dir / "inventory.py").write_bytes(b"synthetic")
        with pytest.raises(
            guest.sandbox.PilotFailure, match="cleanup could not be confirmed"
        ):
            guest.recover()
    else:
        with (
            pytest.raises(
                guest.sandbox.PilotFailure, match="unresolved benchmark operation"
            ),
            provision() as worker,
        ):
            result = worker.verify_canonical(assessment, 1)
            assert result.status == "cleanup_failed"
        assert guest.creations[0] not in guest.identity
    with (
        pytest.raises(
            guest.sandbox.PilotFailure, match="unresolved benchmark operation"
        ),
        provision(),
    ):
        pytest.fail("unresolved client permitted continuation")


@pytest.mark.parametrize("failure", ["error", "present"])
def test_runtime_unconfirmed_disposal_blocks_continuation(artifact_workers, failure):
    guest = artifact_workers
    provision, _, _, _ = verifier_inputs(guest)
    guest.options.removal = failure
    with (
        pytest.raises(
            OSError if failure == "error" else guest.sandbox.PilotFailure,
            match="disposal error|removal was not confirmed",
        ),
        provision(),
    ):
        pass
    assert guest.creations[0] in guest.identity
    with (
        pytest.raises(
            guest.sandbox.PilotFailure, match="unresolved benchmark operation"
        ),
        provision(),
    ):
        pytest.fail("unresolved disposal permitted continuation")


def prepare_operation_resolution(monkeypatch, prefix):
    resolver = importlib.import_module("resolve_operation")
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "resolve",
            f"{prefix}.start.json",
            "--creation-settled",
            "--clients-and-readers-cleaned",
            "--note",
            "synthetic cleanup",
        ],
    )
    return resolver


@pytest.mark.parametrize(
    ("inventory", "error", "message"),
    [
        ("stopped", artifact_runtime.sandbox.PilotFailure, "removal was not confirmed"),
        (
            "replacement",
            artifact_runtime.sandbox.PilotFailure,
            "removal was not confirmed",
        ),
        ("renamed", PreflightError, "different inventory name"),
        ("unavailable", OSError, "synthetic inventory error"),
        ("malformed", PreflightError, "unrecognized sandbox inventory"),
        ("duplicate-name", PreflightError, "ambiguous sandbox inventory"),
        ("duplicate-id", PreflightError, "ambiguous sandbox inventory"),
    ],
)
def test_runtime_resolution_requires_verifier_absence(
    artifact_workers, benchmark_modules, monkeypatch, inventory, error, message
):
    guest = artifact_workers
    _, output, sandbox, _ = benchmark_modules
    provision, _, _, _ = verifier_inputs(guest)
    guest.options.removal = "present"
    with (
        pytest.raises(sandbox.PilotFailure, match="removal was not confirmed"),
        provision(),
    ):
        pass
    (worker,) = guest.creations
    worker_id = guest.identity[worker]
    report = sandbox.inspect_identity(guest.deadline, worker, worker_id)
    assert (report["state"], report["sessions"]) == ("stopped", 0)
    with output.benchmark_lock(resolving=True) as journal:
        (start,) = journal.path.glob("operation-*.start.json")
        prefix = start.name.removesuffix(".start.json")
        terminal = journal.read_json(f"{prefix}.finish.json")
        for name in terminal["reservations"]:
            assert journal.read_json(name)["worker_completion"] == "removed"
    resolver = prepare_operation_resolution(monkeypatch, prefix)

    def inspect_inventory(deadline, command, *args, **kwargs):
        if command != "ls" or inventory == "stopped":
            return guest.client(deadline, command, *args, **kwargs)
        if inventory == "unavailable":
            raise OSError("synthetic inventory error")
        if inventory == "malformed":
            return b'{"missing": "inventory"}'
        rows = {
            "replacement": [(worker, OTHER_ID)],
            "renamed": [("renamed-worker", worker_id)],
            "duplicate-name": [(worker, worker_id), (worker, OTHER_ID)],
            "duplicate-id": [(worker, worker_id), ("other-worker", worker_id)],
        }
        return json.dumps(
            [{"name": name, "id": value} for name, value in rows[inventory]]
        ).encode()

    guest.client.reset_mock()
    with monkeypatch.context() as patch:
        patch.setattr(sandbox, "sbx", inspect_inventory)
        with pytest.raises(error, match=message):
            resolver.main()
    assert all(
        entry.args[1] not in ("inspect", "rm") for entry in guest.client.call_args_list
    )
    with output.benchmark_lock(resolving=True) as journal:
        assert not journal.exists(f"{prefix}.resolution.json")
    with (
        pytest.raises(sandbox.PilotFailure, match="unresolved benchmark operation"),
        provision(),
    ):
        pytest.fail("a stopped verifier permitted subsequent provisioning")
    assert guest.creations == [worker]

    del guest.identity[worker]
    resolver.main()
    with output.benchmark_lock() as journal:
        resolution = journal.read_json(f"{prefix}.resolution.json")
        assert resolution["inventory_absence_confirmed"] is True
    guest.options.removal = None
    with provision():
        pass
    assert len(guest.creations) == 2


@pytest.mark.parametrize(
    ("start_completion", "reservation_completion"),
    [
        ({}, {}),  # A pre-fix runtime record cannot fall back to stopped.
        ({"worker_completion": "removed"}, {}),
        ({"worker_completion": "removed"}, {"worker_completion": None}),
        ({"worker_completion": "removed"}, {"worker_completion": "stopped"}),
        ({"worker_completion": "stopped"}, {"worker_completion": "stopped"}),
        ({"worker_completion": ["removed"]}, {"worker_completion": ["removed"]}),
    ],
)
def test_invalid_runtime_completion_metadata_blocks_resolution(
    artifact_workers,
    benchmark_modules,
    monkeypatch,
    start_completion,
    reservation_completion,
):
    guest = artifact_workers
    _, output, sandbox, _ = benchmark_modules
    lifecycle = importlib.import_module("benchmark_support.lifecycle")
    prefix = "operation-" + "0" * 32
    with output.benchmark_lock() as journal:
        journal.publish_json(
            f"{prefix}.start.json",
            {"operation": "runtime offline verifier", **start_completion},
        )
        journal.publish_json(
            f"{prefix}.worker-0.json",
            {
                "worker": "synthetic-verifier",
                "phase": "create",
                "sandbox_id": None,
                "expected_image": sandbox.IMAGE,
                **reservation_completion,
            },
        )

    resolver = prepare_operation_resolution(monkeypatch, prefix)
    with pytest.raises(sandbox.PilotFailure, match="worker completion requirement"):
        resolver.main()
    with output.benchmark_lock(resolving=True) as journal:
        assert not journal.exists(f"{prefix}.resolution.json")
        _, fingerprint = lifecycle.manifest(journal, prefix, journal.names())
        journal.publish_json(
            f"{prefix}.resolution.json",
            {
                "manifest_sha256": fingerprint,
                "creation_settled": True,
                "client_and_reader_cleanup_confirmed": True,
                "operator_note": "synthetic cleanup",
                "inventory_absence_confirmed": True,
            },
        )
    provision, _, _, _ = verifier_inputs(guest)
    with (
        pytest.raises(sandbox.PilotFailure, match="worker completion requirement"),
        provision(),
    ):
        pytest.fail("a resolution overrode invalid reservation metadata")
    guest.client.assert_not_called()


@pytest.mark.parametrize(
    "absence_evidence",
    [
        {},
        {"inventory_absence_confirmed": False},
        {"inventory_absence_confirmed": "true"},
    ],
)
def test_runtime_requires_absence_evidence_in_resolution(
    artifact_workers, benchmark_modules, absence_evidence
):
    guest = artifact_workers
    _, output, sandbox, _ = benchmark_modules
    lifecycle = importlib.import_module("benchmark_support.lifecycle")
    provision, _, _, _ = verifier_inputs(guest)
    guest.options.removal = "error"
    with pytest.raises(OSError, match="synthetic disposal error"), provision():
        pass
    with output.benchmark_lock(resolving=True) as journal:
        (prefix,) = lifecycle.journal_operations(journal)
        _, fingerprint = lifecycle.manifest(journal, prefix, journal.names())
        journal.publish_json(
            f"{prefix}.resolution.json",
            {
                "manifest_sha256": fingerprint,
                "creation_settled": True,
                "client_and_reader_cleanup_confirmed": True,
                "operator_note": "synthetic cleanup",
                **absence_evidence,
            },
        )
    guest.client.reset_mock()
    with (
        pytest.raises(sandbox.PilotFailure, match="unresolved benchmark operation"),
        provision(),
    ):
        pytest.fail(
            "a resolution without positive absence evidence permitted provisioning"
        )
    guest.client.assert_not_called()


def test_stopped_terminal_record_cannot_complete_runtime_disposal(
    artifact_workers, benchmark_modules
):
    guest = artifact_workers
    _, output, sandbox, _ = benchmark_modules
    provision, _, _, _ = verifier_inputs(guest)
    guest.options.removal = "present"
    with (
        pytest.raises(sandbox.PilotFailure, match="removal was not confirmed"),
        provision(),
    ):
        pass
    with output.benchmark_lock(resolving=True) as journal:
        (finish,) = journal.path.glob("operation-*.finish.json")
        terminal = journal.read_json(finish.name)
        terminal.update(issues=[], outcome="returned")
        state = terminal["workers"][guest.creations[0]]
        del state["cleanup_unresolved"]
        assert state["final_state"] == "stopped"
        finish.unlink()
        journal.publish_json(finish.name, terminal)
    guest.client.reset_mock()
    with (
        pytest.raises(sandbox.PilotFailure, match="unresolved benchmark operation"),
        provision(),
    ):
        pytest.fail("a stopped terminal worker satisfied the removal requirement")
    guest.client.assert_not_called()


def test_runtime_disposal_error_preserves_primary_failure(artifact_workers):
    guest = artifact_workers
    provision, _, _, _ = verifier_inputs(guest)
    guest.options.stage = "partial"
    guest.options.removal = "error"
    with (
        pytest.raises(
            guest.sandbox.PilotFailure, match="bounded guest operation"
        ) as failure,
        provision(),
    ):
        pytest.fail("partial staging was admitted")
    assert "synthetic disposal error" in failure.value.__notes__[0]


def test_runtime_cancelled_provision_preflight_uses_caller_event(artifact_workers):
    guest = artifact_workers
    provision, _, _, _ = verifier_inputs(guest)
    guest.options.reservation = "cancel"
    with pytest.raises(Cancelled), provision():
        pytest.fail("cancelled provisioning was admitted")
    assert not guest.creations and not guest.launches
    guest.issue.assert_not_called()
    guest.options.reservation = None
    guest.cancel.clear()
    with provision():
        pass


def test_runtime_cancellation_during_staging_disposes_worker(artifact_workers):
    guest = artifact_workers
    provision, _, _, _ = verifier_inputs(guest)
    guest.options.stage = "cancel"
    with pytest.raises(Cancelled), provision():
        pytest.fail("cancelled staging was admitted")
    assert guest.receipts[0].complete
    assert guest.creations[0] not in guest.identity
    guest.issue.assert_not_called()


def test_runtime_ambiguous_create_blocks_continuation(artifact_workers, monkeypatch):
    guest = artifact_workers
    provision, _, _, _ = verifier_inputs(guest)
    guest.options.reservation = "ambiguous"
    monkeypatch.setattr(
        guest.sandbox,
        "reconcile_create",
        Mock(side_effect=OSError("synthetic unresolved create")),
    )
    with pytest.raises(Cancelled), provision():
        pytest.fail("ambiguous create was admitted")
    guest.issue.assert_not_called()
    with (
        pytest.raises(
            guest.sandbox.PilotFailure, match="unresolved benchmark operation"
        ),
        provision(),
    ):
        pytest.fail("ambiguous create permitted continuation")
    assert len(guest.creations) == 1
