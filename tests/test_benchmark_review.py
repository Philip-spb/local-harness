"""Regression cases for benchmark persistence, isolation and measurement."""

import base64
import importlib
import importlib.util
import json
import os
import random
import signal
import subprocess
import sys
import time
from contextlib import closing, nullcontext
from dataclasses import asdict, replace
from datetime import datetime
from io import StringIO
from pathlib import Path
from threading import Event, Timer
from types import SimpleNamespace
from unittest.mock import Mock, call

import pytest

from local_harness import (
    artifact_runtime,
    cli,
    executor,
    runner,
    runtime_settings,
    verification,
)
from local_harness._workers import artifacts, lifecycle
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
    MAX_ARGV_BYTES,
    MAX_TASK_BYTES,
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
            sandbox.BUILTIN_KIT,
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
    kit_references = {}
    launches = []
    scripts = {}
    prompts = {}
    options = SimpleNamespace(
        stage=None,
        recovery=None,
        failed_receipt=None,
        removal=None,
        reservation=None,
        default_kit=sandbox.BUILTIN_KIT,
        image_digest=sandbox.IMAGE,
    )
    cancel = Event()
    deadline = time.monotonic() + 10

    def report(worker):
        return identity_report(
            sandbox,
            worker,
            id=identity[worker],
            image_digest=options.image_digest,
            cpus=2,
            memory="2g",
            kits=[kit_references.get(worker, sandbox.BUILTIN_KIT)],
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
                for dig in (options.image_digest, sandbox.BUILTIN_KIT.split("@")[1])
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
            kit_references[worker] = (
                options.default_kit if args[-1] == "opencode" else args[-1]
            )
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
        if argv[:4] == ["sbx", "--no-input", "exec", "-w"]:
            worker = argv[5]
            if argv[6] == "opencode":
                launches.append(("legacy-agent", worker))
                return real_popen(
                    (sys.executable, "-I", "-B", "-c", scripts[worker]),
                    cwd=root / worker / "benchmark-case",
                    **kwargs,
                )
            assert argv[6:10] == ["/usr/local/bin/python3", "-I", "-B", "-c"]
            script, case_path, mode, claim, digests = argv[10:15]
            assert script == runtime_settings._STAGE and mode == "launch"
            assert case_path == artifact_runtime._CASE
            assert argv[15:-1] == [
                "run",
                "--standalone",
                "--model",
                "ollama/ornith-1.5:9b",
                "--format",
                "json",
                "--",
            ]
            prompts[worker] = argv[-1]
            launches.append(("agent", worker))
            root_path = root / worker
            assert (root_path / ".local-harness-runtime-staged").read_text() == claim
            for name, sha256 in json.loads(digests).items():
                assert (
                    artifacts.digest((root_path / "benchmark-case" / name).read_bytes())
                    == sha256
                )
            return real_popen(
                (sys.executable, "-I", "-B", "-c", scripts[worker]),
                cwd=root_path / "benchmark-case",
                **kwargs,
            )
        assert argv[:5] == ["sbx", "--no-input", "exec", "--no-progress", "-w"]
        assert argv[6] == "--"
        worker, _, *python = argv[7:]
        assert python[:3] == ["-I", "-B", "-c"]
        code = python[3]
        if code == transport.STAGE_CHECKED:
            kind = "stage"
        elif code == transport.RECOVER_SET:
            kind = "recovery"
        elif code == runtime_settings._STAGE:
            kind = "settings"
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
        if kind == "settings":
            code = code.replace(
                'WORKSPACE = Path("/home/agent/workspace")',
                f"WORKSPACE = Path({str(root / worker)!r})",
            )
            python[4] = str(case)
        cwd = root / worker if kind in ("stage", "recovery") else case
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
    monkeypatch.setattr(
        verification,
        "inspect_sandbox",
        lambda worker, deadline, cancel, env, expected_id: inspect(
            worker, deadline, cancel, env, expected_id=expected_id
        )["id"],
    )
    monkeypatch.setattr(runner, "inspect_sandbox", verification.inspect_sandbox)
    monkeypatch.setattr(runner, "stop_execution", stop_execution)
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
        root=root,
        scripts=scripts,
        prompts=prompts,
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
    guest.options.default_kit = (
        "docker.io/sbx/opencode@sha256:"
        "1edfd4f560f44f1496af8f7c6952248b8169f3df99dd6a220abf2c372ac0be2a"
    )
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
            guest.sandbox.BUILTIN_KIT,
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


@pytest.fixture
def adaptive_workers(artifact_workers):
    guest = artifact_workers
    guest.agent_dir.rmdir()
    (guest.root / "correction-worker").mkdir()
    guest.identity["correction-worker"] = OTHER_ID
    guest.initial = executor.AdaptiveWorker("agent-worker", WORKER_ID)
    guest.correction = executor.AdaptiveWorker("correction-worker", OTHER_ID)
    guest.starters = {"inventory.py": b"starter\r\n", "public.txt": b"trusted\xff"}
    guest.fixtures = {"hidden.txt": b"canonical\0\xff"}
    guest.good = b"good\r\n\xff\0"
    guest.bad = b"bad\r\n\0\xff"
    guest.extra = b"\0binary\xff"
    guest.paths = frozenset({"inventory.py", "extra.bin"})

    def script(
        worker, raw, *, timeout=False, output=2, session=None, finish=True, start=None
    ):
        session = session or f"session-{worker.name}"
        records = [
            {
                "type": "step_start",
                "sessionID": session,
                "part": {
                    "type": "step-start",
                    "sessionID": session,
                    "messageID": "msg-one",
                },
            },
        ]
        if finish:
            records.append(
                {
                    "type": "step_finish",
                    "sessionID": session,
                    "part": {
                        "type": "step-finish",
                        "sessionID": session,
                        "messageID": "msg-one",
                        "reason": "tool-calls" if timeout else "stop",
                        "tokens": {
                            "input": 1,
                            "output": output,
                            "reasoning": 1,
                            "cache": {"read": 0, "write": 0},
                        },
                    },
                }
            )
        initial = guest.starters["inventory.py"] if start is None else start
        guest.scripts[worker.name] = "\n".join(
            [
                "from pathlib import Path",
                "import time",
                f"assert Path('inventory.py').read_bytes() == {initial!r}",
                f"assert Path('public.txt').read_bytes() == {guest.starters['public.txt']!r}",
                "assert not Path('hidden.txt').exists()",
                "assert not Path('excluded.py').exists()",
                (
                    f"assert Path('extra.bin').read_bytes() == {guest.extra!r}"
                    if start is not None
                    else "assert not Path('extra.bin').exists()"
                ),
                f"Path('inventory.py').write_bytes({raw!r})",
                f"Path('extra.bin').write_bytes({guest.extra!r})",
                "Path('excluded.py').write_text('outside allowlist')",
                *(f"print({json.dumps(record)!r}, flush=True)" for record in records),
                "time.sleep(20)" if timeout else "pass",
            ]
        )

    setup = "\n".join(
        [
            "from pathlib import Path",
            f"assert Path('hidden.txt').read_bytes() == {guest.fixtures['hidden.txt']!r}",
            f"assert Path('extra.bin').read_bytes() == {guest.extra!r}",
            "assert not Path('public.txt').exists()",
            "assert not Path('excluded.py').exists()",
        ]
    )
    canonical = python_requirement_command(
        f"assert Path('inventory.py').read_bytes() == {guest.good!r}", setup=setup
    )
    requirement = python_requirement_command(
        f"assert Path('inventory.py').read_bytes().startswith({guest.good[:4]!r})",
        setup=setup + "\nimport sys\nprint('private diagnostic', file=sys.stderr)",
    )
    guest.task = TaskDefinition(
        "adaptive",
        "Implement inventory",
        "Update the candidate",
        (canonical, python_requirement_command("assert True", setup=setup)),
        max_attempts=3,
        task_timeout_seconds=6,
        agent_timeout_seconds=0.6,
        requirements=(
            RequirementDefinition("good", "Inventory handles valid data", requirement),
        ),
    )

    def execute(**options):
        config = options.pop("config", None)
        task = options.pop("task", guest.task)
        return executor.TaskExecutor(config).execute_adaptive(
            task,
            **{
                "artifact_paths": guest.paths,
                "starters": guest.starters,
                "verifier_setup": artifact_runtime.VerifierSetup(guest.fixtures),
                "initial_worker": guest.initial,
                "correction_worker": guest.correction,
                "cancel": guest.cancel,
                **options,
            },
        )

    guest.execute = execute
    guest.script = script
    script(guest.initial, guest.good)
    script(guest.correction, guest.good, start=guest.bad)
    return guest


@pytest.fixture
def adaptive_cli(adaptive_workers, tmp_path, monkeypatch, capsys):
    guest = adaptive_workers
    task_path = tmp_path / "adaptive-task.json"
    inputs = []
    for flag, files in (
        ("--starter", guest.starters),
        ("--verifier-fixture", guest.fixtures),
    ):
        for name, raw in files.items():
            path = tmp_path / name
            path.write_bytes(raw)
            inputs.extend((flag, name, str(path)))

    def invoke(
        *extra,
        task=guest.task,
        correction=False,
        initial_id=guest.initial.sandbox_id,
        correction_id=guest.correction.sandbox_id,
    ):
        if isinstance(task, Path):
            source = task
        else:
            task_path.write_text(json.dumps(asdict(task)), encoding="utf-8")
            source = task_path
        args = [
            "local-harness",
            "--adaptive",
            "--task",
            str(source),
            "--initial-worker",
            guest.initial.name,
            initial_id,
            "--artifact",
            "inventory.py",
            "--artifact",
            "extra.bin",
            *inputs,
        ]
        if correction:
            args.extend(
                (
                    "--correction-worker",
                    guest.correction.name,
                    correction_id,
                )
            )
        monkeypatch.setattr(sys, "argv", [*args, *extra])
        code = cli.main()
        captured = capsys.readouterr()
        assert captured.err == ""
        return code, json.loads(captured.out)

    return invoke


@pytest.mark.parametrize("custom_image", [False, True])
def test_adaptive_cli_accepts_and_reports_allowlisted_evidence(
    adaptive_cli, adaptive_workers, custom_image
):
    guest = adaptive_workers
    image_args = []
    if custom_image:
        guest.options.image_digest = "sha256:" + "d" * 64
        image_args = ["--verifier-image-digest", guest.options.image_digest]
    private = "private guest stream data"
    guest.script(guest.initial, guest.good, session=private)
    guest.scripts[guest.initial.name] += (
        f"\nimport sys\nprint({private!r}, file=sys.stderr)"
    )
    code, result = adaptive_cli(
        *image_args,
        "--thinking",
        "default",
        "--profile",
        "python-lightweight",
        "--max-task-generated-tokens",
        "3",
        correction=True,
    )
    if custom_image:
        creates = [
            entry for entry in guest.client.call_args_list if entry.args[1] == "create"
        ]
        assert creates
        for entry in creates:
            assert entry.args[-7:] == (
                "--pull",
                "never",
                "--template",
                f"{guest.sandbox.TEMPLATE_REPO}@{guest.options.image_digest}",
                "--deny-network",
                "**",
                guest.sandbox.BUILTIN_KIT,
            )
        assert guest.issue.call_args.kwargs["environment"].image_digest == (
            guest.options.image_digest
        )
    assert code == 0 and result["status"] == "functional_checks_passed"
    assert result["verification_level"] == "shared_sandbox"
    assert result["independently_verified"] is False
    assert result["budgets"]["max_task_generated_tokens"] == 3
    assert result["budget_usage"]["generated_tokens"] == 3
    assert result["tokens"] == {
        "input": 1,
        "output": 2,
        "reasoning": 1,
        "cache_read": 0,
        "cache_write": 0,
    }
    (attempt,) = result["attempts"]
    assert attempt["agent"]["termination_reason"] == "completed"
    assert attempt["agent"]["protocol_complete"]
    assert attempt["agent"]["session_id_recorded"]
    assert attempt["agent_cleanup"]["complete"]
    digest = artifacts.artifact_set_digest(
        {"inventory.py": guest.good, "extra.bin": guest.extra}
    )
    assert result["accepted_artifact_sha256"] == digest == attempt["artifact_sha256"]
    assert [check["status"] for check in attempt["canonical"]] == ["passed", "passed"]
    assert all(
        check["artifact_sha256"] == digest
        and check["verification_level"] == "shared_sandbox"
        and check["independently_verified"] is False
        and check["cleanup"]["complete"]
        for check in attempt["canonical"]
    )
    assert all(
        entry["resolved"] and entry["journal_id"] for entry in result["lifecycle"]
    )
    assert result["lifecycle"][-1]["worker_completion"] == "removed"
    assert attempt["requirements"] == [] and not result["correction_occurred"]
    assert set(guest.identity) == {guest.initial.name, guest.correction.name}
    assert (guest.agent_dir / "AGENTS.md").is_file()
    assert private not in json.dumps(result)
    assert {"text_tail", "stderr_tail", "session_id"}.isdisjoint(attempt["agent"])
    assert {"stdout", "stderr"}.isdisjoint(attempt["canonical"][0]["operation"])
    assert "accepted_artifacts" not in result


def test_adaptive_cli_passes_requirements_and_correction_worker(
    adaptive_cli, adaptive_workers
):
    guest = adaptive_workers
    guest.script(guest.initial, guest.bad)
    code, result = adaptive_cli(correction=True)
    assert code == 0 and result["correction_occurred"]
    initial, correction = result["attempts"]
    (requirement,) = initial["requirements"]
    assert requirement["requirement_id"] == "good"
    assert requirement["status"] == "mismatch"
    assert correction["worker"]["sandbox_id"] == guest.correction.sandbox_id
    assert correction["agent"]["prior_task_generated_tokens"] == 3
    assert result["accepted_artifact_sha256"] == correction["artifact_sha256"]
    assert "private diagnostic" not in json.dumps(result)


def test_adaptive_cli_accepts_recovered_timeout(adaptive_cli, adaptive_workers):
    guest = adaptive_workers
    guest.script(guest.initial, guest.good, timeout=True)
    code, result = adaptive_cli()
    assert code == 0 and result["status"] == "recovered_artifacts_passed"
    assert result["accepted_artifact_sha256"] and result["usage_partial"]
    (attempt,) = result["attempts"]
    assert attempt["agent"]["termination_reason"] == "timeout"
    assert attempt["agent"]["returncode"] == -signal.SIGKILL
    assert not attempt["agent"]["protocol_complete"]
    assert attempt["recovery_cleanup"]["complete"]


@pytest.mark.parametrize(
    ("args", "message"),
    [
        (["--adaptive", "prompt"], "--adaptive requires --task"),
        (["prompt", "--thinking", "off"], "options require --adaptive"),
    ],
)
def test_adaptive_cli_rejects_wrong_mode(args, message, monkeypatch, capsys):
    run = Mock()
    monkeypatch.setattr(cli, "run", run)
    monkeypatch.setattr(sys, "argv", ["local-harness", *args])
    with pytest.raises(SystemExit) as exc:
        cli.main()
    assert exc.value.code == 2
    captured = capsys.readouterr()
    assert captured.out == "" and message in captured.err
    run.assert_not_called()


@pytest.mark.parametrize(
    ("args", "message"),
    [
        (["--sandbox", "local-worker"], "omit --sandbox and --workdir"),
        (["--timeout", "30"], "--timeout applies to prompt mode"),
        (["--initial-worker", "agent-worker"], "expected 2 arguments"),
        (["--correction-worker", "correction-worker", WORKER_ID], "distinct worker"),
        (["--artifact", "../candidate.py"], "artifact paths"),
        (["--artifact", "inventory.py"], "names must be unique"),
        (["--artifact", "hidden.txt"], "disjoint from verifier fixtures"),
        (["--starter", "missing.txt", "absent.txt"], "could not read"),
        (["--thinking", "off", "--model", "ollama/other"], "thinking off requires"),
        (["--max-steps", "0"], "positive 64-bit integer"),
        (["--verifier-image-digest", "python:latest"], "full sha256 digest"),
    ],
)
def test_adaptive_cli_rejects_invalid_input_before_sandbox(
    adaptive_cli, adaptive_workers, capsys, args, message
):
    with pytest.raises(SystemExit) as exc:
        adaptive_cli(*args)
    assert exc.value.code == 2
    captured = capsys.readouterr()
    assert captured.out == "" and message in captured.err
    adaptive_workers.client.assert_not_called()
    assert not adaptive_workers.launches


def test_adaptive_cli_rejects_invalid_worker_identity(
    adaptive_cli, adaptive_workers, capsys
):
    with pytest.raises(SystemExit) as exc:
        adaptive_cli(initial_id="not-an-id")
    assert exc.value.code == 2
    assert "recorded name, ID" in capsys.readouterr().err
    adaptive_workers.client.assert_not_called()


@pytest.mark.parametrize("role", ["initial", "correction"])
@pytest.mark.parametrize("invalid_first", [False, True])
def test_adaptive_cli_rejects_repeated_worker(
    adaptive_cli, adaptive_workers, capsys, monkeypatch, role, invalid_first
):
    worker = getattr(adaptive_workers, role)
    option = f"--{role}-worker"
    first = {f"{role}_id": "not-an-id"} if invalid_first else {}
    execute = Mock()
    monkeypatch.setattr(executor.TaskExecutor, "execute_adaptive", execute)
    with pytest.raises(SystemExit) as exc:
        adaptive_cli(option, worker.name, worker.sandbox_id, correction=True, **first)
    assert exc.value.code == 2
    assert f"{option} may only be specified once" in capsys.readouterr().err
    execute.assert_not_called()
    adaptive_workers.client.assert_not_called()


@pytest.mark.parametrize("task_options", [{"max_attempts": 1}, {"requirements": ()}])
def test_adaptive_cli_requires_task_to_allow_explicit_correction(
    adaptive_cli, adaptive_workers, capsys, task_options
):
    task = replace(adaptive_workers.task, **task_options)
    with pytest.raises(SystemExit) as exc:
        adaptive_cli(task=task, correction=True)
    assert exc.value.code == 2
    assert "--correction-worker requires" in capsys.readouterr().err
    adaptive_workers.client.assert_not_called()


@pytest.mark.parametrize("kind", ["oversized", "fifo"])
def test_adaptive_cli_rejects_unsuitable_fixture_files(
    adaptive_cli, adaptive_workers, tmp_path, capsys, kind
):
    source = tmp_path / "input"
    if kind == "fifo":
        os.mkfifo(source)
        message = "requires a regular host file"
    else:
        source.write_bytes(b"x" * (artifacts.MAX_BYTES + 1))
        message = "files may contain at most"
    with pytest.raises(SystemExit) as exc:
        adaptive_cli("--verifier-fixture", "cases.txt", str(source))
    assert exc.value.code == 2
    assert message in capsys.readouterr().err
    adaptive_workers.client.assert_not_called()


@pytest.mark.parametrize(
    ("name", "nonempty_artifact", "expected_status"),
    [
        ("cc", False, "functional_checks_passed"),
        ("ccc", False, "functional_checks_passed"),
        ("cccc", False, None),
        ("c" * 33, False, None),
        ("ccc", True, "verification_error"),
    ],
)
def test_adaptive_cli_checks_combined_verifier_payload(
    adaptive_cli,
    adaptive_workers,
    tmp_path,
    capsys,
    monkeypatch,
    name,
    nonempty_artifact,
    expected_status,
):
    guest = adaptive_workers
    fixtures = {"a": b"a" * artifacts.MAX_BYTES, "b": b"b" * artifacts.MAX_BYTES}
    fixtures[name] = b"c" * 4125
    options = []
    for entry, raw in fixtures.items():
        path = tmp_path / entry
        path.write_bytes(raw)
        options.extend(("--verifier-fixture", entry, str(path)))
    fixtures.update(guest.fixtures)
    fixture_only = artifact_runtime._stage_command(fixtures)
    assert sum(len(arg.encode("utf-8")) + 1 for arg in fixture_only.argv) == (
        MAX_ARGV_BYTES + len(name) - 36
    )
    # Each extra character in the fixture name adds one encoded argument byte.
    # The required artifact entries add another 33 bytes.
    minimum = dict.fromkeys(guest.paths, b"") | fixtures
    if expected_status is None:
        with pytest.raises(ValueError, match="argv exceeds the aggregate limit"):
            artifact_runtime._stage_command(minimum)
        execute = Mock()
        monkeypatch.setattr(executor.TaskExecutor, "execute_adaptive", execute)
        with pytest.raises(SystemExit) as exc:
            adaptive_cli(*options)
        assert exc.value.code == 2
        assert "argv exceeds the aggregate limit" in capsys.readouterr().err
        execute.assert_not_called()
        guest.client.assert_not_called()
        return

    command = artifact_runtime._stage_command(minimum)
    assert sum(len(arg.encode("utf-8")) + 1 for arg in command.argv) == (
        MAX_ARGV_BYTES + len(name) - 3
    )
    guest.extra = b"x" if nonempty_artifact else b""
    guest.script(guest.initial, b"")
    task = replace(
        guest.task,
        verification_commands=(
            python_requirement_command(
                "assert Path('inventory.py').read_bytes() == b''\n"
                "assert Path('extra.bin').read_bytes() == b''",
                setup="from pathlib import Path",
            ),
        ),
    )
    code, result = adaptive_cli(*options, task=task)
    assert result["status"] == expected_status
    if nonempty_artifact:
        assert code == 1 and result["failure"]["phase"] == "verifier_staging"
        assert guest.launches and not guest.creations
    else:
        assert code == 0
        assert result["accepted_artifact_sha256"] == artifacts.artifact_set_digest(
            dict.fromkeys(guest.paths, b"")
        )


@pytest.mark.parametrize("replace_at_open", [False, True])
def test_adaptive_cli_rejects_task_fifo_without_blocking(tmp_path, replace_at_open):
    task = tmp_path / "task"
    fifo = tmp_path / "fifo" if replace_at_open else task
    os.mkfifo(fifo)
    if replace_at_open:
        task.write_text("{}", encoding="utf-8")
    child = """
import os
import sys
from local_harness import cli

fifo, task = sys.argv[1:3]
if fifo:
    original_open = os.open

    def open_with_replacement(path, flags, *args, **kwargs):
        if path != task:
            return original_open(path, flags, *args, **kwargs)
        backup = task + ".regular"
        os.replace(task, backup)
        os.replace(fifo, task)
        try:
            return original_open(path, flags, *args, **kwargs)
        finally:
            os.replace(backup, task)

    os.open = open_with_replacement

def unexpected_executor(*args, **kwargs):
    raise AssertionError("invalid input reached the executor")

cli.TaskExecutor = unexpected_executor
sys.argv = [sys.argv[0], "--task", task, *sys.argv[3:]]
sys.exit(cli.main())
"""
    proc = subprocess.run(
        [
            sys.executable,
            "-c",
            child,
            str(fifo) if replace_at_open else "",
            str(task),
            "--adaptive",
            "--initial-worker",
            "agent-worker",
            WORKER_ID,
            "--artifact",
            "inventory.py",
        ],
        check=False,
        capture_output=True,
        timeout=5,
    )
    assert proc.returncode == 2
    assert not proc.stdout and b"task file must be a regular file" in proc.stderr


@pytest.mark.parametrize("extra_bytes", [0, 1])
def test_adaptive_cli_bounds_task_file_read(
    adaptive_cli, adaptive_workers, tmp_path, capsys, extra_bytes
):
    source = tmp_path / "bounded-task.json"
    data = json.dumps(asdict(adaptive_workers.task)).encode("utf-8")
    source.write_bytes(data.ljust(MAX_TASK_BYTES + extra_bytes, b" "))
    if extra_bytes:
        with pytest.raises(SystemExit) as exc:
            adaptive_cli(task=source)
        assert exc.value.code == 2
        assert "task file exceeds 1 MiB" in capsys.readouterr().err
        adaptive_workers.client.assert_not_called()
    else:
        code, result = adaptive_cli(task=source)
        assert code == 0 and result["status"] == "functional_checks_passed"


def test_adaptive_cli_defers_task_load_cancellation_to_executor(
    adaptive_cli, adaptive_workers, monkeypatch
):
    previous = signal.getsignal(signal.SIGTERM)
    original_load = cli.load_task

    def load_then_interrupt(*args, **kwargs):
        task = original_load(*args, **kwargs)
        signal.raise_signal(signal.SIGTERM)
        return task

    monkeypatch.setattr(cli, "load_task", load_then_interrupt)
    code, result = adaptive_cli()
    assert code == 130 and result["status"] == "cancelled" and result["cancelled"]
    adaptive_workers.client.assert_not_called()
    assert signal.getsignal(signal.SIGTERM) == previous


@pytest.mark.parametrize(
    ("missing_usage", "status", "exit_code"),
    [(False, "budget_exhausted", 4), (True, "budget_unavailable", 1)],
)
def test_adaptive_cli_reports_terminal_budget_outcomes(
    adaptive_cli, adaptive_workers, missing_usage, status, exit_code
):
    guest = adaptive_workers
    guest.script(guest.initial, guest.good, timeout=True)
    if missing_usage:
        guest.scripts[guest.initial.name] = guest.scripts[guest.initial.name].replace(
            '"reasoning": 1, ', ""
        )
    code, result = adaptive_cli("--max-steps", "1")
    assert code == exit_code and result["status"] == status
    assert result["accepted_artifact_sha256"] is None and not guest.creations
    if missing_usage:
        assert result["unavailable_budget"]["missing_token_fields"] == ["reasoning"]
        assert result["budget_usage"]["generated_tokens"] is None
    else:
        assert result["exhausted_budget"]["budget_type"] == "max_steps"
        assert result["exhausted_budget"]["boundary"] == "further_execution_blocked"


def test_adaptive_cli_reports_confirmed_mismatch(adaptive_cli, adaptive_workers):
    guest = adaptive_workers
    guest.script(guest.initial, guest.bad)
    code, result = adaptive_cli()
    assert code == 3 and result["status"] == "attempts_exhausted"
    assert result["attempts"][0]["canonical"][0]["status"] == "mismatch"
    assert result["accepted_artifact_sha256"] is None
    assert result["correction_blocked"] == "missing_worker"


def test_adaptive_cli_normalizes_operational_verification_failure(
    adaptive_cli, adaptive_workers
):
    private = "private probe exception and output"
    task = replace(
        adaptive_workers.task,
        verification_commands=(
            python_requirement_command(f"raise RuntimeError({private!r})"),
        ),
    )
    code, result = adaptive_cli(task=task)
    assert code == 1 and result["status"] == "verification_error"
    (check,) = result["attempts"][0]["canonical"]
    assert check["status"] == "operational_failure"
    assert result["failure"]["phase"] == "verifier_check"
    assert result["failure"]["reason"] == "verification probe raised an exception"
    assert private not in json.dumps(result)


def test_adaptive_cli_cancels_active_agent_and_restores_handler(
    adaptive_cli, adaptive_workers, monkeypatch
):
    previous = signal.getsignal(signal.SIGTERM)
    feed = runner.EventParser.feed

    def interrupt(parser, chunk):
        feed(parser, chunk)
        signal.raise_signal(signal.SIGTERM)

    monkeypatch.setattr(runner.EventParser, "feed", interrupt)
    code, result = adaptive_cli()
    assert code == 130 and result["status"] == "cancelled" and result["cancelled"]
    assert result["attempts"][0]["agent"]["termination_reason"] == "cancelled"
    assert result["attempts"][0]["agent_cleanup"]["complete"]
    assert not adaptive_workers.creations and result["accepted_artifact_sha256"] is None
    assert signal.getsignal(signal.SIGTERM) == previous


def test_adaptive_cli_reports_unaccepted_timeout(
    adaptive_cli, adaptive_workers, monkeypatch
):
    monkeypatch.setattr(
        adaptive_workers.sandbox, "provision", Mock(side_effect=DeadlineExpired)
    )
    code, result = adaptive_cli()
    assert code == 124 and result["status"] == "timeout"
    assert result["accepted_artifact_sha256"] is None and result["recovery_occurred"]
    assert result["failure"]["category"] == "DeadlineExpired"


def test_adaptive_cli_preserves_cleanup_failure_and_journal_gate(
    adaptive_cli, adaptive_workers
):
    guest = adaptive_workers
    guest.options.removal = "error"
    code, result = adaptive_cli()
    assert code == 1 and result["status"] == "cleanup_failed"
    assert result["primary_status"] == "verification_error"
    assert result["accepted_artifact_sha256"] is None
    assert result["attempts"][0]["canonical"][0]["status"] == "passed"
    entry = result["lifecycle"][-1]
    assert not entry["resolved"] and entry["issue_count"] > 0
    assert result["failure"]["phase"] == "verifier_cleanup"
    assert "synthetic disposal error" not in json.dumps(result)
    guest.client.reset_mock()
    code, blocked = adaptive_cli()
    assert code == 1 and blocked["status"] == "admission_failed"
    assert blocked["failure"]["reason"] == "lifecycle journal continuation blocked"
    guest.client.assert_not_called()


def test_adaptive_accepts_exact_initial_bytes_with_strict_disposal(adaptive_workers):
    guest = adaptive_workers
    result = guest.execute(
        settings=runtime_settings.RuntimeSettings(profile="python-lightweight")
    )
    assert result.status == "functional_checks_passed", result.error
    assert result.recovery_occurred and not result.correction_occurred
    assert (
        result.verification_level == "shared_sandbox"
        and not result.independently_verified
    )
    (attempt,) = result.attempts
    assert [entry.canonical_check for entry in attempt.canonical] == [1, 2]
    assert not attempt.requirements
    assert (
        attempt.agent.termination_reason == "completed" and attempt.agent.error is None
    )
    assert attempt.agent.protocol_complete and attempt.agent_cleanup.complete
    assert attempt.settings_cleanup.complete and attempt.starter_cleanup.complete
    assert attempt.recovery_cleanup.complete
    assert (guest.agent_dir / "AGENTS.md").read_bytes() == runtime_settings._read_asset(
        "python-lightweight", "AGENTS.md"
    )
    files = {"inventory.py": guest.good, "extra.bin": guest.extra}
    assert result.accepted_artifacts.files == files
    assert result.artifact_sha256 == artifacts.artifact_set_digest(files)
    assert all(
        check.artifact_sha256 == result.artifact_sha256 for check in attempt.canonical
    )
    assert all(entry.resolved for entry in result.lifecycle)
    assert [entry.worker_completion for entry in result.lifecycle] == [
        "stopped",
        "stopped",
        "removed",
        "removed",
    ]
    assert all(name not in guest.identity for name in guest.creations)
    assert not (guest.root / guest.correction.name / "benchmark-case").exists()
    assert result.tokens.output == 2 and result.budget_usage.generated_tokens == 3


@pytest.mark.parametrize("final_passes", [True, False])
def test_adaptive_targeted_correction_uses_fresh_worker_session_and_exact_snapshot(
    adaptive_workers, final_passes
):
    guest = adaptive_workers
    guest.script(guest.initial, guest.bad)
    guest.script(
        guest.correction, guest.good if final_passes else guest.bad, start=guest.bad
    )
    result = guest.execute(
        settings=runtime_settings.RuntimeSettings(profile="python-lightweight")
    )
    assert result.status == (
        "functional_checks_passed" if final_passes else "attempts_exhausted"
    )
    assert result.recovery_occurred and result.correction_occurred
    initial, correction = result.attempts
    assert initial.worker.sandbox_id != correction.worker.sandbox_id
    assert initial.agent.events.session_id != correction.agent.events.session_id
    assert initial.agent.prior_task_generated_tokens == 0
    assert correction.agent.prior_task_generated_tokens == 3
    assert result.tokens.output == 4 and result.budget_usage.generated_tokens == 6
    assert [check.status for check in initial.canonical] == ["mismatch", "passed"]
    assert [check.status for check in correction.canonical] == [
        "passed" if final_passes else "mismatch",
        "passed",
    ]
    assert initial.requirements[0].status == "mismatch"
    assert initial.requirements[0].artifact_sha256 == initial.artifact_sha256
    assert not correction.requirements
    assert len(guest.creations) == len(set(guest.creations)) == 5
    assert (result.accepted_artifacts is not None) is final_passes
    assert (initial.artifact_sha256 != correction.artifact_sha256) is final_passes
    assert correction.agent_cleanup.complete and correction.recovery_cleanup.complete
    assert (
        guest.root / guest.correction.name / "benchmark-case" / "AGENTS.md"
    ).read_bytes() == (guest.agent_dir / "AGENTS.md").read_bytes()
    prompt = guest.prompts[guest.correction.name]
    assert "Check 1: mismatch=exit_code" in prompt
    assert "good — Inventory handles valid data — mismatch" in prompt
    assert "private diagnostic" not in prompt and "hidden.txt" not in prompt
    assert "requirement:completed" not in prompt


@pytest.mark.parametrize("finish", [False, True])
def test_adaptive_accepts_an_eligible_timeout_with_original_evidence(
    adaptive_workers, finish
):
    guest = adaptive_workers
    guest.script(guest.initial, guest.good, timeout=True, finish=finish)
    result = guest.execute()
    assert result.status == "recovered_artifacts_passed", result.error
    assert result.accepted_artifacts.files["inventory.py"] == guest.good
    (attempt,) = result.attempts
    assert (
        attempt.agent.termination_reason == "timeout"
        and not attempt.agent.protocol_complete
    )
    assert attempt.agent.events.accepted_steps == int(finish)
    assert attempt.agent.returncode == -signal.SIGKILL
    assert attempt.agent.error is None
    assert attempt.agent_cleanup.complete
    assert result.usage_partial and not result.correction_occurred


@pytest.mark.parametrize("offset", [-0.001, 0, 0.001], ids=["before", "at", "after"])
@pytest.mark.parametrize("newline", [True, False], ids=["jsonl", "buffered-record"])
def test_adaptive_preserves_incomplete_stdout_at_the_deadline(
    adaptive_workers, monkeypatch, offset, newline
):
    guest = adaptive_workers
    guest.script(guest.initial, guest.good, finish=False)
    if not newline:
        guest.scripts[guest.initial.name] = guest.scripts[guest.initial.name].replace(
            ", flush=True)", ", end='', flush=True)"
        )
    chunks = runner.chunks

    def time_stdout_eof(proc, deadline, cancel, **kwargs):
        with closing(chunks(proc, deadline, cancel, **kwargs)) as stream:
            for stdout, chunk in stream:
                if stdout and not chunk:
                    # The child exited on its own. Move the clock only while the
                    # runner handles the actual EOF, independent of OS timing.
                    assert proc.wait(timeout=1) == 0
                    with monkeypatch.context() as eof:
                        eof.setattr(time, "monotonic", lambda: deadline + offset)
                        yield stdout, chunk
                else:
                    yield stdout, chunk

    monkeypatch.setattr(runner, "chunks", time_stdout_eof)
    result = guest.execute()
    (attempt,) = result.attempts
    agent = attempt.agent
    assert agent.returncode == 0
    assert agent.events.session_id == f"session-{guest.initial.name}"
    assert agent.events.protocol_error is None and not agent.protocol_complete
    assert attempt.agent_cleanup.complete
    assert agent.termination_reason == ("invalid_output" if offset < 0 else "timeout")
    assert result.status == ("agent_failed" if offset < 0 else "timeout")
    assert agent.error == "stdout ended without a complete OpenCode session"
    assert not result.recovery_occurred and result.accepted_artifacts is None
    assert not guest.creations


def test_adaptive_timeout_without_reported_generation_cannot_authorize_correction(
    adaptive_workers,
):
    guest = adaptive_workers
    guest.script(guest.initial, guest.bad, timeout=True, finish=False)
    result = guest.execute()
    assert result.status == "attempts_exhausted"
    assert result.correction_blocked == "insufficient_timeout_evidence"
    assert result.recovery_occurred and not result.correction_occurred
    assert result.accepted_artifacts is None


def test_adaptive_timeout_with_positive_evidence_can_correct(adaptive_workers):
    guest = adaptive_workers
    guest.script(guest.initial, guest.bad, timeout=True)
    result = guest.execute()
    assert result.status == "functional_checks_passed"
    assert result.attempts[0].agent.termination_reason == "timeout"
    assert result.attempts[1].agent.prior_task_generated_tokens == 3
    assert result.correction_occurred and result.usage_partial


def test_adaptive_accepts_latest_snapshot_after_correction_timeout(adaptive_workers):
    guest = adaptive_workers
    guest.script(guest.initial, guest.bad)
    guest.script(guest.correction, guest.good, timeout=True, start=guest.bad)
    result = guest.execute()
    assert result.status == "recovered_artifacts_passed"
    initial, correction = result.attempts
    assert initial.artifact_sha256 != correction.artifact_sha256
    assert correction.agent.termination_reason == "timeout"
    assert result.accepted_artifacts.files["inventory.py"] == guest.good
    assert result.accepted_artifacts.sha256 == correction.artifact_sha256


def test_adaptive_timeout_cannot_hide_a_client_failure(adaptive_workers, monkeypatch):
    guest = adaptive_workers
    guest.scripts[guest.initial.name] += "\nraise SystemExit(7)"
    chunks = runner.chunks

    def delayed_completion(proc, deadline, cancel, **kwargs):
        yield from chunks(proc, deadline, cancel, **kwargs)
        time.sleep(remaining(deadline, cancel))
        remaining(deadline, cancel)

    monkeypatch.setattr(runner, "chunks", delayed_completion)
    result = guest.execute()
    assert result.status == "timeout"
    assert result.attempts[0].agent.protocol_complete
    assert result.attempts[0].agent.returncode == 7
    assert not result.recovery_occurred and result.accepted_artifacts is None


@pytest.mark.parametrize(
    ("command", "reason"),
    [
        (
            VerificationCommand(
                ("/usr/local/bin/python3", "-I", "-B", "-c", "raise SystemExit(1)")
            ),
            "verification completion could not be confirmed",
        ),
        (
            python_requirement_command("raise RuntimeError('private exception')"),
            "verification probe raised an exception",
        ),
    ],
)
def test_adaptive_canonical_operational_failure_does_not_authorize_correction(
    adaptive_workers, command, reason
):
    guest = adaptive_workers
    result = guest.execute(task=replace(guest.task, verification_commands=(command,)))
    assert result.status == "verification_error"
    assert result.attempts[0].canonical[0].execution_outcome == "operational_failure"
    assert result.recovery_occurred and not result.correction_occurred
    assert result.accepted_artifacts is None
    assert result.failure.phase == "verifier_check"
    assert result.failure.operation == "run canonical check"
    assert result.failure.category == "VerificationResult"
    assert result.failure.reason == reason
    assert result.failure.operation_timeout_seconds == command.timeout_seconds


@pytest.mark.parametrize(
    ("failure", "phase", "operation", "category", "reason"),
    [
        (
            "kit",
            "verifier_provisioning",
            "audit offline worker",
            "PilotFailure",
            "unexpected built-in kit for offline verifier",
        ),
        (
            "client",
            "verifier_provisioning",
            "audit offline worker",
            "CalledProcessError",
            "subprocess exited unsuccessfully",
        ),
        (
            "digest",
            "verifier_staging",
            "stage files and validate digest",
            "PilotFailure",
            "staged artifact and fixture digest does not match",
        ),
        (
            "admission",
            "verifier_admission",
            "issue staging admission",
            "ValueError",
            "operation inputs or evidence were invalid",
        ),
    ],
)
def test_adaptive_reports_verifier_failure_without_private_data(
    adaptive_workers,
    adaptive_example,
    monkeypatch,
    capsys,
    failure,
    phase,
    operation,
    category,
    reason,
):
    guest = adaptive_workers
    private = "private verifier diagnostic"
    if failure == "kit":
        inspect = guest.sandbox.inspect_sandbox_report

        def unexpected_kit(*args, **kwargs):
            return {**inspect(*args, **kwargs), "kits": [private]}

        monkeypatch.setattr(guest.sandbox, "inspect_sandbox_report", unexpected_kit)
    elif failure == "client":
        monkeypatch.setattr(
            guest.sandbox,
            "configure_workload",
            Mock(
                side_effect=subprocess.CalledProcessError(
                    1,
                    ["sbx", private],
                    output=private,
                    stderr=private,
                )
            ),
        )
    elif failure == "digest":
        stage = artifact_runtime._stage_artifacts

        def incorrect_digest(*args, **kwargs):
            guest.options.stage = "digest"
            return stage(*args, **kwargs)

        monkeypatch.setattr(artifact_runtime, "_stage_artifacts", incorrect_digest)
    else:
        guest.issue.side_effect = ValueError(private)

    result = guest.execute()
    assert result.status == "verification_error" and result.error == reason
    assert result.recovery_occurred and not result.attempts[0].canonical
    assert result.lifecycle[-1].resolved and guest.creations[0] not in guest.identity
    diagnostic = result.failure
    assert (
        diagnostic.phase,
        diagnostic.operation,
        diagnostic.category,
        diagnostic.reason,
    ) == (
        phase,
        operation,
        category,
        reason,
    )
    assert 0 < diagnostic.task_remaining_seconds <= guest.task.task_timeout_seconds
    if failure == "digest":
        assert (
            diagnostic.operation_timeout_seconds
            == artifact_runtime._stage_command({}).timeout_seconds
        )

    example, _, _ = adaptive_example
    example.print_result(result)
    printed = capsys.readouterr().out
    assert (
        f"phase={phase}, operation={operation}, category={category}, reason={reason}"
        in printed
    )
    assert "task_remaining=" in printed
    assert private not in printed
    assert "unconfirmed digest" not in printed


@pytest.mark.parametrize("scenario", ["missing", "stale", "inconclusive"])
def test_adaptive_requires_current_definitive_requirements(
    adaptive_workers, monkeypatch, scenario
):
    guest = adaptive_workers
    guest.script(guest.initial, guest.bad)
    task = guest.task
    if scenario == "missing":
        task = replace(task, requirements=())
    elif scenario == "stale":
        method = artifact_runtime._PreparedVerifier.verify_requirement

        def stale(*args):
            return replace(method(*args), artifact_sha256="0" * 64)

        monkeypatch.setattr(
            artifact_runtime._PreparedVerifier, "verify_requirement", stale
        )
    else:
        task = replace(
            task,
            requirements=(
                replace(
                    task.requirements[0],
                    command=python_requirement_command("raise RuntimeError()"),
                ),
            ),
        )
    result = guest.execute(task=task)
    assert result.status == (
        "attempts_exhausted" if scenario == "missing" else "verification_error"
    )
    assert result.correction_blocked == "requirement_evidence"
    assert not result.correction_occurred and result.accepted_artifacts is None


@pytest.mark.parametrize("worker_available", [True, False])
def test_adaptive_honors_worker_availability_and_attempt_cap(
    adaptive_workers, worker_available
):
    guest = adaptive_workers
    guest.script(guest.initial, guest.bad)
    result = guest.execute(
        correction_worker=guest.correction if worker_available else None,
        task=replace(guest.task, max_attempts=1 if worker_available else 2),
    )
    assert result.status == "attempts_exhausted"
    assert result.correction_blocked == (
        "attempt_limit" if worker_available else "missing_worker"
    )
    assert len(guest.creations) == 2
    assert not result.correction_occurred and result.accepted_artifacts is None


@pytest.mark.parametrize(
    "boundary",
    ["before_staging", "after_agent"],
)
def test_adaptive_cancellation_at_transitions(adaptive_workers, monkeypatch, boundary):
    guest = adaptive_workers
    if boundary == "before_staging":
        guest.cancel.set()
    else:
        stop = runner.stop_execution

        def cancel_after_stop(*args, **kwargs):
            receipt = stop(*args, **kwargs)
            guest.cancel.set()
            return receipt

        monkeypatch.setattr(runner, "stop_execution", cancel_after_stop)
    result = guest.execute()
    assert result.status == "cancelled" and result.cancelled
    assert result.accepted_artifacts is None
    if boundary == "before_staging":
        assert not guest.launches
    else:
        assert not result.recovery_occurred


@pytest.mark.parametrize("check", ["canonical", "requirement"])
@pytest.mark.parametrize(
    "operational_failure", [False, True], ids=["completed-probe", "failed-probe"]
)
@pytest.mark.parametrize(
    ("status", "category", "reason"),
    [
        ("cancelled", "Cancelled", "cancellation requested"),
        ("timeout", "DeadlineExpired", "operation deadline expired"),
    ],
)
def test_adaptive_reports_interruption_after_verifier_removal(
    adaptive_workers, monkeypatch, check, operational_failure, status, category, reason
):
    guest = adaptive_workers
    task = guest.task
    before_correction = check == "requirement"
    if before_correction:
        guest.script(guest.initial, guest.bad)
    if operational_failure:
        command = python_requirement_command("raise RuntimeError('private exception')")
        if before_correction:
            (requirement,) = task.requirements
            task = replace(task, requirements=(replace(requirement, command=command),))
        else:
            task = replace(
                task, verification_commands=(task.verification_commands[0], command)
            )
    verifier_count = 3 if before_correction else 2
    dispose = artifact_runtime._dispose

    with monkeypatch.context() as boundary:

        def interrupt_after_dispose(*args):
            dispose(*args)
            if len(guest.creations) == verifier_count:
                if status == "cancelled":
                    guest.cancel.set()
                else:
                    expired = time.monotonic() + guest.task.task_timeout_seconds
                    boundary.setattr(time, "monotonic", lambda: expired)

        boundary.setattr(artifact_runtime, "_dispose", interrupt_after_dispose)
        result = guest.execute(task=task)

    assert result.status == status
    assert result.cancelled is (status == "cancelled")
    assert result.accepted_artifacts is None and not result.correction_occurred
    (attempt,) = result.attempts
    assert len(attempt.canonical) == 2
    assert len(attempt.requirements) == int(before_correction)
    probe = attempt.requirements[-1] if before_correction else attempt.canonical[-1]
    if operational_failure:
        assert probe.status == probe.execution_outcome == "operational_failure"
    else:
        assert probe.status == ("mismatch" if before_correction else "passed")
    assert len(guest.creations) == verifier_count
    assert all(worker not in guest.identity for worker in guest.creations)
    assert all(entry.resolved for entry in result.lifecycle)
    assert result.failure.phase == "verifier_cleanup"
    assert result.failure.operation == "check after verifier removal"
    assert result.failure.category == category
    assert result.failure.reason == reason
    assert result.failure.operation_timeout_seconds is None
    if status == "timeout":
        assert result.failure.task_remaining_seconds == 0


def test_adaptive_task_deadline_includes_verifier_provisioning(
    adaptive_workers, monkeypatch
):
    guest = adaptive_workers
    provision = guest.sandbox.provision

    def exhausted_at_provision(deadline, *args, **kwargs):
        assert deadline < time.monotonic() + 2
        time.sleep(max(0, deadline - time.monotonic()))
        return provision(deadline, *args, **kwargs)

    monkeypatch.setattr(guest.sandbox, "provision", exhausted_at_provision)
    result = guest.execute(task=replace(guest.task, task_timeout_seconds=1.5))
    assert result.status == "timeout"
    assert result.failure.phase == "verifier_provisioning"
    assert result.failure.category == "DeadlineExpired"
    assert result.failure.task_remaining_seconds == 0
    assert result.recovery_occurred and result.accepted_artifacts is None
    assert not guest.creations


@pytest.mark.parametrize("limit", [3, 5, 6])
def test_adaptive_shares_task_generation_and_accepts_exact_terminal_limit(
    adaptive_workers, limit
):
    guest = adaptive_workers
    guest.script(guest.initial, guest.bad)
    config = runner.RunnerConfig(
        budgets=executor.BudgetLimits(max_task_generated_tokens=limit)
    )
    result = guest.execute(config=config)
    assert result.status == (
        "functional_checks_passed" if limit == 6 else "budget_exhausted"
    )
    assert result.correction_occurred is (limit > 3)
    assert result.budget_usage.generated_tokens == (6 if limit > 3 else 3)
    assert (result.accepted_artifacts is not None) is (limit == 6)
    if limit < 6:
        assert result.exhausted_budget.budget_type == "max_task_generated_tokens"
    if limit == 5:
        assert (
            not result.attempts[1].canonical
            and result.attempts[1].artifact_sha256 is None
        )


@pytest.mark.parametrize("failure", ["agent", "recovery", "disposal"])
def test_adaptive_incomplete_lifecycle_blocks_progress(
    adaptive_workers, benchmark_modules, failure
):
    guest = adaptive_workers
    _, output, _, _ = benchmark_modules
    if failure == "disposal":
        guest.options.removal = "error"
    else:
        guest.options.failed_receipt = failure
    result = guest.execute()
    assert result.status == "cleanup_failed"
    assert result.accepted_artifacts is None and not result.correction_occurred
    assert not result.lifecycle[-1].resolved and result.lifecycle[-1].issues
    assert result.recovery_occurred is (failure == "disposal")
    assert len(guest.creations) == (1 if failure == "disposal" else 0)
    if failure == "disposal":
        assert guest.creations[0] in guest.identity
    # The task cannot bypass the shared journal's unresolved operation on reentry.
    launches = list(guest.launches)
    guest.client.reset_mock()
    with output.benchmark_lock(resolving=True) as journal:
        records = {
            name: journal.read(name) for name in journal.names() if name != "lock"
        }
    blocked = guest.execute()
    assert blocked.status == "admission_failed"
    assert blocked.failure.phase == "journal_gate"
    assert blocked.failure.operation == "check lifecycle journal"
    assert blocked.failure.category == "PilotFailure"
    assert blocked.failure.reason == "lifecycle journal continuation blocked"
    assert blocked.error == blocked.failure.reason
    assert not blocked.attempts and not blocked.lifecycle
    assert guest.launches == launches
    guest.client.assert_not_called()
    with (
        pytest.raises(
            guest.sandbox.PilotFailure, match="unresolved benchmark operation"
        ),
        output.benchmark_lock(),
    ):
        pytest.fail("unresolved cleanup permitted continuation")
    with output.benchmark_lock(resolving=True) as journal:
        assert {
            name: journal.read(name) for name in journal.names() if name != "lock"
        } == records


def test_adaptive_rejects_repeated_session_even_on_distinct_workers(adaptive_workers):
    guest = adaptive_workers
    guest.script(guest.initial, guest.bad, session="repeated")
    guest.script(guest.correction, guest.good, start=guest.bad, session="repeated")
    result = guest.execute()
    assert result.status == "agent_failed"
    assert result.correction_occurred and result.artifact_sha256 is None
    assert result.accepted_artifacts is None
    assert "fresh session" in result.error


def test_adaptive_rejects_same_worker_id_without_touching_sandbox(adaptive_workers):
    guest = adaptive_workers
    with pytest.raises(ValueError, match="distinct"):
        guest.execute(correction_worker=replace(guest.correction, sandbox_id=WORKER_ID))
    guest.client.assert_not_called()


def test_adaptive_preserves_unknown_generation_and_refuses_recovery(adaptive_workers):
    guest = adaptive_workers
    guest.scripts[guest.initial.name] = guest.scripts[guest.initial.name].replace(
        '"reasoning": 1, ', ""
    )
    result = guest.execute()
    assert result.status == "budget_unavailable"
    assert result.tokens.reasoning is None and result.observed_tokens.output == 2
    assert result.budget_usage.generated_tokens is None and result.usage_partial
    assert not result.recovery_occurred and result.accepted_artifacts is None
    assert len(result.lifecycle) == 1 and result.lifecycle[0].resolved


def test_adaptive_requires_safe_staging_before_configured_launch(adaptive_workers):
    guest = adaptive_workers
    guest.agent_dir.mkdir()
    (guest.agent_dir / "inventory.py").write_bytes(b"existing workspace")
    result = guest.execute()
    assert result.status == "staging_failed"
    assert guest.launches == [("stage", guest.initial.name)]
    assert result.attempts[0].starter_cleanup.complete
    assert result.attempts[0].agent is None


def test_legacy_task_executes_in_place_without_adaptive_operations(adaptive_workers):
    guest = adaptive_workers
    guest.agent_dir.mkdir()
    for name, raw in guest.starters.items():
        (guest.agent_dir / name).write_bytes(raw)
    command = python_requirement_command("assert True")
    task = replace(guest.task, verification_commands=(command,))
    result = executor.TaskExecutor(
        runner.RunnerConfig(
            sandbox=guest.initial.name,
            sandbox_id=guest.initial.sandbox_id,
            workdir=artifact_runtime._CASE,
        )
    ).execute(task)
    assert result.status == "functional_checks_passed"
    assert result.attempts[0].agent.sandbox_stop == "not_requested"
    assert result.attempts[0].verification[0].sandbox_stop == "not_requested"
    assert guest.launches == [
        ("legacy-agent", guest.initial.name),
        ("verification", guest.initial.name),
    ]
    assert not guest.creations


@pytest.fixture
def adaptive_example(benchmark_modules, monkeypatch):
    example_path = RESULTS.parent / "examples" / "adaptive_ornith.py"
    spec = importlib.util.spec_from_file_location("adaptive_ornith", example_path)
    example = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(example)
    _, output, _, _ = benchmark_modules
    execute = Mock(
        return_value=executor.AdaptiveResult("example", runner.BudgetLimits())
    )
    monkeypatch.setattr(
        example, "TaskExecutor", Mock(return_value=Mock(execute_adaptive=execute))
    )
    return example, output, execute


def script_example_provisioning(monkeypatch, sandbox, failure=None, identified=True):
    def provision(deadline, workers, role, network):
        name = f"example-{role}"
        state = {"role": role}
        sandbox.reserve_worker(name, workers, state, expected_image=sandbox.IMAGE)
        state["creation_attempted"] = True
        if role == "initial" or identified:
            state["sandbox_id"] = WORKER_ID if role == "initial" else OTHER_ID
            sandbox.enroll(name, state, phase="identified")
        else:
            state["creation_unconfirmed"] = "synthetic ambiguous creation"
        if role == "correction" and failure is not None:
            raise failure
        return name

    def stop(name, workers):
        assert workers[name]["sandbox_id"] in (WORKER_ID, OTHER_ID)
        workers[name]["final_state"] = "stopped"

    monkeypatch.setattr(sandbox, "check_daemon", Mock())
    monkeypatch.setattr(sandbox, "offline_create_args", Mock())
    monkeypatch.setattr(sandbox, "provision", provision)
    monkeypatch.setattr(sandbox, "stop", stop)


@pytest.mark.parametrize(
    ("failure", "identified"),
    [
        (None, True),
        (lifecycle.PilotFailure("synthetic ambiguous creation"), False),
        (OSError("synthetic configuration failure"), True),
        (KeyboardInterrupt(), True),
    ],
    ids=["success", "partial", "oserror", "interrupt"],
)
def test_adaptive_example_reports_provisioning_journal_and_recorded_workers(
    adaptive_example, monkeypatch, capsys, failure, identified
):
    example, output, execute = adaptive_example
    script_example_provisioning(monkeypatch, example.sandbox, failure, identified)
    if failure is None:
        execute.return_value.accepted_artifacts = artifact_runtime.ArtifactSnapshot(
            {"calculator.py": b"synthetic"}
        )
        execute.return_value.status = "functional_checks_passed"
        assert example.main() == 0
        execute.assert_called_once()
    else:
        with pytest.raises(type(failure)) as caught:
            example.main()
        assert caught.value is failure
        execute.assert_not_called()

    with output.benchmark_lock(resolving=True) as journal:
        (entry,) = [name for name in journal.names() if name.endswith(".finish.json")]
        record = journal.read_json(entry)
    assert record["outcome"] == (
        "returned" if failure is None else type(failure).__name__
    )
    assert record["workers"]["example-initial"]["sandbox_id"] == WORKER_ID
    assert record["workers"]["example-correction"].get("sandbox_id") == (
        OTHER_ID if identified else None
    )

    printed = capsys.readouterr().out
    if identified:
        assert f"example-correction, ID {OTHER_ID}, state stopped" in printed
    else:
        assert "example-correction, ID unavailable" in printed
        assert "example-correction, ID unavailable, state unavailable" in printed
    assert f"Provisioning journal {entry.removesuffix('.finish.json')}" in printed
    assert f"example-initial, ID {WORKER_ID}, state stopped" in printed
    assert "state removed" not in printed


def test_adaptive_example_provisions_both_agents(
    adaptive_example, artifact_workers, monkeypatch, capsys
):
    example, output, _ = adaptive_example
    guest = artifact_workers
    monkeypatch.setattr(guest.sandbox, "configure_workload", Mock())

    workers = example.provision_agents()
    assert [worker.name for worker in workers] == guest.creations
    printed = capsys.readouterr().out
    with output.benchmark_lock() as journal:
        ((prefix, names),) = lifecycle.journal_operations(journal).items()
        terminal, reservations, _, completion = lifecycle.operation_records(
            journal, prefix, names
        )
    assert terminal["outcome"] == "returned" and not terminal["issues"]
    assert completion == "stopped" and len(terminal["reservations"]) == 6
    assert f"Provisioning journal {prefix}" in printed
    for worker in workers:
        assert reservations[worker.name] == (worker.image_digest, worker.sandbox_id)
        assert guest.identity[worker.name] == worker.sandbox_id
        assert f"{worker.name}, ID {worker.sandbox_id}, state stopped" in printed


@pytest.mark.parametrize("phase", ["provision", "identified"])
@pytest.mark.parametrize("error", [OSError, KeyboardInterrupt])
def test_adaptive_example_reconciles_interrupted_enrollment(
    adaptive_example, artifact_workers, monkeypatch, capsys, phase, error
):
    example, output, execute = adaptive_example
    guest = artifact_workers
    configure = Mock()
    monkeypatch.setattr(guest.sandbox, "configure_workload", configure)
    failure = error("synthetic enrollment interruption")
    publish = output.OutputDirectory.publish_json
    interrupted = {}

    def interrupt_after_publication(journal, name, data):
        publish(journal, name, data)
        if (
            not interrupted
            and data.get("phase") == phase
            and data["worker"].startswith("orn-adapt-correction-")
        ):
            interrupted.update(data)
            raise failure

    with monkeypatch.context() as patch:
        patch.setattr(
            output.OutputDirectory, "publish_json", interrupt_after_publication
        )
        with pytest.raises(error) as caught:
            example.main()
    assert caught.value is failure
    execute.assert_not_called()
    configure.assert_called_once()

    initial = guest.creations[0]
    correction = interrupted["worker"]
    worker_id = interrupted["sandbox_id"]
    assert guest.creations == ([initial, correction] if worker_id else [initial])
    printed = capsys.readouterr().out
    with output.benchmark_lock(resolving=True) as journal:
        ((prefix, names),) = lifecycle.journal_operations(journal).items()
        finish = f"{prefix}.finish.json"
        terminal = journal.read_json(finish)
        reservations = sorted(name for name in names if ".worker-" in name)
        originals = {name: journal.read(name) for name in names}

    assert f"Provisioning journal {prefix}" in printed
    assert f"{initial}, ID {guest.identity[initial]}, state stopped" in printed
    assert (
        f"{correction}, ID {worker_id or 'unavailable'}, "
        f"state {'stopped' if worker_id else 'unavailable'}"
    ) in printed

    # Admission and the resolver must use the persisted set, even if a worker
    # has been removed. Valid evidence can then resolve the same journal.
    resolver = prepare_operation_resolution(monkeypatch, prefix)
    guest.identity[correction] = OTHER_ID
    with pytest.raises(guest.sandbox.PilotFailure, match="unconfirmed identity"):
        resolver.main()
    if worker_id is None:
        del guest.identity[correction]
    else:
        guest.identity[correction] = worker_id

    guest.client.reset_mock()
    with pytest.raises(
        guest.sandbox.PilotFailure, match="unresolved benchmark operation"
    ):
        example.provision_agents()
    guest.client.assert_not_called()

    assert terminal["outcome"] == error.__name__
    assert any(
        f"{phase} enrollment interrupted" in issue for issue in terminal["issues"]
    )
    assert terminal["reservations"] == reservations
    assert terminal["workers"].keys() == {initial, correction}
    assert terminal["workers"][correction].get("sandbox_id") == worker_id
    assert terminal["workers"][correction].get("final_state") == (
        "stopped" if worker_id else None
    )
    resolver.main()
    with output.benchmark_lock() as journal:
        assert all(journal.read(name) == raw for name, raw in originals.items())
        assert journal.exists(f"{prefix}.resolution.json")
    new_workers = example.provision_agents()
    assert {initial, correction}.isdisjoint(worker.name for worker in new_workers)


def test_interrupted_enrollment_restores_durable_identity_without_cleanup_evidence(
    benchmark_modules, monkeypatch
):
    _, output, sandbox, _ = benchmark_modules
    publish = output.OutputDirectory.publish_json
    failure = KeyboardInterrupt("synthetic enrollment interruption")
    worker = "pending-worker"

    def interrupt_identity(journal, name, data):
        publish(journal, name, data)
        if data.get("phase") == "identified":
            raise failure

    monkeypatch.setattr(output.OutputDirectory, "publish_json", interrupt_identity)
    state = {"expected_image": sandbox.IMAGE}
    with (
        pytest.raises(KeyboardInterrupt) as caught,
        lifecycle.operation("create worker"),
    ):
        lifecycle.enroll(worker, state, phase="create")
        lifecycle.enroll(worker, {**state, "sandbox_id": WORKER_ID}, phase="identified")
    assert caught.value is failure
    with output.benchmark_lock(resolving=True) as journal:
        ((prefix, names),) = lifecycle.journal_operations(journal).items()
        terminal, reservations, _, _ = lifecycle.operation_records(
            journal, prefix, names
        )
    assert reservations == {worker: (sandbox.IMAGE, WORKER_ID)}
    assert terminal["workers"][worker] == {
        "expected_image": sandbox.IMAGE,
        "sandbox_id": WORKER_ID,
    }


@pytest.mark.parametrize("published", [False, True], ids=["unpublished", "unreadable"])
def test_adaptive_example_fails_closed_when_enrollment_cannot_be_confirmed(
    adaptive_example, artifact_workers, monkeypatch, capsys, published
):
    example, output, _ = adaptive_example
    guest = artifact_workers
    monkeypatch.setattr(guest.sandbox, "configure_workload", Mock())
    failure = OSError("synthetic enrollment error")
    publish = output.OutputDirectory.publish_json
    read_json = output.OutputDirectory.read_json
    interrupted = {}

    def interrupt_publication(journal, name, data):
        if data.get("phase") == "provision" and data["worker"].startswith(
            "orn-adapt-correction-"
        ):
            interrupted.update(worker=data["worker"], name=name)
            if published:
                publish(journal, name, data)
            raise failure
        publish(journal, name, data)

    def read_reservation(journal, name, *args):
        if name == interrupted.get("name"):
            raise OSError("synthetic journal read error")
        return read_json(journal, name, *args)

    with monkeypatch.context() as patch:
        patch.setattr(output.OutputDirectory, "publish_json", interrupt_publication)
        if published:
            patch.setattr(output.OutputDirectory, "read_json", read_reservation)
        with pytest.raises(OSError) as caught:
            example.provision_agents()
    assert caught.value is failure
    with output.benchmark_lock(resolving=True) as journal:
        ((prefix, names),) = lifecycle.journal_operations(journal).items()
        terminal, reservations, _, _ = lifecycle.operation_records(
            journal, prefix, names
        )
    printed = capsys.readouterr().out
    assert f"Provisioning journal {prefix}" in printed
    if published:
        assert terminal is None
        assert reservations[interrupted["worker"]] == (guest.sandbox.IMAGE, None)
        assert any("finalization incomplete" in note for note in failure.__notes__)
    else:
        assert terminal["outcome"] == "OSError"
        assert reservations.keys() == set(guest.creations)
        assert interrupted["worker"] not in printed
    with pytest.raises(
        guest.sandbox.PilotFailure, match="unresolved benchmark operation"
    ):
        example.provision_agents()
    prepare_operation_resolution(monkeypatch, prefix).main()
    with output.benchmark_lock() as journal:
        assert journal.exists(f"{prefix}.resolution.json")


def test_adaptive_example_keeps_provisioning_error_if_reporting_fails(
    adaptive_example, monkeypatch
):
    example, _, execute = adaptive_example
    failure = OSError("synthetic provisioning error")
    script_example_provisioning(monkeypatch, example.sandbox, failure)
    monkeypatch.setattr(
        example,
        "print_workers",
        Mock(side_effect=BrokenPipeError("synthetic output error")),
    )
    with pytest.raises(OSError) as caught:
        example.main()
    assert caught.value is failure
    assert any(
        "provisioning diagnostics interrupted" in note for note in failure.__notes__
    )
    execute.assert_not_called()


@pytest.mark.parametrize("error", [OSError, KeyboardInterrupt])
def test_adaptive_example_keeps_provisioning_error_with_closed_stdout(
    adaptive_example, monkeypatch, error
):
    example, output, execute = adaptive_example
    failure = error("synthetic provisioning error")
    failure.add_note("synthetic provisioning evidence")
    script_example_provisioning(monkeypatch, example.sandbox, failure)

    stdout = StringIO()
    stdout.close()
    with monkeypatch.context() as patch:
        patch.setattr(sys, "stdout", stdout)
        with pytest.raises(error) as caught:
            example.main()

    assert caught.value is failure
    assert "provisioning diagnostics interrupted: ValueError" in failure.__notes__
    execute.assert_not_called()
    with output.benchmark_lock(resolving=True) as journal:
        ((prefix, names),) = lifecycle.journal_operations(journal).items()
        terminal, reservations, _, _ = lifecycle.operation_records(
            journal, prefix, names
        )
    assert terminal["outcome"] == error.__name__
    assert terminal["issues"] == ["synthetic provisioning evidence"]
    assert reservations == {
        "example-initial": (example.sandbox.IMAGE, WORKER_ID),
        "example-correction": (example.sandbox.IMAGE, OTHER_ID),
    }


def test_adaptive_example_identifies_canonical_probe_exception(
    adaptive_workers, adaptive_example, monkeypatch, capsys
):
    guest = adaptive_workers
    example, _, execute = adaptive_example
    command = python_requirement_command(
        "raise RuntimeError('private probe exception')"
    )
    execute.return_value = guest.execute(
        task=replace(guest.task, verification_commands=(command,))
    )
    result = execute.return_value
    (attempt,) = result.attempts
    (check,) = attempt.canonical
    assert result.status == "verification_error" and check.completion == "exception"
    assert "private probe exception" in check.operation.stderr
    script_example_provisioning(monkeypatch, example.sandbox)
    assert example.main() == 1
    printed = capsys.readouterr().out
    assert "Outcome verification_error" in printed
    assert "canonical check 1" in printed
    assert "execution=operational_failure" in printed
    assert f"operation=mismatch, returncode={check.operation.returncode}" in printed
    assert "completion=exception" in printed
    assert f"artifact={check.artifact_sha256}" in printed
    assert f"worker_id={check.operation.sandbox_id}, cleanup=confirmed" in printed
    disposal = result.lifecycle[-1]
    assert disposal.worker_completion == "removed" and disposal.resolved
    assert f"Journal {disposal.journal_id}" in printed
    assert "required_state=removed, resolved=True" in printed
    assert f"ID {check.operation.sandbox_id}, state removed" in printed
    assert "verification_level=shared_sandbox, independently_verified=False" in printed
    assert "private probe exception" not in printed
    assert "requirement:exception" not in printed
