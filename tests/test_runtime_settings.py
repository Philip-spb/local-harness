import base64
import copy
import hashlib
import json
import multiprocessing
import os
import pickle
import subprocess
import sys
import time
import tomllib
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from pathlib import Path
from threading import Barrier, Event
from unittest.mock import Mock

import pytest
from test_runner import step

from local_harness import runner, runtime_settings, verification
from local_harness.artifact_transport import MAX_ARTIFACT_BYTES, artifact_arguments
from local_harness.preflight import PreflightError
from local_harness.process import CleanupCapture, CleanupReceipt, kill_and_reap
from local_harness.runner import RunnerConfig
from local_harness.runtime_settings import RuntimeSettings, stage_runtime_settings

ROOT = Path(__file__).resolve().parents[1]
PROFILE = ROOT / "profiles/python-lightweight/AGENTS.md"
OVERLAY = ROOT / "benchmark-results/ornith-no-thinking/opencode.json"
PROFILE_SHA = "76d750cff93d053bf72c2893cb7db7504c8a3edd399d9eff4e9c3b116171eafc"
SANDBOX_ID = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"


@pytest.fixture
def guest(tmp_path, monkeypatch):
    root = tmp_path.resolve()
    workspace = root / "workspace"
    workdir = workspace / "task"
    workdir.mkdir(parents=True)
    kit = root / "kit.json"
    kit.write_bytes((ROOT / "kits/opencode/opencode.json").read_bytes())
    home = root / "home"
    home.mkdir()
    config = RunnerConfig(
        sandbox="disposable", sandbox_id=SANDBOX_ID, workdir=str(workdir)
    )
    monkeypatch.setattr(runtime_settings, "_WORKSPACE", workspace)
    monkeypatch.setattr(
        runtime_settings,
        "_STAGE",
        runtime_settings._STAGE.replace("/opt/python-kit/opencode.json", str(kit))
        .replace("/etc/opencode", str(root / "managed"))
        .replace("/home/agent/workspace", str(workspace))
        .replace("/home/agent", str(home)),
    )
    inspect = Mock(return_value=SANDBOX_ID)
    monkeypatch.setattr(verification, "inspect_sandbox", inspect)
    monkeypatch.setattr(
        verification,
        "client_env",
        lambda: {"OPENCODE_CONFIG": str(kit), "HOME": str(home)},
    )

    popen = subprocess.Popen

    def launch(argv, **kwargs):
        assert argv[:3] == ["sbx", "--no-input", "exec"]
        if argv[3] == "--no-progress":
            assert argv[4] == "-w"
            assert argv[6:9] == ["--", config.sandbox, "/usr/local/bin/python3"]
            return popen([sys.executable, *argv[9:]], cwd=argv[5], **kwargs)
        assert argv[3] == "-w"
        assert argv[5:7] == [config.sandbox, "/usr/local/bin/python3"]
        return popen([sys.executable, *argv[7:]], cwd=argv[4], **kwargs)

    client = Mock(side_effect=launch)
    monkeypatch.setattr(verification.subprocess, "Popen", client)

    def stop(proc, name, sandbox_id, env, *, deadline=None):
        assert (name, sandbox_id) == (config.sandbox, SANDBOX_ID)
        errors = kill_and_reap(proc, "test client") if proc.poll() is None else []
        return CleanupReceipt(
            sandbox_id,
            identity_confirmed_before_stop=True,
            stop_command="succeeded",
            stopped_confirmed=True,
            zero_sessions_confirmed=True,
            termination_confirmed=True,
            client_reaped=proc.poll() is not None,
            errors=errors,
        )

    cleanup = Mock(side_effect=stop)
    monkeypatch.setattr(verification, "stop_execution", cleanup)
    return config, workdir, kit, inspect, client, cleanup


@pytest.fixture
def configured_guest(guest, monkeypatch):
    _, workdir, _, _, _, cleanup = guest
    fake_opencode = workdir.parents[1] / "fake-opencode"
    fake_opencode.write_text(
        f"#!{sys.executable}\n"
        "import json, os, sys\n"
        "from pathlib import Path\n"
        "Path('launch.json').write_text(json.dumps(sys.argv[1:]))\n"
        "Path('models-fetch.txt').write_text(os.environ.get('OPENCODE_DISABLE_MODELS_FETCH', ''))\n"
        f"sys.stdout.buffer.write({step()!r})\n",
        encoding="utf-8",
    )
    fake_opencode.chmod(0o700)
    monkeypatch.setattr(
        runtime_settings,
        "_STAGE",
        runtime_settings._STAGE.replace("/usr/local/bin/opencode", str(fake_opencode)),
    )
    monkeypatch.setattr(runner, "inspect_sandbox", Mock(return_value=SANDBOX_ID))
    monkeypatch.setattr(runner, "client_env", verification.client_env)
    monkeypatch.setattr(runner, "stop_execution", cleanup)
    return guest


def test_default_settings_are_passthrough_without_inspection_or_artifact_reads(
    monkeypatch,
):
    verify = Mock()
    load = Mock()
    monkeypatch.setattr(runtime_settings, "verify", verify)
    monkeypatch.setattr(runtime_settings, "_read_asset", load)
    config = RunnerConfig(model="ollama/qwen3.5:9b", workdir="/other-legacy-path")
    staged = stage_runtime_settings(config, execution_deadline=time.monotonic() + 5)
    assert staged.ready
    assert staged.settings == RuntimeSettings("default", "none")
    assert staged.profile_sha256 is None and staged.operation is None
    verify.assert_not_called()
    load.assert_not_called()


def test_thinking_off_stages_exact_overlay_and_preserves_base_configuration(guest):
    config, workdir, kit, inspect, client, cleanup = guest
    original_config = kit.read_bytes()
    home = workdir.parents[1] / "home"
    (home / ".config" / "opencode").mkdir(parents=True)
    (home / ".local" / "share" / "opencode" / "log").mkdir(parents=True)
    deadline = time.monotonic() + 5
    capture = CleanupCapture()

    result = stage_runtime_settings(
        config,
        RuntimeSettings(thinking="off"),
        execution_deadline=deadline,
        _cleanup=capture,
    )

    assert result.ready and result.operation.status == "passed"
    assert result.profile_sha256 is None
    overlay = workdir / "opencode.json"
    assert overlay.read_bytes() == OVERLAY.read_bytes()
    assert json.loads(overlay.read_bytes()) == {
        "providers": {
            "ollama": {
                "models": {"ornith-1.5:9b": {"body": {"reasoning_effort": "none"}}}
            }
        }
    }
    assert kit.read_bytes() == original_config
    assert not (workdir / "AGENTS.md").exists()
    inspect.assert_called_once_with(
        config.sandbox, deadline, None, verification.client_env(), SANDBOX_ID
    )
    client.assert_called_once()
    cleanup.assert_called_once()
    assert capture.receipt is not None and capture.receipt.complete


def test_profile_stages_exact_bytes_and_keeps_guest_parent_and_config(guest):
    config, workdir, kit, _, _, _ = guest
    (workdir.parent / "AGENTS.md").write_bytes(b"existing parent instructions\n")
    project = workdir / "opencode.json"
    project.write_bytes(b'{"model":"ollama/qwen3.5:9b"}')
    original_project = project.read_bytes()
    original_kit = kit.read_bytes()
    config = replace(config, model="ollama/qwen3.5:9b")
    result = stage_runtime_settings(
        config,
        RuntimeSettings(profile="python-lightweight"),
        execution_deadline=time.monotonic() + 5,
    )
    assert result.ready and result.settings.profile == "python-lightweight"
    assert result.profile_sha256 == PROFILE_SHA
    assert (workdir / "AGENTS.md").read_bytes() == PROFILE.read_bytes()
    assert (
        workdir.parent / "AGENTS.md"
    ).read_bytes() == b"existing parent instructions\n"
    assert project.read_bytes() == original_project
    assert kit.read_bytes() == original_kit


@pytest.mark.parametrize("model", ["ollama/qwen3.5:9b", "other/ornith-1.5:9b"])
def test_off_rejects_other_models_before_sandbox_access(guest, model):
    config, _, _, inspect, client, _ = guest
    with pytest.raises(ValueError, match="requires ollama/ornith-1.5:9b"):
        stage_runtime_settings(
            replace(config, model=model),
            RuntimeSettings(thinking="off"),
            execution_deadline=time.monotonic() + 5,
        )
    inspect.assert_not_called()
    client.assert_not_called()


@pytest.mark.parametrize(
    ("field", "value"), [("profile", "python-bounded"), ("thinking", "on")]
)
def test_unknown_settings_are_rejected(field, value):
    with pytest.raises(ValueError, match="unsupported"):
        RuntimeSettings(**{field: value})


@pytest.mark.parametrize(
    "relative",
    ["../elsewhere", "./task", "task//child", "task/", "task\\child", "a" * 256],
)
def test_noncanonical_or_outside_workspace_paths_rejected(guest, relative):
    config, workdir, _, inspect, client, _ = guest
    with pytest.raises(ValueError, match="canonical path"):
        stage_runtime_settings(
            replace(config, workdir=f"{workdir.parent}/{relative}"),
            RuntimeSettings(profile="python-lightweight"),
            execution_deadline=time.monotonic() + 5,
        )
    inspect.assert_not_called()
    client.assert_not_called()


def test_guest_rejects_symlinked_workspace_path(guest):
    config, workdir, _, _, _, cleanup = guest
    link = workdir.with_name("link")
    link.symlink_to(workdir, target_is_directory=True)
    result = stage_runtime_settings(
        replace(config, workdir=str(link)),
        RuntimeSettings(profile="python-lightweight"),
        execution_deadline=time.monotonic() + 5,
    )
    assert not result.ready
    assert "physical path" in result.operation.stderr
    assert not (workdir / "AGENTS.md").exists()
    cleanup.assert_called_once()


@pytest.mark.parametrize(
    "name", ["opencode.json", "opencode.jsonc", ".opencode/opencode.json"]
)
def test_staging_conflict_checks_both_files_before_writing(guest, name):
    config, workdir, _, _, _, cleanup = guest
    existing = workdir / name
    existing.parent.mkdir(exist_ok=True)
    existing.write_bytes(b"existing config\n")
    result = stage_runtime_settings(
        config,
        RuntimeSettings("off", "python-lightweight"),
        execution_deadline=time.monotonic() + 5,
    )
    assert not result.ready
    assert "staging conflict" in result.operation.stderr
    assert existing.read_bytes() == b"existing config\n"
    assert not (workdir / "AGENTS.md").exists()
    assert result.operation.sandbox_stop == "succeeded"
    cleanup.assert_called_once()


def test_profile_conflict_rejects_final_symlink(guest):
    config, workdir, kit, _, _, cleanup = guest
    dest = workdir / "AGENTS.md"
    dest.symlink_to(kit)
    original = kit.read_bytes()
    result = stage_runtime_settings(
        config,
        RuntimeSettings("off", "python-lightweight"),
        execution_deadline=time.monotonic() + 5,
    )
    assert not result.ready
    assert "staging conflict: AGENTS.md" in result.operation.stderr
    assert dest.is_symlink() and kit.read_bytes() == original
    assert not (workdir / "opencode.json").exists()
    cleanup.assert_called_once()


def test_both_settings_stage_in_one_guest_operation(guest):
    config, workdir, _, _, client, cleanup = guest
    result = stage_runtime_settings(
        config,
        RuntimeSettings("off", "python-lightweight"),
        execution_deadline=time.monotonic() + 5,
    )
    assert result.ready and result.profile_sha256 == PROFILE_SHA
    assert (workdir / "opencode.json").read_bytes() == OVERLAY.read_bytes()
    assert (workdir / "AGENTS.md").read_bytes() == PROFILE.read_bytes()
    client.assert_called_once()
    cleanup.assert_called_once()


def test_stage_rejects_disabled_project_discovery(guest, monkeypatch):
    config, workdir, kit, _, _, cleanup = guest
    monkeypatch.setattr(
        verification,
        "client_env",
        lambda: {
            "OPENCODE_CONFIG": str(kit),
            "OPENCODE_DISABLE_PROJECT_CONFIG": "true",
        },
    )
    result = stage_runtime_settings(
        config,
        RuntimeSettings("off", "python-lightweight"),
        execution_deadline=time.monotonic() + 5,
    )
    assert not result.ready
    assert "OpenCode project configuration is disabled" in result.operation.stderr
    assert not list(workdir.iterdir())
    cleanup.assert_called_once()


@pytest.mark.parametrize(
    "unsupported",
    ["modified_endpoint", "provider_alias", "model_alias", "oversized_kit"],
)
def test_unsupported_kit_rejected_without_writing(guest, unsupported):
    config, workdir, kit, _, _, cleanup = guest
    if unsupported == "modified_endpoint":
        kit.write_bytes(kit.read_bytes().replace(b"11434", b"11435"))
    elif unsupported == "provider_alias":
        kit.write_bytes(
            kit.read_bytes().replace(
                b'"ollama": {', b'"ollama": {"canonical": "openai",'
            )
        )
    elif unsupported == "model_alias":
        kit.write_bytes(
            kit.read_bytes().replace(
                b'"ornith-1.5:9b": {', b'"ornith-1.5:9b": {"modelID": "qwen3.5:9b",'
            )
        )
    else:
        kit.write_bytes(b" " * (MAX_ARTIFACT_BYTES + 1))
    result = stage_runtime_settings(
        config,
        RuntimeSettings("off", "python-lightweight"),
        execution_deadline=time.monotonic() + 5,
    )
    assert not result.ready
    expected_error = (
        "validated Ornith Ollama Chat configuration"
        if unsupported != "oversized_kit"
        else "kit config exceeds the size limit"
    )
    assert expected_error in result.operation.stderr
    assert not list(workdir.iterdir())
    cleanup.assert_called_once()


@pytest.mark.parametrize(
    ("source", "change"),
    [
        ("managed", {"body": {"reasoning_effort": "high"}}),
        ("home/.config/opencode", {"modelID": "qwen3.5:9b"}),
    ],
)
def test_thinking_off_rejects_competing_model_configuration(guest, source, change):
    config, workdir, _, _, _, _ = guest
    path = workdir.parents[1] / source / "opencode.json"
    path.parent.mkdir(parents=True)
    original = json.dumps(
        {"providers": {"ollama": {"models": {"ornith-1.5:9b": change}}}}
    ).encode()
    path.write_bytes(original)

    staged = stage_runtime_settings(
        config, RuntimeSettings(thinking="off"), execution_deadline=time.monotonic() + 5
    )

    assert not staged.ready
    assert "OpenCode configuration" in staged.operation.stderr
    assert path.read_bytes() == original
    assert not (workdir / "opencode.json").exists()


@pytest.mark.parametrize(
    "variable",
    [
        "OPENCODE_CONFIG_DIR",
        "OPENCODE_CONFIG_CONTENT",
        "OPENCODE_CONFIG_PROJECT_DISABLE",
        "OPENCODE_MODELS_PATH",
        "XDG_CONFIG_HOME",
    ],
)
def test_thinking_off_rejects_unsupported_configuration_overrides(
    guest, monkeypatch, variable
):
    config, workdir, _, _, _, _ = guest
    env = {**verification.client_env(), variable: "true"}
    monkeypatch.setattr(verification, "client_env", lambda: env)

    staged = stage_runtime_settings(
        config, RuntimeSettings(thinking="off"), execution_deadline=time.monotonic() + 5
    )

    assert not staged.ready
    assert variable in staged.operation.stderr
    assert not (workdir / "opencode.json").exists()


def test_thinking_off_rejects_ambiguous_project_plugin_root(guest):
    config, workdir, _, _, _, _ = guest
    (workdir / ".opencode").symlink_to(workdir / "missing", target_is_directory=True)

    staged = stage_runtime_settings(
        config, RuntimeSettings(thinking="off"), execution_deadline=time.monotonic() + 5
    )

    assert not staged.ready
    assert "staging conflict" in staged.operation.stderr
    assert not (workdir / "opencode.json").exists()


def test_oversized_packaged_asset_rejected_before_launch(tmp_path, monkeypatch, guest):
    config, _, _, inspect, client, _ = guest
    assets = tmp_path / "assets" / "python-lightweight"
    assets.mkdir(parents=True)
    (assets / "AGENTS.md").write_bytes(b"x" * (MAX_ARTIFACT_BYTES + 1))
    monkeypatch.setattr(runtime_settings, "files", lambda _: tmp_path)
    with pytest.raises(ValueError, match="invalid runtime settings asset"):
        stage_runtime_settings(
            config,
            RuntimeSettings(profile="python-lightweight"),
            execution_deadline=time.monotonic() + 5,
        )
    inspect.assert_not_called()
    client.assert_not_called()


def test_artifact_transport_keeps_bounded_exact_bytes_and_rejects_unknown_names():
    names = frozenset({"AGENTS.md"})
    raw = b"\0\xff" * (MAX_ARTIFACT_BYTES // 2)
    chunks = artifact_arguments({"AGENTS.md": raw}, allowed_names=names)
    assert all(len(chunk) <= 4096 for chunk in chunks)
    assert base64.b64decode(json.loads("".join(chunks))["AGENTS.md"]) == raw
    with pytest.raises(ValueError, match="unexpected"):
        artifact_arguments({"../AGENTS.md": raw}, allowed_names=names)
    with pytest.raises(ValueError, match="size limit"):
        artifact_arguments({"AGENTS.md": raw + b"x"}, allowed_names=names)


def test_staging_requires_recorded_identity(guest):
    config, _, _, inspect, client, _ = guest
    with pytest.raises(ValueError, match="recorded sandbox ID"):
        stage_runtime_settings(
            replace(config, sandbox_id=None),
            RuntimeSettings(profile="python-lightweight"),
            execution_deadline=time.monotonic() + 5,
        )
    inspect.assert_not_called()
    client.assert_not_called()


def test_preflight_failure_and_staging_launch_failure(guest):
    config, _, _, inspect, client, cleanup = guest
    settings = RuntimeSettings(profile="python-lightweight")
    deadline = time.monotonic() + 5
    inspect.side_effect = PreflightError("sandbox identity is unresolved")
    preflight = stage_runtime_settings(config, settings, execution_deadline=deadline)
    assert not preflight.ready and preflight.operation.status == "preflight_error"
    client.assert_not_called()
    inspect.side_effect = None
    client.side_effect = OSError("exec launch failed")
    launch = stage_runtime_settings(config, settings, execution_deadline=deadline)
    assert not launch.ready and launch.operation.status == "launch_error"
    assert launch.operation.error == "exec launch failed"
    cleanup.assert_not_called()


@pytest.mark.parametrize("cancelled", [True, False])
def test_interrupted_before_staging_does_not_inspect_or_launch(guest, cancelled):
    config, _, _, inspect, client, cleanup = guest
    cancel = Event()
    if cancelled:
        cancel.set()
    result = stage_runtime_settings(
        config,
        RuntimeSettings(profile="python-lightweight"),
        execution_deadline=time.monotonic() + (5 if cancelled else -1),
        cancel=cancel,
    )
    assert not result.ready
    assert result.operation.status == ("cancelled" if cancelled else "timeout")
    inspect.assert_not_called()
    client.assert_not_called()
    cleanup.assert_not_called()


def test_cancellation_of_active_stage_stops_and_reaps_with_receipt(guest, monkeypatch):
    config, workdir, _, _, _, cleanup = guest
    cancel = Event()
    read_chunks = verification.chunks

    def cancelled_chunks(proc, *args, **kwargs):
        cancel.set()
        return read_chunks(proc, *args, **kwargs)

    monkeypatch.setattr(verification, "chunks", cancelled_chunks)
    monkeypatch.setattr(runtime_settings, "_STAGE", "import time; time.sleep(20)")
    capture = CleanupCapture()
    result = stage_runtime_settings(
        config,
        RuntimeSettings(profile="python-lightweight"),
        execution_deadline=time.monotonic() + 5,
        cancel=cancel,
        _cleanup=capture,
    )
    assert not result.ready and result.operation.status == "cancelled"
    assert not list(workdir.iterdir())
    assert capture.receipt is not None and capture.receipt.complete
    proc = cleanup.call_args.args[0]
    assert proc.poll() is not None and proc.stdout.closed and proc.stderr.closed


def test_cancellation_at_stage_completion_preserves_cancellation(guest, monkeypatch):
    config, _, _, _, _, cleanup = guest
    cancel = Event()
    close_pipes = verification.close_pipes

    def cancel_after_close(proc, receipt):
        issues = close_pipes(proc, receipt)
        cancel.set()
        return issues

    monkeypatch.setattr(verification, "close_pipes", cancel_after_close)
    result = stage_runtime_settings(
        config,
        RuntimeSettings(profile="python-lightweight"),
        execution_deadline=time.monotonic() + 5,
        cancel=cancel,
    )
    assert not result.ready and result.operation.status == "cancelled"
    assert result.operation.returncode == 0
    assert result.operation.sandbox_stop == "succeeded"
    cleanup.assert_called_once()


def test_cleanup_failure_is_visible_after_successful_stage(guest):
    config, _, _, _, _, cleanup = guest
    capture = CleanupCapture()
    cleanup.side_effect = None
    cleanup.return_value = CleanupReceipt(
        SANDBOX_ID, stop_command="failed", errors=["stop could not be confirmed"]
    )
    result = stage_runtime_settings(
        config,
        RuntimeSettings(profile="python-lightweight"),
        execution_deadline=time.monotonic() + 5,
        _cleanup=capture,
    )
    assert not result.ready and result.operation.status == "passed"
    assert result.operation.cleanup_error == "stop could not be confirmed"
    assert capture.receipt is not None and not capture.receipt.complete


@pytest.mark.parametrize("interruption", ["cancelled", "timeout"])
def test_final_reader_closure_can_interrupt_stage_with_complete_cleanup(
    guest, monkeypatch, interruption
):
    config, _, _, _, _, _ = guest
    cancel = Event()
    clock = Mock(return_value=time.monotonic())
    deadline = clock.return_value + 5
    monkeypatch.setattr(verification.time, "monotonic", clock)
    close_pipes = verification.close_pipes

    def interrupt_after_close(proc, receipt):
        issues = close_pipes(proc, receipt)
        if interruption == "cancelled":
            cancel.set()
        else:
            clock.return_value = deadline
        return issues

    monkeypatch.setattr(verification, "close_pipes", interrupt_after_close)
    capture = CleanupCapture()
    result = stage_runtime_settings(
        config,
        RuntimeSettings(profile="python-lightweight"),
        execution_deadline=deadline,
        cancel=cancel,
        _cleanup=capture,
    )

    assert capture.receipt is not None and capture.receipt.complete
    assert not result.ready
    assert result.operation.status == interruption
    assert result.operation.returncode == 0
    assert result.operation.cleanup_error is None


def test_late_interruption_preserves_stage_failure_and_cleanup_diagnostics(
    guest, monkeypatch
):
    config, workdir, _, _, _, _ = guest
    (workdir / "AGENTS.md").write_text("existing instructions")
    cancel = Event()
    close_pipes = verification.close_pipes

    def fail_after_close(proc, receipt):
        issues = close_pipes(proc, receipt)
        cancel.set()
        return [*issues, "synthetic reader-close diagnostic"]

    monkeypatch.setattr(verification, "close_pipes", fail_after_close)
    staged = stage_runtime_settings(
        config,
        RuntimeSettings(profile="python-lightweight"),
        execution_deadline=time.monotonic() + 5,
        cancel=cancel,
    )

    assert not staged.ready
    assert staged.operation.status == "mismatch"
    assert "staging conflict: AGENTS.md" in staged.operation.stderr
    assert "synthetic reader-close diagnostic" in staged.operation.cleanup_error


@pytest.mark.parametrize("provide_failed_stage", [True, False])
def test_partial_stage_cannot_authorize_configured_launch(
    guest, monkeypatch, provide_failed_stage
):
    config, workdir, _, _, client, _ = guest
    settings = RuntimeSettings("off", "python-lightweight")
    deadline = time.monotonic() + 5
    monkeypatch.setattr(
        runtime_settings,
        "_STAGE",
        runtime_settings._STAGE.replace(
            '        with open(name, "xb") as output:',
            '        if name == "opencode.json":\n'
            '            raise OSError("synthetic second-write failure")\n'
            '        with open(name, "xb") as output:',
        ),
    )
    staged = stage_runtime_settings(config, settings, execution_deadline=deadline)
    assert not staged.ready
    assert (workdir / "AGENTS.md").exists()
    assert not (workdir / "opencode.json").exists()
    assert "synthetic second-write failure" in staged.operation.stderr

    inspect = Mock(return_value=SANDBOX_ID)
    monkeypatch.setattr(runner, "inspect_sandbox", inspect)
    result = runtime_settings.run_configured(
        "prompt",
        config,
        settings,
        staging=staged if provide_failed_stage else None,
        execution_deadline=deadline,
    )

    assert result.termination_reason == "preflight_error"
    assert "staging admission" in result.error
    inspect.assert_not_called()
    client.assert_called_once()


def test_disposable_sandbox_cannot_be_staged_again_in_another_directory(guest):
    config, workdir, _, _, _, _ = guest
    settings = RuntimeSettings(profile="python-lightweight")
    deadline = time.monotonic() + 5
    staged = stage_runtime_settings(config, settings, execution_deadline=deadline)
    assert staged.ready
    second_workdir = workdir.with_name("another-task")
    second_workdir.mkdir()

    result = stage_runtime_settings(
        replace(config, workdir=str(second_workdir)),
        settings,
        execution_deadline=deadline,
    )

    assert not result.ready
    assert "disposable sandbox" in result.operation.stderr
    assert not list(second_workdir.iterdir())


def test_configured_launch_consumes_successful_staging_once(configured_guest):
    config, workdir, _, _, client, cleanup = configured_guest
    settings = RuntimeSettings("off", "python-lightweight")
    deadline = time.monotonic() + 5
    staging = stage_runtime_settings(config, settings, execution_deadline=deadline)
    assert staging.ready

    capture = CleanupCapture()
    launched = runtime_settings.run_configured(
        "prompt",
        config,
        settings,
        staging=staging,
        execution_deadline=deadline,
        _cleanup=capture,
    )

    assert launched.termination_reason == "completed" and launched.protocol_complete
    assert (workdir / "models-fetch.txt").read_text() == "true"
    assert json.loads((workdir / "launch.json").read_bytes()) == [
        "run",
        "--standalone",
        "--model",
        config.model,
        "--format",
        "json",
        "--",
        "prompt",
    ]
    assert capture.receipt is not None and capture.receipt.complete
    runner.inspect_sandbox.assert_called_once_with(
        config.sandbox, deadline, None, verification.client_env(), SANDBOX_ID
    )
    (workdir / "launch.json").unlink()
    for candidate in (staging, copy.copy(staging)):
        replay = runtime_settings.run_configured(
            "second prompt",
            config,
            settings,
            staging=candidate,
            execution_deadline=deadline,
        )
        assert replay.termination_reason == "preflight_error"
        assert "already used" in replay.error
    assert not (workdir / "launch.json").exists()
    assert client.call_count == cleanup.call_count == 2


@pytest.mark.skipif(not hasattr(os, "fork"), reason="requires process fork")
@pytest.mark.parametrize(
    "scenario", ["parent-first", "child-first", "lock-held", "reused-pid"]
)
def test_configured_launch_rejects_forked_admission(
    configured_guest, monkeypatch, scenario
):
    config, workdir, _, _, client, _ = configured_guest
    settings = RuntimeSettings(profile="python-lightweight")
    deadline = time.monotonic() + 30
    staging = stage_runtime_settings(config, settings, execution_deadline=deadline)
    assert staging.ready
    launch_file = workdir / "launch.json"
    child_result = workdir.parent / "child-result.json"
    parent_pid = os.getpid()
    fork = multiprocessing.get_context("fork")
    parent_consumed = fork.Event() if scenario == "parent-first" else None

    def launch(prompt):
        return runtime_settings.run_configured(
            prompt, config, settings, staging=staging, execution_deadline=deadline
        )

    def launch_in_child():
        if parent_consumed is not None:
            assert parent_consumed.wait(timeout=5)
        calls_before = runner.inspect_sandbox.call_count
        with monkeypatch.context() as child_patch:
            if scenario == "reused-pid":
                child_patch.setattr(os, "getpid", lambda: parent_pid)
            result = launch("child prompt")
        child_result.write_text(
            json.dumps(
                [
                    result.termination_reason,
                    result.error,
                    runner.inspect_sandbox.call_count - calls_before,
                    launch_file.exists(),
                ]
            )
        )

    child = fork.Process(target=launch_in_child)
    if scenario == "lock-held":
        assert staging._admission is not None
        with staging._admission._lock:
            child.start()
    else:
        child.start()
    try:
        if parent_consumed is not None:
            # The child inherited the admission before the parent consumed it.
            assert launch("parent prompt").termination_reason == "completed"
            launch_file.unlink()
            parent_consumed.set()
        child.join(timeout=5)
        assert not child.is_alive(), "forked child blocked consuming the admission"
        assert child.exitcode == 0
    finally:
        if child.is_alive():
            child.kill()
            child.join(timeout=5)
        child.close()

    if parent_consumed is None:
        assert launch("parent prompt").termination_reason == "completed"
        assert json.loads(launch_file.read_bytes())[-1] == "parent prompt"
    assert client.call_count == 2
    reason, error, inspection_calls, launched = json.loads(child_result.read_bytes())
    assert (reason, inspection_calls, launched) == ("preflight_error", 0, False)
    assert "originating process" in error


def test_configured_launch_consumes_admission_once_across_threads(configured_guest):
    config, _, _, _, client, _ = configured_guest
    settings = RuntimeSettings(profile="python-lightweight")
    deadline = time.monotonic() + 5
    staging = stage_runtime_settings(config, settings, execution_deadline=deadline)
    assert staging.ready
    start = Barrier(2, timeout=5)

    def launch(prompt):
        start.wait()
        return runtime_settings.run_configured(
            prompt, config, settings, staging=staging, execution_deadline=deadline
        )

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(launch, ("first prompt", "second prompt")))

    completed, rejected = sorted(results, key=lambda result: result.termination_reason)
    assert completed.termination_reason == "completed" and completed.protocol_complete
    assert rejected.termination_reason == "preflight_error"
    assert "already used" in rejected.error
    runner.inspect_sandbox.assert_called_once()
    assert client.call_count == 2


@pytest.mark.parametrize("duplicate", [copy.copy, copy.deepcopy, pickle.dumps])
def test_launch_admission_cannot_be_copied_or_serialized(configured_guest, duplicate):
    config, _, _, _, client, _ = configured_guest
    settings = RuntimeSettings(profile="python-lightweight")
    deadline = time.monotonic() + 5
    staging = stage_runtime_settings(config, settings, execution_deadline=deadline)
    assert staging._admission is not None

    with pytest.raises(TypeError, match="cannot be copied or serialized"):
        duplicate(staging._admission)

    runner.inspect_sandbox.assert_not_called()
    client.assert_called_once()


@pytest.mark.parametrize(
    "change", ["id", "workdir", "model", "settings", "deadline", "cancel"]
)
def test_configured_launch_rejects_mismatched_admission(configured_guest, change):
    config, workdir, _, _, client, _ = configured_guest
    settings = RuntimeSettings(profile="python-lightweight")
    deadline = time.monotonic() + 5
    cancel = Event()
    staging = stage_runtime_settings(
        config, settings, execution_deadline=deadline, cancel=cancel
    )
    assert staging.ready
    match change:
        case "id":
            config = replace(config, sandbox_id="bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb")
        case "workdir":
            config = replace(config, workdir=str(workdir.parent))
        case "model":
            config = replace(config, model="ollama/qwen3.5:9b")
        case "settings":
            settings = RuntimeSettings("off", "python-lightweight")
        case "deadline":
            deadline += 1
        case "cancel":
            cancel = Event()

    result = runtime_settings.run_configured(
        "prompt",
        config,
        settings,
        staging=staging,
        execution_deadline=deadline,
        cancel=cancel,
    )

    assert result.termination_reason == "preflight_error"
    assert "does not match" in result.error
    runner.inspect_sandbox.assert_not_called()
    client.assert_called_once()


@pytest.mark.parametrize(
    "change", ["cancelled", "timeout", "replacement", "unconfirmed_cleanup"]
)
def test_configured_launch_requires_current_admission(
    configured_guest, monkeypatch, change
):
    config, _, _, _, client, cleanup = configured_guest
    settings = RuntimeSettings(profile="python-lightweight")
    clock = Mock(return_value=time.monotonic())
    deadline = clock.return_value + 5
    cancel = Event()
    monkeypatch.setattr(verification.time, "monotonic", clock)
    if change == "unconfirmed_cleanup":
        cleanup.side_effect = None
        cleanup.return_value = CleanupReceipt(SANDBOX_ID, stop_command="succeeded")
    staging = stage_runtime_settings(
        config, settings, execution_deadline=deadline, cancel=cancel
    )
    assert staging.ready is (change != "unconfirmed_cleanup")
    if change == "cancelled":
        cancel.set()
    elif change == "timeout":
        clock.return_value = deadline
    elif change == "replacement":
        runner.inspect_sandbox.side_effect = PreflightError("sandbox no longer matches")

    result = runtime_settings.run_configured(
        "prompt",
        config,
        settings,
        staging=staging,
        execution_deadline=deadline,
        cancel=cancel,
    )

    expected = change if change in ("cancelled", "timeout") else "preflight_error"
    assert result.termination_reason == expected
    client.assert_called_once()


@pytest.mark.parametrize("change", ["profile", "overlay", "managed", "claim"])
def test_configured_launch_rechecks_staging_inside_guest(configured_guest, change):
    config, workdir, _, _, _, _ = configured_guest
    settings = RuntimeSettings("off", "python-lightweight")
    deadline = time.monotonic() + 5
    staging = stage_runtime_settings(config, settings, execution_deadline=deadline)
    assert staging.ready
    match change:
        case "profile":
            (workdir / "AGENTS.md").write_text("stale instructions")
            diagnostic = "staged artifact changed: AGENTS.md"
        case "overlay":
            (workdir / "opencode.json").write_text("{}")
            diagnostic = "staged artifact changed: opencode.json"
        case "managed":
            managed = workdir.parents[1] / "managed"
            managed.mkdir()
            (managed / "opencode.jsonc").write_text("{}")
            diagnostic = "unsupported managed OpenCode configuration"
        case "claim":
            (workdir.parent / ".local-harness-runtime-staged").write_text("other stage")
            diagnostic = "stale runtime staging claim"

    result = runtime_settings.run_configured(
        "prompt", config, settings, staging=staging, execution_deadline=deadline
    )

    assert not result.protocol_complete
    assert diagnostic in result.stderr_tail
    assert not (workdir / "launch.json").exists()


def test_default_noop_does_not_authorize_reuse_of_staged_sandbox(configured_guest):
    config, workdir, _, _, client, _ = configured_guest
    deadline = time.monotonic() + 5
    staging = stage_runtime_settings(
        config,
        RuntimeSettings("off", "python-lightweight"),
        execution_deadline=deadline,
    )
    assert staging.ready
    defaults = RuntimeSettings()
    noop = stage_runtime_settings(config, defaults, execution_deadline=deadline)
    assert noop.operation is None

    result = runtime_settings.run_configured(
        "prompt", config, defaults, staging=noop, execution_deadline=deadline
    )

    assert result.termination_reason == "preflight_error"
    assert (workdir / "AGENTS.md").read_bytes() == PROFILE.read_bytes()
    assert (workdir / "opencode.json").read_bytes() == OVERLAY.read_bytes()
    client.assert_called_once()


def test_built_wheel_installs_runtime_assets_outside_checkout(tmp_path):
    with (ROOT / "pyproject.toml").open("rb") as project_file:
        version = tomllib.load(project_file)["project"]["version"]
    distributions = tmp_path / "dist"
    result = subprocess.run(
        ["uv", "build", "--offline", "--no-cache", "--out-dir", str(distributions)],
        check=False,
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == 0, result.stderr
    (wheel,) = distributions.glob(f"local_harness-{version}-*.whl")
    installed = tmp_path / "installed"
    result = subprocess.run(
        [
            "uv",
            "pip",
            "install",
            "--offline",
            "--no-cache",
            "--no-deps",
            "--python",
            sys.executable,
            "--target",
            str(installed),
            str(wheel),
        ],
        check=False,
        cwd=tmp_path,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == 0, result.stderr
    inspect_assets = """
import hashlib
import sys

sys.path.insert(0, sys.argv[1])
from local_harness.runtime_settings import _read_asset

print(hashlib.sha256(_read_asset("python-lightweight", "AGENTS.md")).hexdigest())
print(hashlib.sha256(_read_asset("ornith-thinking-off.json")).hexdigest())
"""
    result = subprocess.run(
        [sys.executable, "-I", "-c", inspect_assets, str(installed)],
        check=False,
        cwd=tmp_path,
        capture_output=True,
        text=True,
        timeout=10,
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout.splitlines() == [
        PROFILE_SHA,
        hashlib.sha256(OVERLAY.read_bytes()).hexdigest(),
    ]
