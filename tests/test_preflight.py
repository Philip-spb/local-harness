import json
import os
import subprocess
import time
from pathlib import Path
from unittest.mock import Mock

import pytest

from local_harness import preflight
from local_harness.runner import RunnerConfig, run


@pytest.fixture
def config(tmp_path, monkeypatch):
    # Synthetic empty host configuration. No real credentials or mounts are created.
    monkeypatch.setattr(preflight, "RUNTIME_DIR", tmp_path)
    for key in ("DOCKER_SANDBOXES_API", "SANDBOXES_STORAGE_ROOT", "XDG_CONFIG_HOME"):
        monkeypatch.delenv(key, raising=False)
    report = {
        "name": "local-worker",
        "id": "c552b500-78cc-429a-8ee8-c4784ae9a69d",
        "agent": "opencode",
        "state": "stopped",
        "daemon_version": "v0.55.0",
        "host_mounts": [],
        "runtime_mounts": [],
        "working_dir": "",
        "mcp_mode": "static",
        "mcp_gateway": True,
        "mcp_servers": [],
        "auth_mode": "none · openai",
        "sessions": 0,
    }
    spec = {
        "RuntimeName": "local-worker",
        "WorkspaceDir": "",
        "AdditionalWorkspaces": None,
        "SourceRepoDir": "",
        "Environment": None,
        "SkillsResolved": True,
        "Skills": "off",
        "AgentKitBase": True,
        "AgentName": "opencode",
        "RuntimeKits": None,
        "KitGitIdentity": {"Granted": False, "Name": "", "Email": ""},
        "UseOAuth": False,
        "ManagedSSHProfile": "",
        "KitSSHAgent": {},
        "MCP": {"Static": True},
        "Credentials": {
            "Scope": "",
            "Services": None,
            "Sources": {},
            "Values": None,
            "CustomSecrets": None,
            "BindingsPath": str(Path.home() / ".config/sbx/credentials.yaml"),
        },
    }
    record = {
        "ID": "c552b500-78cc-429a-8ee8-c4784ae9a69d",
        "backend": "docker-next",
        "Spec": spec,
    }
    path = tmp_path / "local-worker.json"
    path.write_text(json.dumps(record))
    inventory = {
        "secrets": [],
        "custom_secrets": [],
        "shadowed_services": [],
        "env_only_count": 0,
    }

    def read(args, deadline, cancel, env):
        if args == ["version"]:
            return b"sbx version v0.55.0 hash (build 1)"
        if args == ["inspect", "local-worker", "--format", "json"]:
            return json.dumps(report).encode()
        assert args in (
            ["secret", "ls", "--json", "--global"],
            ["secret", "ls", "--json", "--sandbox", "local-worker"],
        )
        return json.dumps(inventory).encode()

    reader = Mock(side_effect=read)
    monkeypatch.setattr(preflight, "_read_cli", reader)
    return report, record, path, inventory, reader


def reject(monkeypatch, name="local-worker"):
    launch = Mock(
        side_effect=AssertionError("unexpected subprocess after failed inspection")
    )
    monkeypatch.setattr(subprocess, "Popen", launch)
    result = run("prompt", RunnerConfig(sandbox=name))
    assert result.termination_reason == "preflight_error"
    assert result.returncode is None and not result.protocol_complete and result.error
    assert result.sandbox_stop == "not_requested"
    launch.assert_not_called()


def test_verified_report_checks_both_scopes_with_credential_free_environment(
    config, monkeypatch
):
    monkeypatch.setenv("OPENAI_API_KEY", "synthetic")
    monkeypatch.setenv("SSH_AUTH_SOCK", "synthetic")
    reader = config[-1]
    env = preflight.client_env()
    preflight.inspect_sandbox("local-worker", time.monotonic() + 5, None, env)
    assert "OPENAI_API_KEY" not in env and "SSH_AUTH_SOCK" not in env
    assert [c.args[0] for c in reader.call_args_list] == [
        ["version"],
        ["inspect", "local-worker", "--format", "json"],
        ["secret", "ls", "--json", "--global"],
        ["secret", "ls", "--json", "--sandbox", "local-worker"],
    ]


def test_running_report_accepts_observed_uptime_metadata(config):
    report = config[0]
    report.update(state="running", uptime="1h")
    preflight.inspect_sandbox("local-worker", time.monotonic() + 5, None, {})


def test_provisioning_only_can_use_static_empty_saved_mcp_before_first_boot(config):
    report, record, path, _, _ = config
    del report["mcp_mode"]
    del report["mcp_servers"]
    deadline = time.monotonic() + 5
    with pytest.raises(preflight.PreflightError, match="inspect report"):
        preflight.inspect_sandbox("local-worker", deadline, None, {})
    assert (
        preflight.inspect_sandbox_report(
            "local-worker", deadline, None, {}, provisioning=True
        )
        == report
    )

    record["Spec"]["MCP"]["Servers"] = ["synthetic"]
    path.write_text(json.dumps(record))
    with pytest.raises(preflight.PreflightError, match="MCP"):
        preflight.inspect_sandbox_report(
            "local-worker", deadline, None, {}, provisioning=True
        )


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("name", "other"),
        ("state", "unknown"),
        ("uptime", {"unexpected": True}),
        ("id", None),
        ("daemon_version", "v0.56.0"),
        ("host_mounts", ["mock-ro"]),
        ("runtime_mounts", ["mock"]),
        ("host_mounts", None),
        ("working_dir", "/mock"),
        ("clone_source", "mock"),
        ("mcp_mode", "dynamic"),
        ("mcp_servers", ["mock"]),
        ("mcp_servers", {}),
        ("mcp_gateway", 0),
        ("auth_mode", "oauth"),
        ("secrets", ["mock"]),
        ("sessions", True),
        ("sessions", 1),
    ],
)
def test_unsafe_or_unrecognized_inspection_prevents_launch(
    config, monkeypatch, field, value
):
    config[0][field] = value
    reject(monkeypatch)


@pytest.mark.parametrize(
    "key", ["runtime_mounts", "host_mounts", "mcp_mode", "mcp_servers", "auth_mode"]
)
def test_missing_safety_evidence_prevents_launch(config, monkeypatch, key):
    del config[0][key]
    reject(monkeypatch)


@pytest.mark.parametrize(
    "issue", [None, "permission", "digest", "services", "runtime_services"]
)
def test_source_workload_auth_omission_requires_empty_bound_kit_lock(
    config, monkeypatch, issue
):
    report, record, path, _, _ = config
    del report["auth_mode"]
    digest = "sha256:" + "a" * 64
    report.update(kits=["/mock/opencode"], image_digest=digest)
    kit = {
        "reference": "/mock/opencode",
        "digest": digest,
        "image": "sbx-kit-src:opencode-123456abcdef",
        "kind": "workload",
        "permissions": {},
    }
    spec = record["Spec"]
    spec["GatedCredentialServices"] = None
    if issue == "permission":
        kit["permissions"]["credentialsRuntime"] = ["mock"]
    elif issue == "digest":
        kit["digest"] = "sha256:" + "b" * 64
    elif issue == "services":
        spec["GatedCredentialServices"] = ["mock"]
    elif issue == "runtime_services":
        spec["credential_services"] = ["mock"]
    spec["kit_lock"] = json.dumps({"version": 1, "kits": [kit]})
    path.write_text(json.dumps(record))
    if issue is None:
        preflight.inspect_sandbox("local-worker", time.monotonic() + 5, None, {})
    else:
        reject(monkeypatch)


@pytest.mark.parametrize(
    ("key", "value"),
    [
        ("Environment", {"MY_VAR": "synthetic"}),
        ("AdditionalWorkspaces", ["mock-ro"]),
        ("SourceRepoDir", "/mock"),
        ("WorkspaceDir", "/mock"),
        ("Skills", "readonly"),
        ("ManagedSSHProfile", "mock"),
        ("KitSSHAgent", {"Granted": True}),
        ("UseOAuth", True),
        ("MCP", {"Static": False}),
        ("MCP", {"Static": 1}),
        ("MCP", {"Static": True, "Servers": ["mock"]}),
        ("KitGitIdentity", {"Granted": True, "Name": "synthetic", "Email": ""}),
        ("Credentials", None),
    ],
)
def test_unsafe_saved_spec_prevents_launch(config, monkeypatch, key, value):
    _, record, path, _, _ = config
    record["Spec"][key] = value
    path.write_text(json.dumps(record))
    reject(monkeypatch)


@pytest.mark.parametrize(
    "issue",
    [
        "missing",
        "unreadable_json",
        "duplicate_key",
        "wrong_id",
        "missing_env",
        "bindings",
        "injected_values",
        "oversize",
        "invalid_utf8",
    ],
)
def test_uninspectable_or_conflicting_daemon_record(config, monkeypatch, issue):
    _, record, path, _, _ = config
    if issue == "missing":
        path.unlink()
    elif issue == "unreadable_json":
        path.write_text("{")
    elif issue == "oversize":
        monkeypatch.setattr(preflight, "MAX_REPORT", 16)
    elif issue == "invalid_utf8":
        path.write_bytes(b"\xff")
    elif issue == "duplicate_key":
        path.write_text(path.read_text().replace('"ID":', '"ID": "other", "ID":'))
    else:
        if issue == "wrong_id":
            record["ID"] = "stale-id"
        if issue == "missing_env":
            del record["Spec"]["Environment"]
        if issue == "bindings":
            record["Spec"]["Credentials"]["BindingsPath"] = "/mock"
        if issue == "injected_values":
            record["Spec"]["Credentials"]["Values"] = {"x": "synthetic"}
        path.write_text(json.dumps(record))
    reject(monkeypatch)


@pytest.mark.parametrize(
    ("key", "value"),
    [
        ("secrets", ["mock"]),
        ("custom_secrets", ["mock"]),
        ("shadowed_services", ["mock"]),
        ("env_only_count", 1),
        ("env_only_count", False),
        ("unexpected_field", []),
    ],
)
def test_rejects_nonempty_or_ambiguous_secret_inventory(
    config, monkeypatch, key, value
):
    config[3][key] = value
    reject(monkeypatch)


def test_scoped_secret_rejected_even_when_global_empty(config, monkeypatch):
    reader = config[-1]
    read = reader.side_effect
    reader.side_effect = lambda args, *rest: (
        b"{}" if "--sandbox" in args else read(args, *rest)
    )
    reject(monkeypatch)


@pytest.mark.parametrize(
    "response", [b"sbx version v0.56.0", b"Usage: sbx inspect ...", b""]
)
def test_unsupported_cli_fails_closed(config, monkeypatch, response):
    config[-1].side_effect = None
    config[-1].return_value = response
    reject(monkeypatch)


def test_inspection_failure_and_custom_target_do_not_launch(config, monkeypatch):
    config[-1].side_effect = OSError("daemon unavailable")
    reject(monkeypatch)
    monkeypatch.setenv("DOCKER_SANDBOXES_API", "custom")
    reject(monkeypatch)
    reject(monkeypatch, "../local-worker")


def test_inspection_client_failure_is_bounded_and_reaped(monkeypatch):
    rd, wr = os.pipe()
    empty, end = os.pipe()
    os.close(end)
    os.write(wr, b"x" * 16)
    os.close(wr)
    proc = Mock(
        stdout=os.fdopen(rd, "rb"), stderr=os.fdopen(empty, "rb"), returncode=None
    )
    launch = Mock(return_value=proc)
    monkeypatch.setattr(subprocess, "Popen", launch)
    monkeypatch.setattr(preflight, "MAX_REPORT", 8)
    with pytest.raises(preflight.PreflightError, match="limit"):
        preflight._read_cli(
            ["inspect", "local-worker", "--format", "json"],
            time.monotonic() + 5,
            None,
            {},
        )
    proc.kill.assert_called_once()
    proc.wait.assert_called_once()
    assert proc.stdout.closed and proc.stderr.closed
    assert launch.call_args.args[0][:3] == ["sbx", "--no-input", "inspect"]


@pytest.mark.parametrize("replace_at", ["inventory", "inspect"])
def test_known_runtime_preflight_rejects_replacement(config, monkeypatch, replace_at):
    report, _, _, _, reader = config
    expected = report["id"]
    other = "90b1c88a-6c8c-4368-a849-4ae3baa16cd4"
    original = reader.side_effect

    def read(args, *rest):
        if args == ["ls", "--json"]:
            return json.dumps(
                [
                    {
                        "name": "local-worker",
                        "id": other if replace_at == "inventory" else expected,
                    }
                ]
            ).encode()
        if replace_at == "inventory" and args[0] == "inspect":
            pytest.fail("replacement reached name-based inspection")
        return original(args, *rest)

    report["id"] = other
    reader.side_effect = read
    client = Mock()
    monkeypatch.setattr(subprocess, "Popen", client)
    result = run("prompt", RunnerConfig(sandbox_id=expected))
    assert result.termination_reason == "preflight_error"
    assert "identity" in result.error
    client.assert_not_called()
