"""Read-only checks for the verified sbx v0.55.0 macOS local backend."""

import os
import re
import subprocess
from contextlib import closing
from pathlib import Path
from threading import Event
from typing import TypeGuard

from .json_data import json_object
from .process import chunks, close_pipes, kill_and_reap, remaining

MAX_REPORT = 1024 * 1024
RUNTIME_DIR = (
    Path.home()
    / "Library/Application Support/com.docker.sandboxes/sandboxes/sandboxd/runtimes"
)
VERSION = "v0.55.0"


class PreflightError(Exception):
    pass


def client_env() -> dict[str, str]:
    # The same client environment selects the local daemon for every operation.
    return {
        k: os.environ[k]
        for k in ("HOME", "PATH", "USER", "TMPDIR", "LANG")
        if k in os.environ
    }


def _read_cli(
    args: list[str], deadline: float, cancel: Event | None, env: dict[str, str]
) -> bytes:
    remaining(deadline, cancel)
    proc = subprocess.Popen(
        ["sbx", "--no-input", *args],
        env=env,
        start_new_session=True,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    output = bytearray()
    try:
        with closing(chunks(proc, deadline, cancel)) as stream:
            for stdout, chunk in stream:
                if stdout:
                    if len(output) + len(chunk) > MAX_REPORT:
                        raise PreflightError("sbx inspection exceeded the report limit")
                    output.extend(chunk)
        if proc.returncode != 0:
            raise PreflightError(f"sbx {args[0]} exited {proc.returncode}")
    except BaseException as exc:
        errors = kill_and_reap(proc, "inspection") if proc.returncode is None else []
        errors.extend(close_pipes(proc))
        if errors:
            exc.add_note("; ".join(errors))
        raise
    close_errors = close_pipes(proc)
    if close_errors:
        exc = PreflightError("failed to close inspection pipes")
        exc.add_note("; ".join(close_errors))
        raise exc
    return bytes(output)


def _same_value(actual: object, expected: object) -> bool:
    if isinstance(expected, dict):
        return (
            isinstance(actual, dict)
            and actual.keys() == expected.keys()
            and _matches(actual, expected)
        )
    return type(actual) is type(expected) and actual == expected


def _matches(obj: object, required: dict) -> TypeGuard[dict[str, object]]:
    # Explicit presence and type checks matter for nulls and bool/int comparisons.
    return isinstance(obj, dict) and all(
        key in obj and _same_value(obj[key], value) for key, value in required.items()
    )


def _credential_free_source_workload(spec: dict[str, object], report: dict) -> bool:
    # v0.55.0 omits auth_mode for a source workload without credential capabilities.
    # Require the saved kit lock to identify the inspected image and grant nothing.
    raw_lock = spec.get("kit_lock")
    digest = report.get("image_digest")
    references = report.get("kits")
    if (
        not isinstance(raw_lock, str)
        or not isinstance(digest, str)
        or not re.fullmatch(r"sha256:[0-9a-f]{64}", digest)
        or not isinstance(references, list)
        or len(references) != 1
        or not isinstance(references[0], str)
        or not Path(references[0]).is_absolute()
        or not _matches(spec, {"GatedCredentialServices": None})
        or spec.get("credential_services") is not None
    ):
        return False

    lock = json_object(raw_lock.encode())
    if lock.keys() != {"version", "kits"} or not _matches(lock, {"version": 1}):
        return False
    kits = lock["kits"]
    if not isinstance(kits, list) or len(kits) != 1:
        return False
    kit = kits[0]
    return (
        _matches(
            kit,
            {
                "reference": references[0],
                "digest": digest,
                "kind": "workload",
                "permissions": {},
            },
        )
        and kit.keys() == {"reference", "digest", "kind", "permissions", "image"}
        and isinstance(kit["image"], str)
        and bool(re.fullmatch(r"sbx-kit-src:opencode-[0-9a-f]{12}", kit["image"]))
    )


def inspect_sandbox(
    name: str, deadline: float, cancel: Event | None, env: dict[str, str]
) -> None:
    if any(
        os.environ.get(key)
        for key in ("DOCKER_SANDBOXES_API", "SANDBOXES_STORAGE_ROOT", "XDG_CONFIG_HOME")
    ):
        raise PreflightError(
            "unsupported custom daemon endpoint or configuration location"
        )
    if not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9.-]{0,61}[a-zA-Z0-9]", name):
        raise PreflightError("invalid local sandbox name")
    version = _read_cli(["version"], deadline, cancel, env).split()
    if version[:3] != [b"sbx", b"version", VERSION.encode()]:
        raise PreflightError("unsupported sbx CLI version")

    report = json_object(
        _read_cli(["inspect", name, "--format", "json"], deadline, cancel, env)
    )
    expected = {
        "name": name,
        "daemon_version": VERSION,
        "agent": "opencode",
        "host_mounts": [],
        "runtime_mounts": [],
        "working_dir": "",
        "mcp_mode": "static",
        "mcp_servers": [],
        "sessions": 0,
    }
    # This release omits optional fields such as secrets and clone source when empty.
    known = set(expected) | {
        "id",
        "created_at",
        "kits",
        "state",
        "created_version",
        "image",
        "image_digest",
        "cpus",
        "memory",
        "auth_mode",
        "network",
        "network_policy",
        "proxy",
        "mcp_gateway",
        "daemon_uptime",
        "uptime",  # Reported for running sandboxes on v0.55.0.
        "effective_working_dir",
    }
    if (
        not _matches(report, expected)
        or report.keys() - known
        or ("uptime" in report and not isinstance(report["uptime"], str))
        or (
            "auth_mode" in report
            and report["auth_mode"] not in ("none", "none · openai")
        )
        or type(report.get("mcp_gateway")) is not bool
        or report.get("state") not in ("running", "stopped")
        or not isinstance(report.get("id"), str)
        or not report["id"]
    ):
        raise PreflightError("unsafe or unsupported sbx inspect report")

    # inspect does not expose custom creation environment or shared skills mode.
    # This is a version-specific, read-only dependency on the daemon's saved spec.
    with (RUNTIME_DIR / f"{name}.json").open("rb") as record:
        raw = record.read(MAX_REPORT + 1)
    if len(raw) > MAX_REPORT:
        raise PreflightError("daemon record exceeds inspection limit")
    runtime = json_object(raw)
    spec = runtime.get("Spec")
    if not _matches(
        runtime, {"ID": report["id"], "backend": "docker-next"}
    ) or not _matches(
        spec,
        {
            "RuntimeName": name,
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
        },
    ):
        raise PreflightError(
            "unverified mounts, environment, credentials or MCP in daemon record"
        )
    credentials = spec.get("Credentials")
    expected_credentials = {
        "Scope": "",
        "Services": None,
        "Sources": {},
        "Values": None,
        "CustomSecrets": None,
        "BindingsPath": str(Path.home() / ".config/sbx/credentials.yaml"),
    }
    if (
        not _matches(credentials, expected_credentials)
        or credentials.keys() != expected_credentials.keys()
    ):
        raise PreflightError("unverified credential bindings in daemon record")

    if "auth_mode" not in report and not _credential_free_source_workload(spec, report):
        raise PreflightError("unverified auth mode in sbx inspect report")

    for scope in (["--global"], ["--sandbox", name]):
        inventory = json_object(
            _read_cli(["secret", "ls", "--json", *scope], deadline, cancel, env)
        )
        empty = {
            "secrets": [],
            "custom_secrets": [],
            "shadowed_services": [],
            "env_only_count": 0,
        }
        if inventory.keys() != empty.keys() or not _matches(inventory, empty):
            raise PreflightError("nonempty or unrecognized credential inventory")
