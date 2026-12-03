"""Read-only checks for the verified sbx v0.55.0 macOS local backend."""

import os
import re
import subprocess
from contextlib import closing
from pathlib import Path
from threading import Event
from typing import TypeGuard

from .json_data import json_object, json_value
from .process import chunks, close_pipes, kill_and_reap, remaining

MAX_REPORT = 1024 * 1024
RUNTIME_DIR = (
    Path.home()
    / "Library/Application Support/com.docker.sandboxes/sandboxes/sandboxd/runtimes"
)
VERSION = "v0.55.0"
SANDBOX_NAME = re.compile(r"[a-zA-Z0-9][a-zA-Z0-9.-]{0,61}[a-zA-Z0-9]")
SANDBOX_ID = re.compile(r"[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}")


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
    interruption = None

    def mark_interrupt(exc: KeyboardInterrupt) -> None:
        nonlocal interruption
        interruption = exc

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
        errors = (
            kill_and_reap(proc, "inspection", mark_interrupt)
            if proc.returncode is None
            else []
        )
        errors.extend(close_pipes(proc, mark_interrupt))
        if errors:
            exc.add_note("; ".join(errors))
        if interruption is not None and not isinstance(exc, KeyboardInterrupt):
            raise exc from interruption
        raise
    close_errors = close_pipes(proc, mark_interrupt)
    if close_errors:
        exc = PreflightError("failed to close inspection pipes")
        exc.add_note("; ".join(close_errors))
        raise exc from interruption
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


def check_daemon_environment() -> None:
    if any(
        os.environ.get(key)
        for key in ("DOCKER_SANDBOXES_API", "SANDBOXES_STORAGE_ROOT", "XDG_CONFIG_HOME")
    ):
        raise PreflightError(
            "unsupported custom daemon endpoint or configuration location"
        )


def inventory_identity(
    raw: bytes, name: str, *, expected_id: str | None = None
) -> str | None:
    try:
        report = json_value(raw)
    except (ValueError, RecursionError) as exc:
        raise PreflightError("unrecognized sandbox inventory") from exc
    if not isinstance(report, list):
        raise PreflightError("unrecognized sandbox inventory")
    names: dict[str, str] = {}
    ids: set[str] = set()
    for row in report:
        if not isinstance(row, dict):
            raise PreflightError("unrecognized sandbox inventory entry")
        worker, worker_id = row.get("name"), row.get("id")
        if (
            not isinstance(worker, str)
            or not worker
            or not isinstance(worker_id, str)
            or not SANDBOX_ID.fullmatch(worker_id)
        ):
            raise PreflightError("invalid name or immutable ID in sandbox inventory")
        if worker in names or worker_id in ids:
            raise PreflightError("ambiguous sandbox inventory")
        names[worker] = worker_id
        ids.add(worker_id)
    current_id = names.get(name)
    if expected_id is not None and expected_id in ids and current_id != expected_id:
        raise PreflightError("sandbox ID appears under a different inventory name")
    return current_id


def _check_cli_version(
    deadline: float, cancel: Event | None, env: dict[str, str]
) -> None:
    version = _read_cli(["version"], deadline, cancel, env).split()
    if version[:3] != [b"sbx", b"version", VERSION.encode()]:
        raise PreflightError("unsupported sbx CLI version")


def _match_inventory_identity(
    name: str,
    expected_id: str,
    deadline: float,
    cancel: Event | None,
    env: dict[str, str],
) -> None:
    worker_id = inventory_identity(
        _read_cli(["ls", "--json"], deadline, cancel, env), name
    )
    if worker_id != expected_id:
        raise PreflightError("sandbox identity is unresolved or no longer matches")


def check_sandbox_identity(
    name: str,
    expected_id: str | None,
    deadline: float,
    env: dict[str, str],
    cancel: Event | None = None,
) -> None:
    """Check a recorded identity before a name-based operation."""
    check_daemon_environment()
    if not SANDBOX_NAME.fullmatch(name) or not valid_sandbox_id(expected_id):
        raise PreflightError("sandbox identity was not recorded")
    _check_cli_version(deadline, cancel, env)
    _match_inventory_identity(name, expected_id, deadline, cancel, env)


def valid_sandbox_id(value: object) -> TypeGuard[str]:
    return isinstance(value, str) and SANDBOX_ID.fullmatch(value) is not None


def inspect_sandbox(
    name: str,
    deadline: float,
    cancel: Event | None,
    env: dict[str, str],
    expected_id: str | None = None,
) -> str:
    return inspect_sandbox_report(name, deadline, cancel, env, expected_id=expected_id)[
        "id"
    ]


def inspect_sandbox_report(
    name: str,
    deadline: float,
    cancel: Event | None,
    env: dict[str, str],
    *,
    provisioning: bool = False,
    expected_id: str | None = None,
) -> dict:
    check_daemon_environment()
    if not SANDBOX_NAME.fullmatch(name):
        raise PreflightError("invalid local sandbox name")
    if expected_id is not None and not valid_sandbox_id(expected_id):
        raise PreflightError("invalid recorded sandbox identity")
    _check_cli_version(deadline, cancel, env)
    if expected_id is not None:
        _match_inventory_identity(name, expected_id, deadline, cancel, env)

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
    if provisioning:
        # A newly created v0.55.0 workload can omit these fields before its
        # first boot. The exact static-empty saved MCP spec is still mandatory.
        for field in ("mcp_mode", "mcp_servers"):
            if field not in report:
                del expected[field]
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
        or not valid_sandbox_id(report.get("id"))
    ):
        raise PreflightError("unsafe or unsupported sbx inspect report")
    if expected_id is not None and report["id"] != expected_id:
        raise PreflightError("sandbox identity changed during inspection")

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
    return report
