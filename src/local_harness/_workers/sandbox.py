"""Bounded local sandbox control for benchmark workloads."""

import os
import pwd
import subprocess
import time
import uuid
from contextlib import closing, contextmanager
from datetime import datetime
from pathlib import Path
from threading import Event

from local_harness._diagnostics import _diagnose
from local_harness.json_data import json_object, json_value
from local_harness.preflight import (
    MAX_REPORT,
    RUNTIME_DIR,
    SANDBOX_NAME,
    VERSION,
    PreflightError,
    check_daemon_environment,
    client_env,
    inspect_sandbox_report,
    inventory_identity,
    valid_sandbox_id,
)
from local_harness.process import (
    chunks,
    close_pipes,
    kill_and_reap,
    remaining,
)
from local_harness.sandbox import (
    IMAGE_DIGEST,
    SandboxIdentityError,
    parse_identity_report,
    sandbox_stop_confirmed,
)

from .lifecycle import (
    ACTIVE,
    PilotFailure,
    cleanup_confirmed,  # noqa: F401 - shared public check
    enroll,
    note_issue,
    require,
    require_continuation,
)

SBX = ("sbx", "--no-input")
CANCEL = Event()
IMAGE = "sha256:64c1ff19835714265054b6d615e93e00be9971d52f47a8b9ad0eb626aa3b777b"
TEMPLATE_REPO = "docker.io/library/sandbox-kit-assembled"
OFFLINE_TEMPLATE = f"{TEMPLATE_REPO}@{IMAGE}"
BUILTIN_KIT = "docker.io/sbx/opencode@sha256:4c916ce4aedcaebc2d76a1b68fe5f5fa16992331aa687ef159ae348d0f7cb3a6"
HTTP = (
    ("GET", "/api/tags"),
    ("POST", "/api/show"),
    ("POST", "/v1/chat/completions"),
)
KIT = Path(__file__).resolve().parents[3] / "kits" / "opencode"


class MalformedInventory(PreflightError):
    """The sandbox inventory could not establish any identities."""


def command(deadline, argv, *, timeout=30, cancel=CANCEL, env=None, capture=MAX_REPORT):
    deadline = min(deadline, time.monotonic() + timeout)
    remaining(deadline, cancel)
    process = subprocess.Popen(
        argv,
        env=env,
        start_new_session=True,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    output = bytearray()
    errors = bytearray()
    try:
        with closing(chunks(process, deadline, cancel)) as stream:
            for stdout, chunk in stream:
                buffer = output if stdout else errors
                require(
                    len(buffer) + len(chunk) <= capture,
                    "client output exceeded its bound",
                )
                buffer.extend(chunk)
        remaining(deadline, cancel)
        if process.returncode:
            raise subprocess.CalledProcessError(process.returncode, argv)
    except BaseException as exc:
        cleanup = (
            kill_and_reap(process, "benchmark client")
            if process.returncode is None
            else []
        )
        cleanup.extend(close_pipes(process))
        for error in cleanup:
            note_issue(error)
            exc.add_note(error)
        raise
    cleanup = close_pipes(process)
    for error in cleanup:
        note_issue(error)
    require(not cleanup, "benchmark client pipe cleanup failed")
    return bytes(output)


def sbx(deadline, *args, timeout=30, cancel=CANCEL, builder=False, capture=MAX_REPORT):
    check_daemon_environment()
    env = client_env()
    # The local daemon and its saved spec use the current operator's home.
    if env.get("HOME") != pwd.getpwuid(os.geteuid()).pw_dir:
        raise PreflightError("unsupported benchmark client home")
    if builder:
        env["SBX_KIT_BUILDER"] = "sandbox"
    return command(
        deadline,
        (*SBX, *args),
        timeout=timeout,
        cancel=cancel,
        env=env,
        capture=capture,
    )


def check_daemon(deadline, cancel=CANCEL):
    version = sbx(deadline, "version", cancel=cancel).split()
    if version[:3] != [b"sbx", b"version", VERSION.encode()]:
        raise PreflightError("unsupported sbx CLI version")
    status = json_object(sbx(deadline, "daemon", "status", "--json", cancel=cancel))
    if (
        status.get("status") != "running"
        or status.get("socket") != str(RUNTIME_DIR.parent / "sandboxd.sock")
        or not isinstance(status.get("update"), dict)
        or status["update"].get("running_version") != VERSION
    ):
        raise PreflightError("unsupported or unavailable local sandbox daemon")


def check_global_credentials(deadline, *, cancel=CANCEL):
    inventory = json_object(
        sbx(deadline, "secret", "ls", "--json", "--global", cancel=cancel)
    )
    require(
        inventory
        == {
            "secrets": [],
            "custom_secrets": [],
            "shadowed_services": [],
            "env_only_count": 0,
        }
        and type(inventory["env_only_count"]) is int,
        "nonempty or unrecognized global credential inventory",
    )


def offline_create_args(deadline, *, image_digest: str = IMAGE, cancel=CANCEL):
    require(IMAGE_DIGEST.fullmatch(image_digest), "invalid offline image digest")
    shortcut = json_object(
        sbx(
            deadline,
            "settings",
            "get",
            "kit.shortcuts.opencode",
            "--json",
            cancel=cancel,
        )
    )
    require(
        shortcut.get("key") == "kit.shortcuts.opencode" and shortcut.get("value") == "",
        "custom OpenCode kit shortcut",
    )
    images = json_value(
        sbx(
            deadline,
            "template",
            "ls",
            "--all",
            "--digests",
            "--no-trunc",
            "--json",
            cancel=cancel,
        )
    )
    require(
        isinstance(images, list)
        and all(
            isinstance(item, dict)
            and isinstance(item.get("repository"), str)
            and isinstance(item.get("digest"), str)
            for item in images
        ),
        "unrecognized cached template inventory",
    )
    cached = {(item["repository"], item["digest"]) for item in images}
    require(
        (TEMPLATE_REPO, image_digest) in cached
        and (TEMPLATE_REPO, BUILTIN_KIT.split("@")[1]) in cached,
        "pinned offline image or built-in kit is absent from the local cache",
    )
    return (
        "--pull",
        "never",
        "--template",
        f"{TEMPLATE_REPO}@{image_digest}",
        "--deny-network",
        "**",
        BUILTIN_KIT,  # The daemon's floating "opencode" alias can change.
    )


def inventory_id(deadline, name, cancel=CANCEL, *, expected_id: str | None = None):
    require(SANDBOX_NAME.fullmatch(name) is not None, "invalid sandbox name")
    raw = sbx(deadline, "ls", "--json", cancel=cancel)
    try:
        return inventory_identity(raw, name, expected_id=expected_id)
    except PreflightError as exc:
        raise MalformedInventory(str(exc)) from exc


def inspect_identity(deadline, worker, worker_id, *, cancel=CANCEL):
    require(
        valid_sandbox_id(worker_id),
        "sandbox identity was not recorded",
    )
    require(
        inventory_id(deadline, worker, cancel) == worker_id,
        "sandbox identity no longer matches",
    )
    try:
        raw = sbx(deadline, "inspect", worker, "--json", cancel=cancel)
        return parse_identity_report(raw, worker, worker_id)
    except SandboxIdentityError as exc:
        raise PilotFailure(str(exc)) from exc
    except (ValueError, RecursionError) as exc:
        raise PreflightError("malformed benchmark sandbox inspection") from exc


def strings(value):
    return isinstance(value, list) and all(isinstance(item, str) for item in value)


def policy_rules(raw):
    rules = json_object(raw).get("rules")
    require(isinstance(rules, list), "unrecognized policy rules")
    ids = set()
    for rule in rules:
        require(
            isinstance(rule, dict)
            and all(
                isinstance(rule.get(key), str) and rule[key]
                for key in ("id", "scope", "decision", "status", "resource_type")
            )
            and rule["id"] not in ids
            and rule["decision"] in {"deny", "allow"}
            and rule["resource_type"]
            in {"network", "http", "filesystem:read", "filesystem:write"}
            and (
                rule["scope"] == "global"
                or rule["scope"].startswith("sandbox:")
                and SANDBOX_NAME.fullmatch(rule["scope"].removeprefix("sandbox:"))
            )
            and (
                "applies_to" not in rule
                or rule["applies_to"]
                == ("all" if rule["scope"] == "global" else rule["scope"])
            )
            and strings(rule.get("resources"))
            and ("actions" not in rule or strings(rule["actions"]))
            and ("editable" not in rule or type(rule["editable"]) is bool)
            and ("provenance" not in rule or isinstance(rule["provenance"], dict))
            and (
                rule["resource_type"] != "http"
                or (
                    strings(rule.get("methods"))
                    and isinstance(rule.get("http_targets"), list)
                    and all(
                        isinstance(target, dict)
                        and target.keys() == {"host", "path"}
                        and all(isinstance(value, str) for value in target.values())
                        for target in rule["http_targets"]
                    )
                )
            ),
            "malformed or ambiguous policy rule",
        )
        ids.add(rule["id"])
    return rules


def audit(deadline, worker, expected, *, offline_template=False, cancel=CANCEL):
    args = ("policy", "ls", worker, "--json") if worker else ("policy", "ls", "--json")
    rules = policy_rules(sbx(deadline, *args, cancel=cancel))
    require(
        any(
            rule["id"] == "default-deny-all"
            and rule["decision"] == "deny"
            and rule["status"] == "active"
            and rule["resources"] == ["**"]
            and rule["scope"] == "global"
            and rule["resource_type"] == "network"
            for rule in rules
        ),
        "missing global network deny",
    )
    allows = [
        rule
        for rule in rules
        if rule["decision"] == "allow"
        and not rule["resource_type"].startswith("filesystem:")
        and (worker is not None or not rule["scope"].startswith("sandbox:"))
    ]
    if offline_template:
        # v0.55.0 adds a read-only provider allowance for the built-in kit.
        # Require the explicit sandbox deny-all installed at creation, which
        # takes precedence over that allowance. Reject any other allows.
        scope = f"sandbox:{worker}"
        require(
            not expected
            and any(
                rule["scope"] == scope
                and rule["id"] != "default-deny-all"
                and rule["decision"] == "deny"
                and rule["status"] == "active"
                and rule["resource_type"] == "network"
                and rule["resources"] == ["**"]
                and set(rule.get("actions", ()))
                == {"net:connect:tcp", "net:connect:udp"}
                for rule in rules
            ),
            "missing explicit offline sandbox deny-all",
        )
        require(
            all(
                rule["scope"] == scope
                and rule.get("name") == f"kit:{worker}"
                and rule.get("editable") is False
                and rule["resource_type"] == "network"
                and rule.get("provenance")
                == {"created_via": "provisioned", "source": "sandboxes"}
                for rule in allows
            ),
            "unexpected offline verifier network allowance",
        )
        return rules
    require(len(allows) == len(expected), "unexpected egress allowance")
    for method, path in expected:
        require(
            sum(
                rule["resource_type"] == "http"
                and rule["scope"] == f"sandbox:{worker}"
                and rule["status"] == "active"
                and rule["methods"] == [method]
                and rule["http_targets"] == [{"host": "localhost:11434", "path": path}]
                and rule["resources"] == ["localhost:11434"]
                for rule in allows
            )
            == 1,
            "unexpected Ollama route policy",
        )

    return rules


def checked_workload(
    deadline, worker, state, *, provisioning=False, stopped=False, cancel=CANCEL
):
    worker_id = state.get("sandbox_id")
    require(
        valid_sandbox_id(worker_id),
        "sandbox identity was not recorded",
    )
    check_daemon(deadline, cancel)
    info = inspect_identity(deadline, worker, worker_id, cancel=cancel)
    require(
        not stopped or info["state"] == "stopped",
        "historical sandbox must already be stopped",
    )
    try:
        report = inspect_sandbox_report(
            worker,
            deadline,
            cancel,
            client_env(),
            provisioning=provisioning,
            expected_id=worker_id,
        )
    except BaseException as exc:
        for note in getattr(exc, "__notes__", ()):
            note_issue(note)
        raise
    require(report["id"] == worker_id, "sandbox identity changed during preflight")
    require(
        not stopped or report["state"] == "stopped", "historical sandbox became active"
    )
    require(
        report.get("image_digest") == state.get("expected_image", IMAGE),
        "unexpected kit image",
    )
    if state.get("offline_template"):
        require(
            report.get("kits") == [BUILTIN_KIT],
            "unexpected built-in kit for offline verifier",
        )
    require(
        (report.get("cpus"), report.get("memory")) == (2, "2g"),
        "unexpected worker resources",
    )
    audit(
        deadline,
        worker,
        HTTP if state["network"] else (),
        offline_template=state.get("offline_template", False),
        cancel=cancel,
    )
    remaining(deadline, cancel)
    return report


def stop(worker, workers):
    state = workers[worker]
    deadline = time.monotonic() + 40
    state.pop("final_state", None)
    try:
        worker_id = state.get("sandbox_id")
        require(valid_sandbox_id(worker_id), "sandbox identity was not recorded")
        check_daemon(deadline, None)
        report = inspect_identity(deadline, worker, worker_id, cancel=None)
        expected_image = state.get("expected_image")
        require(
            expected_image is None or report["image_digest"] == expected_image,
            "sandbox image changed before cleanup",
        )
        if report["state"] != "stopped":
            sbx(deadline, "stop", worker, cancel=None)
            report = inspect_identity(deadline, worker, worker_id, cancel=None)
        require(
            sandbox_stop_confirmed(report, worker_id, expected_image=expected_image),
            "sandbox stop not confirmed",
        )
    except (Exception, KeyboardInterrupt) as exc:
        state["cleanup_unresolved"] = True
        state.setdefault("cleanup_errors", []).append(
            (str(exc) or type(exc).__name__)[:512]
        )
        raise
    state.pop("cleanup_unresolved", None)
    state["final_state"] = "stopped"


@contextmanager
def stop_after(worker, workers):
    state = workers[worker]
    active = ACTIVE.get()
    if state.get("final_state") == "stopped":
        require_continuation()
        require(valid_sandbox_id(state.get("sandbox_id")), "missing reopen identity")
        state.setdefault("expected_image", IMAGE)
        enroll(worker, state, phase="reopen")
        state.pop("final_state")
    elif active is not None:
        require(active.workers.get(worker) is state, "sandbox was not reserved")
    try:
        yield
    except BaseException as primary:
        try:
            stop(worker, workers)
        except (Exception, KeyboardInterrupt) as cleanup:  # noqa: BLE001
            primary.add_note(f"sandbox cleanup: {cleanup}"[:512])
        raise
    else:
        stop(worker, workers)


def reconcile_create(
    worker, state, requested_at, *, expected_image: str, candidate_id=None
):
    # The CLI may return before sandboxd finishes. Under exclusive use of
    # the reserved name, require a matching daemon, creation time and image.
    # This emergency window is separate from the interrupted operation.
    deadline = time.monotonic() + 5
    check_daemon(deadline, None)
    while True:
        remaining(deadline, None)
        try:
            worker_id = inventory_id(deadline, worker, None)
            report = None
            if worker_id is not None:
                require(
                    candidate_id is None or worker_id == candidate_id,
                    "sandbox identity changed during creation reconciliation",
                )
                candidate_id = worker_id
                report = inspect_identity(deadline, worker, worker_id, cancel=None)
        except MalformedInventory:
            report = None
        if report is not None:
            require(isinstance(report.get("created_at"), str), "missing creation time")
            created = datetime.fromisoformat(report["created_at"])
            require(
                created.tzinfo is not None
                and requested_at - 1 <= created.timestamp() <= time.time() + 1
                and report.get("created_version") == VERSION
                and report.get("image_digest") == expected_image,
                "ambiguous creation did not identify this reservation",
            )
            remaining(deadline, None)
            state.update(sandbox_id=worker_id, created=True)
            return
        time.sleep(min(0.1, remaining(deadline, None)))


@contextmanager
def track_creation(
    deadline, worker, workers, state, *, expected_image: str, cancel=CANCEL
):
    active = ACTIVE.get()
    if active is None or active.workers.get(worker) is not state:
        reserve_worker(worker, workers, state, expected_image=expected_image)
    require(
        inventory_id(deadline, worker, cancel) is None,
        "sandbox reservation already exists",
    )
    enroll(worker, state, phase="create")
    state.update(creation_attempted=True, expected_image=expected_image)
    requested_at = time.time()
    worker_id = None
    try:
        yield
        worker_id = inventory_id(deadline, worker, cancel)
        require(worker_id is not None, "created sandbox is absent from inventory")
        report = inspect_identity(deadline, worker, worker_id, cancel=cancel)
        require(report["image_digest"] == expected_image, "unexpected kit image")
        remaining(deadline, cancel)
        state.update(sandbox_id=worker_id, created=True)
        enroll(worker, state, phase="identified")
    except BaseException as exc:
        # The create request can already have reached the daemon even if a
        # subsequent command or response parser failed unexpectedly.
        try:
            reconcile_create(
                worker,
                state,
                requested_at,
                expected_image=expected_image,
                candidate_id=worker_id,
            )
        except (Exception, KeyboardInterrupt) as error:  # noqa: BLE001
            state["creation_unconfirmed"] = (str(error) or type(error).__name__)[:512]
        else:
            try:
                enroll(worker, state, phase="identified")
            except (Exception, KeyboardInterrupt) as error:  # noqa: BLE001
                note_issue("could not durably record reconciled sandbox identity")
                exc.add_note(str(error)[:512])
            try:
                stop(worker, workers)
            except (Exception, KeyboardInterrupt) as error:  # noqa: BLE001
                exc.add_note(str(error)[:512])
        raise


def cleanup_workers(data):
    workers = data["workers"]
    for worker, state in workers.items():
        if state.get("creation_unconfirmed"):
            data["cleanup_failed"] = True
        elif state.get("creation_attempted") is not False and (
            state.get("final_state") != "stopped" or state.get("cleanup_unresolved")
        ):
            try:
                stop(worker, workers)
            except (Exception, KeyboardInterrupt) as exc:  # noqa: BLE001
                data["cleanup_failed"] = True
                state["cleanup_unresolved"] = True
                errors = state.setdefault("cleanup_errors", [])
                message = (str(exc) or type(exc).__name__)[:512]
                if not errors or errors[-1] != message:
                    errors.append(message)
                note_issue(message)


def reserve_worker(worker, workers, state, *, expected_image):
    require_continuation()
    state.update(creation_attempted=False, expected_image=expected_image)
    enroll(worker, state, phase="provision")
    workers[worker] = state


def provision(
    deadline, workers, role, network, *, image_digest: str = IMAGE, cancel=CANCEL
):
    require(
        not network or image_digest == IMAGE,
        "custom images require offline provisioning",
    )
    worker = f"orn-adapt-{role}-{uuid.uuid4().hex}"
    state = {
        "role": role,
        "network": network,
        "offline_template": not network,
    }
    reserve_worker(worker, workers, state, expected_image=image_digest)
    check_daemon(deadline, cancel)
    audit(deadline, None, (), cancel=cancel)
    check_global_credentials(deadline, cancel=cancel)
    image_args = (
        (str(KIT),)
        if network
        else offline_create_args(deadline, image_digest=image_digest, cancel=cancel)
    )
    with track_creation(
        deadline, worker, workers, state, expected_image=image_digest, cancel=cancel
    ):
        sbx(
            deadline,
            "create",
            "--name",
            worker,
            "--cpus",
            "2",
            "--memory",
            "2g",
            "--skills",
            "off",
            "--static-mcp",
            "none",
            *image_args,
            timeout=120,
            builder=network,
            cancel=cancel,
        )
    try:
        if network:
            configure_workload(deadline, worker, state, cancel=cancel)
        else:
            with _diagnose("verifier_provisioning", "audit offline worker", deadline):
                configure_workload(deadline, worker, state, cancel=cancel)
    except BaseException as exc:
        try:
            stop(worker, workers)
        except (Exception, KeyboardInterrupt) as error:  # noqa: BLE001
            exc.add_note(str(error)[:512])
        raise
    return worker


def configure_workload(deadline, worker, state, *, cancel=CANCEL):
    report = checked_workload(
        deadline, worker, {**state, "network": False}, provisioning=True, cancel=cancel
    )
    if "mcp_mode" not in report or "mcp_servers" not in report:
        # Provisioning can initialize the runtime report with a fixed no-op
        # only after the saved static-empty MCP spec and deny policy pass.
        sbx(deadline, "exec", "--no-progress", worker, "--", "/bin/true", cancel=cancel)
        checked_workload(deadline, worker, {**state, "network": False}, cancel=cancel)
    if state["network"]:
        for method, path in HTTP:
            inspect_identity(deadline, worker, state["sandbox_id"], cancel=cancel)
            sbx(
                deadline,
                "policy",
                "allow",
                "network",
                "--sandbox",
                worker,
                "--method",
                method,
                "--path",
                path,
                "localhost:11434",
                cancel=cancel,
            )
    return checked_workload(deadline, worker, state, cancel=cancel)
