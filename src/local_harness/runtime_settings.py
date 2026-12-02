"""Internal preparation and staging for a disposable OpenCode workspace."""

import hashlib
import json
import math
import os
import secrets
import time
from dataclasses import dataclass, field
from importlib.resources import files
from pathlib import PurePosixPath
from threading import Event, Lock
from typing import Literal, Never

from .artifact_transport import MAX_ARTIFACT_BYTES, artifact_arguments
from .preflight import valid_sandbox_id
from .process import Cancelled, CleanupCapture, DeadlineExpired, remaining
from .runner import RunnerConfig, RunResult, run
from .task import VerificationCommand
from .verification import VerificationResult, verify

type ThinkingMode = Literal["default", "off"]
type InstructionProfile = Literal["none", "python-lightweight"]

_ORNITH = "ollama/ornith-1.5:9b"
_WORKSPACE = PurePosixPath("/home/agent/workspace")
_PROFILE_FILE = "AGENTS.md"
_OVERLAY_FILE = "opencode.json"
_ARTIFACTS = frozenset((_PROFILE_FILE, _OVERLAY_FILE))
_PYTHON = ("/usr/local/bin/python3", "-I", "-B", "-c")
# The source kit pins the OpenCode 2.4.3 executable and installs these config bytes.
_KIT_SHA256 = "b28eddacc31e15706d66b338f4e6b9016e261709543bfd682f9b34775b5b18df"

_process_marker = object()


def _refresh_process_marker() -> None:
    global _process_marker
    _process_marker = object()


if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=_refresh_process_marker)

_STAGE = (
    f"MAX_BYTES = {MAX_ARTIFACT_BYTES}\nKIT_SHA256 = {_KIT_SHA256!r}\n"
    + """
import base64
import hashlib
import json
import os
import stat
import sys
from pathlib import Path

WORKSPACE = Path("/home/agent/workspace")
CLAIM = WORKSPACE / ".local-harness-runtime-staged"
OPENCODE = "/usr/local/bin/opencode"


def read_regular(path, label):
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, "rb") as stream:
        if not stat.S_ISREG(os.fstat(stream.fileno()).st_mode):
            raise ValueError(f"expected a regular {label}")
        raw = stream.read(MAX_BYTES + 1)
    if len(raw) > MAX_BYTES:
        raise ValueError(f"{label} exceeds the size limit")
    return raw


def mode_if_present(path):
    try:
        return path.lstat().st_mode
    except FileNotFoundError:
        return None


def check_config_root(root, label, allowed_directories=()):
    # Refuse symlinked roots or parents even when the target is missing.
    for path in (*reversed(root.parents), root):
        mode = mode_if_present(path)
        if mode is None:
            return
        if not stat.S_ISDIR(mode):
            raise ValueError(f"ambiguous {label} OpenCode configuration root")
    with os.scandir(root) as entries:
        if any(
            entry.name not in allowed_directories or not entry.is_dir(follow_symlinks=False)
            for entry in entries
        ):
            raise ValueError(f"unsupported {label} OpenCode configuration")


def check_ornith():
    kit = "/opt/python-kit/opencode.json"
    home = Path("/home/agent")
    if os.environ.get("OPENCODE_CONFIG") != kit or os.environ.get("HOME") != str(home):
        raise ValueError("thinking off requires the validated Ornith kit config and home")
    for name in sorted(os.environ):
        if (
            (name.startswith("OPENCODE_")
             and name not in {"OPENCODE_CONFIG", "OPENCODE_DISABLE_AUTOUPDATE"})
            or name in {
                "XDG_CONFIG_HOME", "XDG_DATA_HOME", "XDG_CACHE_HOME", "XDG_STATE_HOME",
                "CLAUDE_CONFIG_DIR",
            }
        ):
            raise ValueError(f"unsupported OpenCode configuration environment override: {name}")
    if hashlib.sha256(read_regular(kit, "kit config")).hexdigest() != KIT_SHA256:
        raise ValueError("thinking off requires the validated Ornith Ollama Chat configuration")

    # v2.4.3 applies user config before the explicit kit, project directories
    # after direct project files, and managed settings last. Provider overlays
    # preserve fields omitted by later layers, including canonical and modelID.
    check_config_root(Path("/etc/opencode"), "managed")
    check_config_root(home / ".config" / "opencode", "user")
    check_config_root(home / ".claude", "user Claude")
    check_config_root(home / ".agents", "user agents")
    check_config_root(home / ".local" / "share" / "opencode", "user data", ("log", "repos"))
    for directory in (cwd, *cwd.parents):
        candidates = ["opencode.jsonc", ".opencode", ".claude", ".agents"]
        if directory != cwd:
            candidates.append("opencode.json")
        for name in candidates:
            if mode_if_present(directory / name) is not None:
                raise ValueError("staging conflict with existing OpenCode project config")


def stage():
    payload = "".join(sys.argv[4:])
    if len(payload) > 2 * (4 * ((MAX_BYTES + 2) // 3) + 32):
        raise ValueError("staged artifact envelope exceeds the size limit")
    entries = json.loads(payload)
    if not entries or not entries.keys() <= {"AGENTS.md", "opencode.json"}:
        raise ValueError("unexpected staged artifact")
    contents = {name: base64.b64decode(raw, validate=True) for name, raw in entries.items()}
    if any(not raw or len(raw) > MAX_BYTES for raw in contents.values()):
        raise ValueError("invalid staged artifact size")
    for name in contents:
        if mode_if_present(cwd / name) is not None:
            raise FileExistsError(f"staging conflict: {name}")
    if "opencode.json" in contents:
        check_ornith()
    try:
        with CLAIM.open("x", encoding="ascii") as output:
            output.write(sys.argv[3])
    except FileExistsError:
        raise ValueError("runtime settings already used this disposable sandbox") from None
    for name, raw in contents.items():
        with open(name, "xb") as output:
            output.write(raw)


def launch():
    if read_regular(CLAIM, "staging claim") != sys.argv[3].encode("ascii"):
        raise ValueError("stale runtime staging claim")
    digests = json.loads(sys.argv[4])
    for name, digest in digests.items():
        if hashlib.sha256(read_regular(cwd / name, "staged artifact")).hexdigest() != digest:
            raise ValueError(f"staged artifact changed: {name}")
    if "opencode.json" in digests:
        check_ornith()
        # A fresh worker has no cached catalog. Keep model inheritance tied to
        # the release snapshot for this launch.
        os.environ["OPENCODE_DISABLE_MODELS_FETCH"] = "true"
    os.execv(OPENCODE, [OPENCODE, *sys.argv[5:]])


cwd = Path.cwd()
if str(cwd) != sys.argv[1]:
    raise ValueError("staging directory does not match the requested physical path")
project_disabled = os.environ.get(
    "OPENCODE_CONFIG_PROJECT_DISABLE", os.environ.get("OPENCODE_DISABLE_PROJECT_CONFIG", "")
)
if project_disabled.lower() in ("1", "true"):
    raise ValueError(
        "OpenCode project configuration is disabled "
        "(OPENCODE_CONFIG_PROJECT_DISABLE or OPENCODE_DISABLE_PROJECT_CONFIG)"
    )
if sys.argv[2] == "stage":
    stage()
elif sys.argv[2] == "launch":
    launch()
else:
    raise ValueError("unexpected runtime settings operation")
"""
)


@dataclass(frozen=True)
class RuntimeSettings:
    thinking: ThinkingMode = "default"
    profile: InstructionProfile = "none"

    def __post_init__(self) -> None:
        if self.thinking not in ("default", "off"):
            raise ValueError("unsupported thinking mode")
        if self.profile not in ("none", "python-lightweight"):
            raise ValueError("unsupported instruction profile")


class _LaunchAdmission:
    def __init__(
        self,
        config: RunnerConfig,
        settings: RuntimeSettings,
        deadline: float,
        cancel: Event | None,
        command: tuple[str, ...],
    ) -> None:
        self._config = config
        self._settings = settings
        self._deadline = deadline
        self._cancel = cancel
        self._command = command
        self._owner = (os.getpid(), _process_marker)
        self._lock = Lock()
        self._used = False

    def __reduce_ex__(self, protocol: int) -> Never:
        raise TypeError("runtime staging admission cannot be copied or serialized")

    def consume(
        self,
        config: RunnerConfig,
        settings: RuntimeSettings,
        deadline: float,
        cancel: Event | None,
    ) -> tuple[str, ...]:
        # A child may inherit a locked mutex. The marker also guards against
        # PID reuse in descendants of a Python fork.
        if self._owner != (os.getpid(), _process_marker):
            raise ValueError(
                "runtime staging admission requires its originating process"
            )
        with self._lock:
            if self._used:
                raise ValueError("runtime staging admission was already used")
            if (
                config != self._config
                or settings != self._settings
                or deadline != self._deadline
                or cancel is not self._cancel
            ):
                raise ValueError("runtime staging admission does not match the launch")
            remaining(self._deadline, self._cancel)
            self._used = True
            return self._command


@dataclass(frozen=True)
class StagingResult:
    settings: RuntimeSettings
    profile_sha256: str | None = None
    operation: VerificationResult | None = None
    _admission: _LaunchAdmission | None = field(default=None, repr=False)

    @property
    def ready(self) -> bool:
        return self._admission is not None or (
            self.operation is None and self.settings == RuntimeSettings()
        )


def _read_asset(*parts: str) -> bytes:
    with files("local_harness").joinpath("assets", *parts).open("rb") as source:
        raw = source.read(MAX_ARTIFACT_BYTES + 1)
    if not raw or len(raw) > MAX_ARTIFACT_BYTES or b"\0" in raw:
        raise ValueError("invalid runtime settings asset")
    raw.decode("utf-8")
    return raw


def _validate_workdir(value: str) -> None:
    path = PurePosixPath(value)
    if (
        len(value.encode("utf-8")) > 1024
        or path.as_posix() != value
        or not path.is_relative_to(_WORKSPACE)
        or ".." in path.parts
        or any(len(part.encode("utf-8")) > 255 for part in path.parts)
        or any(char == "\\" or not char.isprintable() for char in value)
    ):
        raise ValueError(
            "staging requires a canonical path inside /home/agent/workspace"
        )


def stage_runtime_settings(
    config: RunnerConfig,
    settings: RuntimeSettings = RuntimeSettings(),
    *,
    execution_deadline: float,
    cancel: Event | None = None,
    _cleanup: CleanupCapture | None = None,
) -> StagingResult:
    """Prepare a fresh disposable sandbox for one configured launch.

    The trusted caller holds the sandbox exclusively and consumes the admission
    in the staging process. Discard the sandbox after use, after abandoning a
    configured launch, or after any failed or interrupted staging attempt.
    """
    if _cleanup is not None:
        _cleanup._reset()
    if not math.isfinite(execution_deadline):
        raise ValueError("staging requires a finite execution deadline")
    if settings == RuntimeSettings():
        try:
            remaining(execution_deadline, cancel)
        except Cancelled:
            return StagingResult(
                settings, operation=VerificationResult(status="cancelled")
            )
        except DeadlineExpired:
            return StagingResult(
                settings, operation=VerificationResult(status="timeout")
            )
        return StagingResult(settings)
    if settings.thinking == "off" and config.model != _ORNITH:
        raise ValueError(f"thinking off requires {_ORNITH}")
    if not valid_sandbox_id(config.sandbox_id):
        raise ValueError("staging requires a recorded sandbox ID")
    _validate_workdir(config.workdir)

    artifacts = {}
    profile_sha256 = None
    if settings.profile == "python-lightweight":
        profile = _read_asset("python-lightweight", _PROFILE_FILE)
        artifacts[_PROFILE_FILE] = profile
        profile_sha256 = hashlib.sha256(profile).hexdigest()
    if settings.thinking == "off":
        artifacts[_OVERLAY_FILE] = _read_asset("ornith-thinking-off.json")

    claim = secrets.token_hex(16)
    digests = {name: hashlib.sha256(raw).hexdigest() for name, raw in artifacts.items()}
    capture = _cleanup if _cleanup is not None else CleanupCapture()
    command = VerificationCommand(
        (
            *_PYTHON,
            _STAGE,
            config.workdir,
            "stage",
            claim,
            *artifact_arguments(artifacts, allowed_names=_ARTIFACTS),
        ),
        expected_stdout="",
    )
    stage_deadline = min(execution_deadline, time.monotonic() + command.timeout_seconds)
    operation = verify(
        command,
        config,
        execution_deadline=stage_deadline,
        cancel=cancel,
        capture_limit=1024,
        _cleanup=capture,
    )
    receipt = capture.receipt
    admission = None
    if operation.status == "passed":
        # Strict cleanup finishes on its own deadline. Check staging again after
        # reader closure and receipt publication before issuing any admission.
        try:
            remaining(stage_deadline, cancel)
        except Cancelled:
            operation.status = "cancelled"
        except DeadlineExpired:
            operation.status = "timeout"
        else:
            if (
                operation.sandbox_id == config.sandbox_id
                and operation.cleanup_error is None
                and receipt is not None
                and receipt.sandbox_id == config.sandbox_id
                and receipt.complete
            ):
                admission = _LaunchAdmission(
                    config,
                    settings,
                    execution_deadline,
                    cancel,
                    (
                        *_PYTHON,
                        _STAGE,
                        config.workdir,
                        "launch",
                        claim,
                        json.dumps(digests),
                    ),
                )
    return StagingResult(settings, profile_sha256, operation, admission)


def run_configured(
    prompt: str,
    config: RunnerConfig,
    settings: RuntimeSettings,
    *,
    staging: StagingResult | None = None,
    execution_deadline: float,
    cancel: Event | None = None,
    prior_task_generated_tokens: int = 0,
    _cleanup: CleanupCapture | None = None,
) -> RunResult:
    """Consume one successful staging admission on its exclusively held sandbox."""
    if _cleanup is not None:
        _cleanup._reset()
    try:
        if staging is None or staging._admission is None:
            raise ValueError("configured launch requires runtime staging admission")
        command = staging._admission.consume(
            config, settings, execution_deadline, cancel
        )
    except Cancelled:
        return RunResult(termination_reason="cancelled", budgets=config.budgets)
    except DeadlineExpired:
        return RunResult(termination_reason="timeout", budgets=config.budgets)
    except ValueError as exc:
        return RunResult(
            termination_reason="preflight_error", error=str(exc), budgets=config.budgets
        )
    return run(
        prompt,
        config,
        execution_deadline=execution_deadline,
        cancel=cancel,
        prior_task_generated_tokens=prior_task_generated_tokens,
        _cleanup=_cleanup if _cleanup is not None else CleanupCapture(),
        _opencode_command=command,
    )
