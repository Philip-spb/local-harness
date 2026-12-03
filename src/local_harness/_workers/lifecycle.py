"""Append-only benchmark operation journal and continuation checks."""

import hashlib
import re
import sys
import uuid
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from functools import wraps
from typing import Literal

from local_harness.preflight import SANDBOX_NAME, valid_sandbox_id

from .output import OutputDirectory, benchmark_lock

DIGEST = re.compile(r"sha256:[0-9a-f]{64}")
START = re.compile(r"operation-([0-9a-f]{32})\.start\.json")
JOURNAL_LIMIT = 128 * 1024
MISSING = object()
RUNTIME_VERIFIER_OPERATION = "runtime offline verifier"
WorkerCompletion = Literal["stopped", "removed"]


class PilotFailure(RuntimeError):
    """Stop the benchmark after a failed operational check."""


def require(condition, reason):
    if not condition:
        raise PilotFailure(reason)


def workers_complete(
    workers: object,
    *,
    completion: WorkerCompletion = "stopped",
    allow_unstarted: bool = False,
) -> bool:
    if not isinstance(workers, dict):
        return False
    return all(
        isinstance(name, str)
        and SANDBOX_NAME.fullmatch(name)
        and isinstance(state, dict)
        and state.get("creation_unconfirmed") is None
        and state.get("cleanup_unresolved", False) is False
        and state.get("cleanup_errors", []) == []
        and (
            (
                allow_unstarted
                and state.get("creation_attempted") is False
                and "sandbox_id" not in state
                and "final_state" not in state
            )
            or (
                valid_sandbox_id(state.get("sandbox_id"))
                and state.get("final_state") == completion
            )
        )
        for name, state in workers.items()
    )


def client_finished(evidence: object) -> bool:
    return (
        isinstance(evidence, dict)
        and type(evidence.get("returncode")) is int
        and evidence.get("cleanup_error", MISSING) is None
        and evidence.get("sandbox_stop") in ("not_requested", "succeeded")
    )


def case_clients_finished(result: object) -> bool:
    if not isinstance(result, dict) or not client_finished(result.get("setup")):
        return False
    attempts = result.get("attempts")
    return isinstance(attempts, list) and all(
        isinstance(attempt, dict)
        and client_finished(attempt.get("agent"))
        and isinstance(attempt.get("verification"), list)
        and all(client_finished(check) for check in attempt["verification"])
        for attempt in attempts
    )


def receipt_confirmed(receipt):
    return (
        isinstance(receipt, dict)
        and receipt.get("complete") is True
        and receipt.get("issues") == []
    )


def cleanup_confirmed(data: object, *, benchmark_result: object = MISSING) -> bool:
    """Check saved lifecycle evidence independently of functional outcomes."""
    if not isinstance(data, dict):
        return False
    workers = data.get("workers")
    if (
        data.get("cleanup_failed", False) is not False
        or not workers
        or not workers_complete(workers)
    ):
        return False
    receipt = data.get("lifecycle")
    if not receipt_confirmed(receipt):
        return False
    for key in ("agent", "setup", "client", "recovery", "inspection"):
        if key in data and not client_finished(data[key]):
            return False
    if "termination_reason" in data and not client_finished(data):
        return False
    if "sessions" in data and (
        not isinstance(data["sessions"], list)
        or not all(client_finished(session) for session in data["sessions"])
    ):
        return False
    if benchmark_result is MISSING:
        return True
    if not case_clients_finished(benchmark_result):
        return False
    cleanup = benchmark_result.get("cleanup")
    worker = benchmark_result.get("sandbox")
    return (
        isinstance(cleanup, dict)
        and cleanup.get("status") == "succeeded"
        and isinstance(worker, str)
        and worker in workers
        and benchmark_result.get("sandbox_id") == workers[worker]["sandbox_id"]
    )


@dataclass
class Operation:
    journal: OutputDirectory
    prefix: str
    worker_completion: WorkerCompletion
    label: str = ""
    workers: dict[str, dict] = field(default_factory=dict)
    issues: list[str] = field(default_factory=list)
    reservations: list[str] = field(default_factory=list)
    outputs: list[str] = field(default_factory=list)
    _enrollment_interrupted: bool = field(default=False, init=False)

    def enroll(self, worker: str, state: dict, *, phase: str) -> None:
        require(
            SANDBOX_NAME.fullmatch(worker)
            and isinstance(state.get("expected_image"), str)
            and DIGEST.fullmatch(state["expected_image"]),
            "invalid sandbox reservation identity or image",
        )
        self.reconcile_enrollment()
        require(
            len(self.reservations) < 128, "benchmark lifecycle record limit reached"
        )
        name = f"{self.prefix}.worker-{len(self.reservations)}.json"
        try:
            self.journal.publish_json(
                name,
                {
                    "worker": worker,
                    "phase": phase,
                    "sandbox_id": state.get("sandbox_id"),
                    "expected_image": state.get("expected_image"),
                    "worker_completion": self.worker_completion,
                },
            )
            self.reservations.append(name)
            self.workers[worker] = state
        except BaseException as exc:
            self._enrollment_interrupted = True
            note_issue(
                f"benchmark {phase} enrollment interrupted for {worker}: {type(exc).__name__}"
            )
            raise

    def reconcile_enrollment(self) -> None:
        """Recover the current operation's reservation sequence under the lock."""
        if not self._enrollment_interrupted:
            return
        names = {
            name for name in self.journal.names() if name.startswith(self.prefix + ".")
        }
        require(
            not names.intersection(
                {f"{self.prefix}.finish.json", f"{self.prefix}.resolution.json"}
            ),
            "active benchmark operation already has a terminal or resolution record",
        )
        _, recorded, _, _ = operation_records(self.journal, self.prefix, names)
        require(
            self.workers.keys() <= recorded.keys(),
            "in-memory workers are missing from the benchmark journal",
        )
        for worker, (image, recorded_id) in recorded.items():
            state = self.workers.setdefault(worker, {"expected_image": image})
            state_id = state.get("sandbox_id")
            require(
                state.get("expected_image") == image
                and (state_id is None or valid_sandbox_id(state_id))
                and (recorded_id is None or state_id in (None, recorded_id)),
                f"in-memory identity conflicts with the benchmark journal for {worker}",
            )
            if recorded_id is not None and state_id is None:
                # Any cleanup for this ID must come from a positive observation.
                state.pop("final_state", None)
                state["sandbox_id"] = recorded_id
        ids = [
            state["sandbox_id"]
            for state in self.workers.values()
            if state.get("sandbox_id") is not None
        ]
        require(len(ids) == len(set(ids)), "ambiguous terminal worker IDs")
        # Validation confirmed a contiguous sequence after the single start record.
        self.reservations = [
            f"{self.prefix}.worker-{index}.json" for index in range(len(names) - 1)
        ]
        self._enrollment_interrupted = False

    def snapshot(self):
        return {
            worker: {
                key: state[key]
                for key in (
                    "sandbox_id",
                    "final_state",
                    "creation_attempted",
                    "expected_image",
                    "creation_unconfirmed",
                    "cleanup_unresolved",
                    "cleanup_errors",
                )
                if key in state
            }
            for worker, state in self.workers.items()
        }


JOURNAL: ContextVar[OutputDirectory | None] = ContextVar(
    "benchmark_journal", default=None
)
ACTIVE: ContextVar[Operation | None] = ContextVar("benchmark_operation", default=None)


def manifest(journal, prefix, names):
    relevant = sorted(
        name
        for name in names
        if name.startswith(prefix + ".") and name != prefix + ".resolution.json"
    )
    require(f"{prefix}.start.json" in relevant, "missing benchmark operation start")
    require(len(relevant) <= 130, "benchmark operation exceeds its record limit")
    digest = hashlib.sha256()
    for name in relevant:
        digest.update(name.encode())
        digest.update(hashlib.sha256(journal.read(name, JOURNAL_LIMIT)).digest())
    return relevant, digest.hexdigest()


def operation_records(
    journal: OutputDirectory, prefix: str, names: set[str]
) -> tuple[dict | None, dict[str, tuple[str, str | None]], set[str], WorkerCompletion]:
    """Validate reservation links independently of recorded cleanup outcomes."""
    start = f"{prefix}.start.json"
    finish = f"{prefix}.finish.json"
    problem = f"structurally invalid benchmark operation {journal.path / start}"
    require(start in names, f"{problem}: missing start")
    start_record = journal.read_json(start, JOURNAL_LIMIT)
    label = start_record.get("operation")
    require(isinstance(label, str) and label.strip(), f"{problem}: invalid start")
    declared_completion = start_record.get("worker_completion", MISSING)
    # Unmarked benchmark records predate the completion field. Runtime verifier
    # records always need an explicit removal requirement to authorize cleanup.
    require(
        declared_completion in (MISSING, "stopped", "removed")
        and (label != RUNTIME_VERIFIER_OPERATION or declared_completion == "removed"),
        f"{problem}: invalid worker completion requirement",
    )
    completion: WorkerCompletion = (
        "removed" if declared_completion == "removed" else "stopped"
    )

    entries = names - {start, finish, f"{prefix}.resolution.json"}
    require(len(entries) <= 128, f"{problem}: too many reservations")
    ordered = [f"{prefix}.worker-{i}.json" for i in range(len(entries))]
    require(set(ordered) == entries, f"{problem}: invalid reservation sequence")
    terminal = None
    if finish in names:
        terminal = journal.read_json(finish, JOURNAL_LIMIT)
        require(
            terminal.get("reservations") == ordered,
            f"{problem}: terminal reservation references do not match the journal",
        )

    workers: dict[str, tuple[str, str | None]] = {}
    requires_completion: set[str] = set()
    for name in ordered:
        entry = journal.read_json(name, JOURNAL_LIMIT)
        require(
            entry.get("worker_completion", MISSING) == declared_completion,
            f"{problem}: missing or conflicting worker completion requirement in {name}",
        )
        worker = entry.get("worker")
        image = entry.get("expected_image")
        phase = entry.get("phase")
        worker_id = entry.get("sandbox_id", MISSING)
        require(
            isinstance(worker, str)
            and SANDBOX_NAME.fullmatch(worker)
            and isinstance(image, str)
            and DIGEST.fullmatch(image)
            and phase
            in ("provision", "create", "identified", "reopen", "operator-provisioned")
            and (
                valid_sandbox_id(worker_id)
                or (worker_id is None and phase in ("provision", "create"))
            ),
            f"{problem}: invalid worker reservation {name}",
        )
        prior_image, prior_id = workers.get(worker, (image, None))
        require(
            image == prior_image
            and (prior_id is None or worker_id is None or worker_id == prior_id),
            f"{problem}: conflicting reservations for {worker}",
        )
        workers[worker] = (image, worker_id or prior_id)
        if phase != "provision":
            requires_completion.add(worker)

    if terminal is not None:
        states = terminal.get("workers")
        require(
            isinstance(states, dict) and states.keys() == workers.keys(),
            f"{problem}: terminal workers do not match the reservations",
        )
        for worker, (image, known_id) in workers.items():
            state = states[worker]
            require(
                isinstance(state, dict) and state.get("expected_image") == image,
                f"{problem}: conflicting terminal image for {worker}",
            )
            worker_id = state.get("sandbox_id")
            require(
                (worker_id is None or valid_sandbox_id(worker_id))
                and (known_id is None or worker_id == known_id),
                f"{problem}: conflicting terminal ID for {worker}",
            )
            workers[worker] = (image, worker_id)

    ids = [worker_id for _, worker_id in workers.values() if worker_id is not None]
    require(len(ids) == len(set(ids)), f"{problem}: ambiguous worker IDs")
    return terminal, workers, requires_completion, completion


def resolution_valid(journal, prefix, names):
    name = f"{prefix}.resolution.json"
    if name not in names:
        return False
    _, _, _, completion = operation_records(journal, prefix, names)
    _, fingerprint = manifest(journal, prefix, names)
    resolution = journal.read_json(name, JOURNAL_LIMIT)
    fields = {
        "manifest_sha256",
        "client_and_reader_cleanup_confirmed",
        "creation_settled",
        "operator_note",
    }
    if completion == "removed":
        fields.add("inventory_absence_confirmed")
        if resolution.get("inventory_absence_confirmed") is not True:
            return False
    return (
        resolution.keys() == fields
        and resolution["manifest_sha256"] == fingerprint
        and resolution["client_and_reader_cleanup_confirmed"] is True
        and resolution["creation_settled"] is True
        and isinstance(resolution["operator_note"], str)
        and 0 < len(resolution["operator_note"].strip()) <= 512
    )


def journal_operations(journal: OutputDirectory) -> dict[str, set[str]]:
    operations: dict[str, set[str]] = {}
    for name in journal.names():
        prefix, _, _ = name.partition(".")
        if re.fullmatch(r"operation-[0-9a-f]{32}", prefix):
            operations.setdefault(prefix, set()).add(name)
    return operations


def guard_journal(journal: OutputDirectory) -> None:
    for prefix, names in sorted(journal_operations(journal).items()):
        if resolution_valid(journal, prefix, names):
            continue
        record, _, requires_completion, completion = operation_records(
            journal, prefix, names
        )
        if (
            f"{prefix}.resolution.json" not in names
            and record is not None
            and record.get("complete") is True
            and record.get("issues") == []
            and workers_complete(
                record["workers"], completion=completion, allow_unstarted=True
            )
            and all(
                record["workers"][worker].get("final_state") == completion
                for worker in requires_completion
            )
        ):
            continue
        require(
            False,
            f"unresolved benchmark operation {journal.path / (prefix + '.start.json')}; operator resolution required",
        )


@contextmanager
def operation(
    label: str,
    *,
    worker_completion: WorkerCompletion = "stopped",
    evidence: list[Operation] | None = None,
):
    require(ACTIVE.get() is None, "benchmark operations cannot overlap")
    require(
        worker_completion in ("stopped", "removed")
        and (label != RUNTIME_VERIFIER_OPERATION or worker_completion == "removed"),
        "invalid worker completion requirement",
    )
    journal = JOURNAL.get()
    if journal is None:
        with (
            benchmark_lock(),
            operation(label, worker_completion=worker_completion, evidence=evidence),
        ):
            yield
        return
    guard_journal(journal)
    prefix = f"operation-{uuid.uuid4().hex}"
    journal.publish_json(
        f"{prefix}.start.json",
        {"operation": label, "worker_completion": worker_completion},
    )
    active = Operation(journal, prefix, worker_completion, label)
    if evidence is not None:
        evidence.append(active)
    token = ACTIVE.set(active)
    try:
        try:
            yield
        except BaseException as exc:
            for note in getattr(exc, "__notes__", ()):
                note_issue(note)
            try:
                _finish_operation(active, type(exc).__name__)
            except BaseException as error:  # noqa: BLE001
                # Finalization can itself be interrupted while an error is active.
                message = f"benchmark finalization incomplete: {active.prefix}: {type(error).__name__}"
                note_issue(message)
                exc.add_note(message)
            raise
        else:
            _finish_operation(active, "returned")
    finally:
        ACTIVE.reset(token)


def _finish_operation(active: Operation, outcome: str) -> None:
    active.reconcile_enrollment()
    record = {
        "complete": True,
        "outcome": outcome,
        "issues": active.issues,
        "workers": active.snapshot(),
        "reservations": active.reservations,
        "outputs": active.outputs,
    }
    publish_record(active.journal, f"{active.prefix}.finish.json", record)
    if outcome == "returned":
        require(
            not active.issues
            and workers_complete(
                record["workers"],
                completion=active.worker_completion,
                allow_unstarted=True,
            ),
            f"unresolved benchmark operation {active.journal.path / (active.prefix + '.start.json')}",
        )


def journaled(label):
    def decorate(action):
        @wraps(action)
        def run(*args, **kwargs):
            with operation(label):
                return action(*args, **kwargs)

        return run

    return decorate


def note_issue(message):
    active = ACTIVE.get()
    if active is not None and len(active.issues) < 128:
        active.issues.append(message[:512])


def publish_record(output, name, data):
    primary = sys.exception()
    active = ACTIVE.get()
    if active is not None and output is not active.journal and len(active.outputs) < 32:
        active.outputs.append(str(output.path / name)[-512:])
    try:
        output.publish_json(name, data)
    except BaseException as exc:
        message = f"benchmark publication incomplete: {name}: {type(exc).__name__}"
        note_issue(message)
        if primary is None:
            raise
        primary.add_note(message)


def enroll(worker, state, *, phase):
    active = ACTIVE.get()
    require(active is not None, "sandbox operation requires a durable benchmark record")
    active.enroll(worker, state, phase=phase)


def require_continuation():
    active = ACTIVE.get()
    if active is not None:
        require(
            not active.issues
            and workers_complete(
                active.workers,
                completion=active.worker_completion,
                allow_unstarted=True,
            ),
            "sandbox cleanup unresolved before further sandbox operations",
        )


def invoke_client(action, *args, **kwargs):
    """Record local reap/pipe failures before a caller can reuse a worker."""
    active = ACTIVE.get()
    if active is not None:
        require(not active.issues, "previous benchmark client cleanup unresolved")
    try:
        result = action(*args, **kwargs)
        evidence = vars(result)
        if not client_finished(evidence):
            note_issue(
                f"local client cleanup unconfirmed: {evidence.get('cleanup_error') or evidence.get('sandbox_stop', 'missing client result')}"
            )
        return result
    except BaseException:
        note_issue("local client did not return cleanup evidence")
        raise


def seal(data):
    active = ACTIVE.get()
    if active is not None:
        workers = data.get("workers", {})
        # Include workers supplied by callers as well as reservations, even on failure.
        for worker, state in workers.items():
            active.workers.setdefault(worker, state)
        if data.get("cleanup_failed"):
            note_issue("benchmark reported unresolved cleanup")
        data["lifecycle"] = {
            "complete": True,
            "issues": list(active.issues),
            "operation": active.prefix,
        }


def prior_assessments(output: OutputDirectory, name: str | None = None) -> None:
    """Check failed assessments published before or after journaling was added."""
    prefix = name.removesuffix(".json") + ".failed-" if name else ""
    for entry in sorted(output.names()):
        if not (
            entry.startswith(prefix) and re.search(r"\.failed-[^/]+\.json$", entry)
        ):
            continue
        result = output.read_json(entry)
        require(
            (
                receipt_confirmed(result.get("lifecycle"))
                and not result.get("cleanup_failed")
                and workers_complete(result.get("workers"), allow_unstarted=True)
            )
            or record_resolved(result),
            f"unresolved prior assessment {entry}; operator resolution required",
        )


def guard_output(output):
    """Catch pre-journal diagnostics even when a different arm is selected."""
    prior_assessments(output)
    names = set(output.names())
    for name in sorted(names):
        if name.endswith(".meta.json"):
            saved_case(output, name.removesuffix(".meta.json"))
        if name.endswith(".reservation.json"):
            result = name.removesuffix(".reservation.json") + ".json"
            require(
                result in names,
                f"incomplete reservation {name}; operator resolution required",
            )


def saved_case(output: OutputDirectory, key: str):
    """Check both halves of a benchmark case, including metadata-only failures."""
    result_name, meta_name = f"{key}.json", f"{key}.meta.json"
    if not output.exists(result_name) and not output.exists(meta_name):
        return None
    require(
        output.exists(result_name) and output.exists(meta_name),
        f"incomplete benchmark record {key}; operator resolution required",
    )
    try:
        result = output.read_json(result_name)
        meta = output.read_json(meta_name)
    except (ValueError, RecursionError) as exc:
        raise PilotFailure(f"malformed benchmark record {key}") from exc
    require(
        cleanup_confirmed(meta, benchmark_result=result),
        f"benchmark cleanup unresolved for {key}",
    )
    return result


def record_resolved(data):
    journal = JOURNAL.get()
    receipt = data.get("lifecycle")
    prefix = receipt.get("operation") if isinstance(receipt, dict) else None
    return (
        journal is not None
        and isinstance(prefix, str)
        and re.fullmatch(r"operation-[0-9a-f]{32}", prefix) is not None
        and resolution_valid(
            journal, prefix, journal_operations(journal).get(prefix, set())
        )
    )
