"""Run the no-thinking experiment from the repository root."""

import base64
import fcntl
import json
import signal
import sys
import uuid
from pathlib import Path

OUT = Path(__file__).resolve().parent
sys.path.insert(0, str(OUT.parent / "ornith-execution-analysis"))

from historical import score
from pilot import (
    CANCEL,
    HTTP,
    SBX,
    audit,
    bench,
    collect,
    command,
    configure,
    confirmed_stop,
    inspect,
    now,
    provision,
    record,
    warm,
)

from local_harness.runner import RunnerConfig
from local_harness.task import VerificationCommand
from local_harness.verification import verify

PLAN = {
    "calculator": "calculator.py",
    "csv-parser": "inventory.py",
    "async-rate-limiter": "limiter.py",
}
OVERLAY = (OUT / "opencode.json").read_text()


def guest(worker, code, *args, timeout=30):
    return verify(
        VerificationCommand(
            ("/usr/local/bin/python3", "-I", "-B", "-c", code, *args),
            timeout_seconds=timeout,
        ),
        RunnerConfig(sandbox=worker, workdir=bench.ROOT),
        cancel=CANCEL,
    )


def probe():
    worker = f"orn-nothink-probe-{uuid.uuid4().hex[:6]}"
    provision(worker)
    try:
        configure(worker)
        warmup = warm()
        check = guest(worker, (OUT / "wire_guest.py").read_text(), OVERLAY, timeout=200)
        if check.status != "passed" or check.stdout_truncated:
            record(
                OUT / "probe-error.json",
                {"status": check.status, "stderr": check.stderr},
            )
            raise RuntimeError(f"wire probe failed: {check.status}")
        evidence = json.loads(check.stdout)
        evidence.update(worker=worker, warmup=warmup, policy=audit(worker, HTTP))
    finally:
        confirmed_stop(worker)
    evidence["final_sandbox_state"] = "stopped"
    record(OUT / "wire-probe.json", evidence)
    assert evidence["verified"], evidence
    print(now(), "wire forwarding and tool use verified", flush=True)


def run(case, module):
    worker = f"orn-nothink-{case}-{uuid.uuid4().hex[:6]}"
    meta = {"worker": worker, "started_at": now()}
    provision(worker)
    try:
        configure(worker)
        meta["policy"] = audit(worker, HTTP)
        meta["image_digest"] = inspect(worker)["image_digest"]
        meta["opencode"] = command(*SBX, "exec", worker, "--", "opencode", "--version")
        installation = guest(
            worker,
            "import sys; from pathlib import Path; "
            "p = Path.home() / '.config/opencode/opencode.json'; "
            "with_open = p.open('x'); with_open.write(sys.argv[1]); with_open.close()",
            OVERLAY,
        )
        assert installation.status == "passed", installation
        meta["warmup"] = warm()
        print(now(), "starting", case, flush=True)
        data = bench.run_case(
            bench.CASES / case,
            bench.MODELS["ornith"],
            "standalone",
            worker,
            profile="python-lightweight",
            cancel=CANCEL,
        )
        record(OUT / f"{case}.json", data)
        print(now(), case, data["status"], flush=True)
        assert data["cleanup"]["status"] == "succeeded"
        assert inspect(worker)["state"] == "stopped"
        baseline = json.loads(
            (OUT.parent / "ornith-lightweight" / f"{case}-B.json").read_text()
        )
        for key in ("profile_sha256", "task_sha256", "starting_files_sha256", "limits"):
            assert data[key] == baseline[key], key
        if data["attempts"] and not CANCEL.is_set():
            session = data["attempts"][0]["agent"]["events"]["session_id"]
            if session:
                trace = collect(worker, module, session, include_source=True)
                confirmed_stop(worker)
                source = trace.pop("source")
                assert not trace["truncated"]
                assert trace["workspace_instruction_hashes"] == [data["profile_sha256"]]
                if source is not None:
                    starter = bench.CASES / case / "start" / module
                    trace["source_changed"] = (
                        base64.b64decode(source, validate=True) != starter.read_bytes()
                    )
                if data["status"] == "timeout":
                    trace["post_timeout_acceptance"] = (
                        score(
                            f"orn-nothink-check-{uuid.uuid4().hex[:6]}",
                            bench.CASES / case / "task.json",
                            module,
                            source,
                        )
                        if source is not None
                        else {"status": "source_unavailable"}
                    )
                record(OUT / f"{case}.trace.json", trace)
    finally:
        confirmed_stop(worker)
        meta.update(finished_at=now(), final_sandbox_state="stopped")
        record(OUT / f"{case}.meta.json", meta)


def main():
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: CANCEL.set())
    state = Path.home() / ".local-harness-benchmark"
    with (state / "lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        proof = OUT / "wire-probe.json"
        if not proof.exists() or not json.loads(proof.read_text())["verified"]:
            probe()
        for case, module in PLAN.items():
            if CANCEL.is_set():
                break
            if (OUT / f"{case}.json").exists():
                continue
            run(case, module)


if __name__ == "__main__":
    main()
