"""Run the calculator pilot or the remaining controlled comparisons."""

import argparse
import hashlib
import importlib.util
import json
import os
import subprocess
from pathlib import Path

from local_harness.runner import RunnerConfig
from local_harness.task import VerificationCommand
from local_harness.verification import verify

OUT = Path(__file__).resolve().parent
BASELINE = OUT.parent / "ornith-2026-12-01" / "run_round.py"
spec = importlib.util.spec_from_file_location("baseline_round", BASELINE)
baseline = importlib.util.module_from_spec(spec)
spec.loader.exec_module(baseline)
command, audit, sbx = baseline.command, baseline.audit, baseline.SBX
PROFILE = "python-lightweight"
PILOT = ("calculator", "C")
PLAN = (
    PILOT,
    ("calculator", "A"),
    ("calculator", "D"),
    ("calculator", "B"),
    *(
        (case, arm)
        for case, arms in (("csv-parser", "BDAC"), ("async-rate-limiter", "DCBA"))
        for arm in arms
    ),
)


def run(case, arm, image=None):
    mode = "standalone" if arm in "AB" else "harness"
    key = f"{case}-{arm}"
    worker = f"orn-light-{key.lower()}"
    meta_path = OUT / f"{key}.meta.json"
    result = OUT / f"{key}.json"
    meta = {"case": case, "arm": arm, "started_at": baseline.now()}
    if meta_path.exists() or result.exists():
        raise FileExistsError(key)
    ready = False
    try:
        command(
            *sbx,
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
            "./kits/opencode",
            timeout=240,
            env={**os.environ, "SBX_KIT_BUILDER": "sandbox"},
        )
        ready = True
        audit(worker, ())
        for method, path in baseline.HTTP:
            command(
                *sbx,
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
            )
        meta["policy"] = audit(worker, baseline.HTTP)
        info = json.loads(command(*sbx, "inspect", worker, "--json"))
        assert info["cpus"] == 2 and info["memory"] == "2g"
        assert info["runtime_mounts"] == info["host_mounts"] == []
        if info.get("mcp_mode") is None:
            command(*sbx, "exec", worker, "--", "/bin/true")
            info = json.loads(command(*sbx, "inspect", worker, "--json"))
        assert info["mcp_mode"] == "static" and info["mcp_servers"] == []
        assert info["image_digest"] and (image is None or info["image_digest"] == image)
        meta["image_digest"] = info["image_digest"]
        meta["ripgrep"] = command(*sbx, "exec", worker, "--", "rg", "--version")
        meta["opencode"] = command(*sbx, "exec", worker, "--", "opencode", "--version")
        load = json.loads(
            command(
                "curl",
                "--noproxy",
                "*",
                "-fsS",
                "--max-time",
                "90",
                "-H",
                "Content-Type: application/json",
                "--data",
                json.dumps(
                    {
                        "model": baseline.MODEL,
                        "keep_alive": "5m",
                        "options": {"num_ctx": 49152},
                    }
                ),
                "http://127.0.0.1:11434/api/generate",
                timeout=95,
            )
        )
        assert (
            load.get("done") is True
            and not load.get("response")
            and not load.get("eval_count")
        )
        meta["ollama_ps_at_start"] = command("ollama", "ps")
        assert baseline.MODEL in meta["ollama_ps_at_start"]
        args = [
            "uv",
            "run",
            "--locked",
            "python",
            "benchmarks/run_case.py",
            case,
            "--model",
            "ornith",
            "--mode",
            mode,
            "--fresh-sandbox",
            worker,
            "--output",
            str(result),
        ]
        if arm in "BD":
            args.extend(("--profile", PROFILE))
        print(f"{baseline.now()} starting {key}", flush=True)
        meta["exit_code"] = subprocess.run(
            args, stdin=subprocess.DEVNULL, check=False
        ).returncode
        data = json.loads(result.read_text())
        print(f"{baseline.now()} {key}: {data['status']}", flush=True)
        assert data["cleanup"]["status"] == "succeeded"
        sessions = [
            attempt["agent"]["events"]["session_id"]
            for attempt in data["attempts"]
            if attempt["agent"]["events"]["session_id"]
        ]
        if sessions:
            audit(worker, baseline.HTTP)
            (starter,) = (
                path
                for path in (Path("benchmarks/cases") / case / "start").glob("*.py")
                if path.name != "smoke.py"
            )
            guest = VerificationCommand(
                (
                    "/usr/local/bin/python3",
                    "-I",
                    "-B",
                    "-c",
                    (OUT / "guest_evidence.py").read_text(),
                    starter.name,
                    hashlib.sha256(starter.read_bytes()).hexdigest(),
                    data["profile_sha256"] or "",
                    *sessions,
                )
            )
            evidence = verify(
                guest,
                RunnerConfig(
                    sandbox=worker, workdir="/home/agent/workspace/benchmark-case"
                ),
            )
            meta["evidence_status"] = evidence.status
            if evidence.status == "passed":
                meta["evidence"] = json.loads(evidence.stdout)
            else:
                meta["evidence_error"] = evidence.error or evidence.stderr
    except Exception as exc:
        meta["operator_error"] = str(exc)
        if isinstance(exc, subprocess.CalledProcessError):
            meta["operator_stderr"] = exc.stderr[-2000:] if exc.stderr else ""
        raise
    finally:
        if ready:
            try:
                state = json.loads(command(*sbx, "inspect", worker, "--json"))["state"]
                if state != "stopped":
                    command(*sbx, "stop", worker, timeout=40)
                meta["final_sandbox_state"] = json.loads(
                    command(*sbx, "inspect", worker, "--json")
                )["state"]
            finally:
                meta["finished_at"] = baseline.now()
                baseline.record(meta_path, meta)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("phase", choices=("pilot", "remaining"))
    args = parser.parse_args()
    if args.phase == "pilot":
        run(*PILOT)
    else:
        pilot_result = json.loads((OUT / "calculator-C.json").read_text())
        if not pilot_result["final_success"]:
            parser.error("calculator pilot did not pass")
        pilot = json.loads((OUT / "calculator-C.meta.json").read_text())
        for case, arm in PLAN[1:]:
            key = f"{case}-{arm}"
            if (OUT / f"{key}.json").exists() and (OUT / f"{key}.meta.json").exists():
                continue
            run(case, arm, image=pilot["image_digest"])


if __name__ == "__main__":
    main()
