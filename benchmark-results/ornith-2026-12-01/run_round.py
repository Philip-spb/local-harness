"""Operator script for this round. Run from the repository root."""

import hashlib
import json
import os
import subprocess
from datetime import datetime
from pathlib import Path

OUT = Path(__file__).resolve().parent
MODEL = "ornith-1.5:9b"
IMAGE = "sha256:081f82ed0135f5f37e906aa026e08d5ca0039ab3869e5492aed233b6bfc32e7b"
CASES = (
    "calculator",
    "csv-parser",
    "lru-cache",
    "sqlite-repository",
    "async-rate-limiter",
    "async-task-queue",
)
HTTP = (("GET", "/api/tags"), ("POST", "/api/show"), ("POST", "/v1/chat/completions"))
SBX = ["sbx", "--no-input"]


def command(*args, timeout=30, **kwargs):
    return subprocess.run(
        args,
        check=True,
        text=True,
        capture_output=True,
        stdin=subprocess.DEVNULL,
        timeout=timeout,
        **kwargs,
    ).stdout


def record(path, value):
    path.write_text(json.dumps(value, indent=2) + "\n")


def audit(worker, expected):
    rules = json.loads(command(*SBX, "policy", "ls", worker, "--json"))["rules"]
    assert any(
        r["id"] == "default-deny-all"
        and r["decision"] == "deny"
        and r["status"] == "active"
        and r["resources"] == ["**"]
        for r in rules
    ), "missing network deny fallback"
    allows = [
        r
        for r in rules
        if r["decision"] == "allow" and not r["resource_type"].startswith("filesystem:")
    ]
    assert len(allows) == len(expected), "unexpected egress allowance"
    for method, path in expected:
        assert (
            sum(
                r["resource_type"] == "http"
                and r["scope"] == f"sandbox:{worker}"
                and r["status"] == "active"
                and r["methods"] == [method]
                and r["http_targets"] == [{"host": "localhost:11434", "path": path}]
                and r["resources"] == ["localhost:11434"]
                for r in allows
            )
            == 1
        ), (method, path)
    return rules


def now():
    return datetime.now().astimezone().isoformat(timespec="seconds")


def main():
    plan = [
        (case, mode)
        for i, case in enumerate(CASES)
        for mode in (
            ("standalone", "harness") if i % 2 == 0 else ("harness", "standalone")
        )
    ]
    source = [
        *Path("benchmarks/cases").rglob("*.py"),
        *Path("benchmarks/cases").rglob("task.json"),
        *Path("src/local_harness").glob("*.py"),
        Path("benchmarks/run_case.py"),
        Path("kits/opencode/opencode.json"),
    ]
    with (OUT / "round.json").open("x") as f:
        json.dump(
            {
                "started_at": now(),
                "plan": plan,
                "model": MODEL,
                "model_inventory": command("ollama", "list"),
                "ollama_version": command("ollama", "--version").strip(),
                "sandbox_version": command(*SBX, "version").strip(),
                "hardware": command(
                    "sysctl", "-n", "machdep.cpu.brand_string", "hw.memsize"
                ).splitlines(),
                "macos_version": command("sw_vers", "-productVersion").strip(),
                "git_head": command("git", "rev-parse", "HEAD").strip(),
                "source_sha256": {
                    str(p): hashlib.sha256(p.read_bytes()).hexdigest()
                    for p in sorted(source)
                },
            },
            f,
            indent=2,
        )
        f.write("\n")
    for number, (case, mode) in enumerate(plan, 1):
        key = f"{number:02d}-{case}-{mode}"
        worker = f"orn1201-{key}"
        meta = {"ordinal": number, "case": case, "mode": mode, "worker": worker}
        print(f"{now()} provisioning {key}", flush=True)
        try:
            command(
                *SBX,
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
                timeout=180,
                env={**os.environ, "SBX_KIT_BUILDER": "sandbox"},
            )
            audit(worker, ())
            for method, path in HTTP:
                command(
                    *SBX,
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
            meta["policy"] = audit(worker, HTTP)
            inspect = json.loads(command(*SBX, "inspect", worker, "--json"))
            assert (
                inspect["image_digest"] == IMAGE
                and inspect["cpus"] == 2
                and inspect["memory"] == "2g"
            )
            assert inspect["runtime_mounts"] == inspect["host_mounts"] == []
            assert inspect["mcp_mode"] == "static" and inspect["mcp_servers"] == []
            meta["sandbox"] = inspect
            meta["ollama_ps_before_preload"] = command("ollama", "ps")
            # Trusted host-only load request with no prompt and no token generation.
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
                            "model": MODEL,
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
            meta["preload"] = load
            meta["ollama_ps_at_start"] = command("ollama", "ps")
            meta["residency_at_start"] = (
                "resident"
                if MODEL in meta["ollama_ps_at_start"]
                else "not observed resident"
            )
            assert meta["residency_at_start"] == "resident"
            meta["started_at"] = now()
            record(OUT / f"{key}.meta.json", meta)
            print(f"{now()} starting {key} ({meta['residency_at_start']})", flush=True)
            result_file = OUT / f"{key}.json"
            with (OUT / f"{key}.log").open("w") as log:
                proc = subprocess.run(
                    [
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
                        str(result_file),
                    ],
                    stdin=subprocess.DEVNULL,
                    stdout=log,
                    stderr=subprocess.STDOUT,
                    check=False,
                )
            meta["cli_exit_code"] = proc.returncode
            result = json.loads(result_file.read_text())
            print(
                f"{now()} finished {key}: {result['status']}; {result['cleanup']['status']}",
                flush=True,
            )
            if result["cleanup"]["status"] != "succeeded":
                command(*SBX, "stop", worker, timeout=40)
                meta["operator_stop"] = "succeeded"
            meta["final_sandbox_state"] = json.loads(
                command(*SBX, "inspect", worker, "--json")
            )["state"]
            assert meta["final_sandbox_state"] == "stopped"
        except Exception as exc:
            meta["operator_error"] = f"{type(exc).__name__}: {exc}"
            if isinstance(exc, subprocess.CalledProcessError):
                meta["operator_stderr"] = exc.stderr[-4000:] if exc.stderr else ""
            print(f"{now()} operator error for {key}: {exc}", flush=True)
            raise
        finally:
            meta["finished_at"] = now()
            record(OUT / f"{key}.meta.json", meta)


if __name__ == "__main__":
    main()
