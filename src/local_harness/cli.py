"""Command-line entry point."""

import argparse
import json
import signal
from dataclasses import asdict
from threading import Event

from .runner import RunnerConfig, run


def main() -> int:
    defaults = RunnerConfig()
    parser = argparse.ArgumentParser(
        description="Run one OpenCode prompt in a sandbox."
    )
    parser.add_argument("--sandbox", default=defaults.sandbox)
    parser.add_argument("--workdir", default=defaults.workdir)
    parser.add_argument("--model", default=defaults.model)
    parser.add_argument(
        "--timeout", type=float, default=defaults.timeout_seconds, metavar="SECONDS"
    )
    parser.add_argument("prompt")
    args = parser.parse_args()
    cancel = Event()
    previous = {
        sig: signal.signal(sig, lambda *_: cancel.set())
        for sig in (signal.SIGINT, signal.SIGTERM)
    }
    try:
        config = RunnerConfig(args.sandbox, args.workdir, args.model, args.timeout)
        result = run(args.prompt, config, cancel=cancel)
    except ValueError as exc:
        parser.error(str(exc))
    finally:
        for sig, handler in previous.items():
            signal.signal(sig, handler)
    print(json.dumps(asdict(result), ensure_ascii=True))
    return {"completed": 0, "timeout": 124, "cancelled": 130}.get(
        result.termination_reason, 1
    )
