"""Command-line entry point."""

import argparse
import json
import signal
from dataclasses import asdict, fields
from threading import Event

from .budget import BudgetLimits
from .executor import TaskExecutor
from .runner import RunnerConfig, run
from .task import load_task


def main() -> int:
    defaults = RunnerConfig()
    parser = argparse.ArgumentParser(
        description="Run an OpenCode prompt or verify a task in a sandbox."
    )
    parser.add_argument("--sandbox", default=defaults.sandbox)
    parser.add_argument("--workdir", default=defaults.workdir)
    parser.add_argument("--model", default=defaults.model)
    parser.add_argument("--timeout", type=float, metavar="SECONDS")
    for field in fields(BudgetLimits):
        parser.add_argument(
            "--" + field.name.replace("_", "-"),
            type=int,
            default=getattr(defaults.budgets, field.name),
        )
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("prompt", nargs="?")
    mode.add_argument("--task", metavar="FILE", help="execute a trusted JSON task")
    args = parser.parse_args()
    if args.task is not None and args.timeout is not None:
        parser.error(
            "--timeout applies to prompt mode; set agent_timeout_seconds in the task"
        )
    cancel = Event()
    previous = {
        sig: signal.signal(sig, lambda *_: cancel.set())
        for sig in (signal.SIGINT, signal.SIGTERM)
    }
    try:
        config = RunnerConfig(
            args.sandbox,
            args.workdir,
            args.model,
            defaults.timeout_seconds if args.timeout is None else args.timeout,
            BudgetLimits(
                **{
                    field.name: getattr(args, field.name)
                    for field in fields(BudgetLimits)
                }
            ),
        )
        if args.task is None:
            result = run(args.prompt, config, cancel=cancel)
            status = result.termination_reason
        else:
            result = TaskExecutor(config).execute(load_task(args.task), cancel=cancel)
            status = result.status
    except ValueError as exc:
        parser.error(str(exc))
    finally:
        for sig, handler in previous.items():
            signal.signal(sig, handler)
    print(json.dumps(asdict(result), ensure_ascii=True))
    return {
        "completed": 0,
        "functional_checks_passed": 0,
        "timeout": 124,
        "cancelled": 130,
    }.get(status, 1)
