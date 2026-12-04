"""Operator-owned checks staged only in the offline verifier."""

import importlib
import sqlite3
import subprocess
import sys
import time
from collections.abc import Iterator
from contextlib import contextmanager, redirect_stdout
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

from fastapi import FastAPI
from fastapi.testclient import TestClient


class Mismatch(Exception):
    """An observed violation of the public interface."""


def require(condition: object, detail: str) -> None:
    if not condition:
        raise Mismatch(detail)


@contextmanager
def client_for(db: Path) -> Iterator[TestClient]:
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    module = importlib.import_module("service")
    factory = getattr(module, "create_app", None)
    require(callable(factory), "Missing create_app factory")
    app = factory(str(db))
    require(isinstance(app, FastAPI), "Factory must return a FastAPI app")
    with TestClient(app, raise_server_exceptions=False) as client:
        yield client


def create(client: TestClient, **payload: object) -> str:
    response = client.post("/tasks", json=payload)
    require(response.status_code == 201, "Create must return 201")
    task = response.json()
    require(isinstance(task, dict), "Create must return a task object")
    require(task.get("status") == "pending", "New tasks must start pending")
    task_id = task.get("id")
    require(isinstance(task_id, str) and task_id, "Expected a nonempty string ID")
    return task_id


def retrieve(client: TestClient, task_id: str) -> dict[str, Any]:
    response = client.get(f"/tasks/{task_id}")
    require(response.status_code == 200, "Retrieve must return 200")
    task = response.json()
    require(isinstance(task, dict) and task.get("id") == task_id, "Wrong task")
    return task


def await_status(client: TestClient, task_id: str, expected: str) -> None:
    deadline = time.monotonic() + 3
    while time.monotonic() < deadline:
        status = retrieve(client, task_id).get("status")
        if status == expected:
            return
        if status in ("completed", "failed", "cancelled"):
            break
        time.sleep(0.02)
    raise Mismatch(f"Task did not reach {expected}")


def http_contract(db: Path) -> None:
    with client_for(db) as client:
        health = client.get("/health")
        require(health.status_code == 200, "Health must return 200")
        require(health.json() == {"status": "ok"}, "Wrong health payload")
        for payload in ({"delay_ms": -1}, {"delay_ms": 2001}, {"delay_ms": "bad"}):
            result = client.post("/tasks", json=payload)
            require(result.status_code == 422, "Invalid delay must return 422")
        task_ids = {create(client), create(client)}
        require(len(task_ids) == 2, "Created tasks must have distinct IDs")
        for task_id in task_ids:
            retrieve(client, task_id)
        response = client.get("/tasks")
        require(response.status_code == 200, "List must return 200")
        tasks = response.json()
        require(isinstance(tasks, list), "List must return a JSON array")
        require(
            all(
                isinstance(task, dict) and isinstance(task.get("id"), str)
                for task in tasks
            ),
            "List must contain task objects with string IDs",
        )
        require({task["id"] for task in tasks} == task_ids, "Wrong list contents")
        unknown = "00000000-0000-4000-8000-000000000000"
        require(client.get(f"/tasks/{unknown}").status_code == 404, "Missing get")
        require(
            client.post(f"/tasks/{unknown}/cancel").status_code == 404, "Missing cancel"
        )


def lifecycle(db: Path) -> None:
    with client_for(db) as client:
        active = create(client, delay_ms=1200)
        await_status(client, active, "running")
        cancelled = client.post(f"/tasks/{active}/cancel")
        require(cancelled.status_code == 200, "Cancellation must return 200")
        task = cancelled.json()
        require(
            isinstance(task, dict)
            and task.get("id") == active
            and task.get("status") == "cancelled",
            "Cancellation must return the updated task",
        )
        time.sleep(1.25)
        require(
            retrieve(client, active).get("status") == "cancelled", "Cancellation lost"
        )
        done = create(client)
        await_status(client, done, "completed")
        failed = create(client, fail=True)
        await_status(client, failed, "failed")
        for task_id in (active, done, failed):
            result = client.post(f"/tasks/{task_id}/cancel")
            require(result.status_code == 409, "Terminal cancellation must return 409")


def restarted(db: Path, task_id: str) -> None:
    with client_for(db) as client:
        require(retrieve(client, task_id).get("status") == "completed", "Status lost")


def persistence(db: Path) -> None:
    with client_for(db) as client:
        task_id = create(client)
        await_status(client, task_id, "completed")
    require(db.is_file(), "No database at the configured path")
    with sqlite3.connect(f"{db.as_uri()}?mode=ro", uri=True) as connection:
        integrity = connection.execute("PRAGMA integrity_check").fetchone()
        tables = connection.execute(
            "SELECT count(*) FROM sqlite_master WHERE type = 'table' "
            "AND name NOT LIKE 'sqlite_%'"
        ).fetchone()
        require(
            integrity == ("ok",) and tables and tables[0], "Expected a SQLite schema"
        )
    result = subprocess.run(
        [sys.executable, "-I", "-B", __file__, str(db), task_id],
        capture_output=True,
        timeout=8,
        check=False,
    )
    if result.returncode not in (0, 10):
        raise RuntimeError("Restart probe failed to complete")
    require(result.returncode == 0, "A fresh process must retrieve the completed task")


def deliverables(_: Path) -> None:
    readme = Path("README.md").read_text(encoding="utf-8").lower()
    require(
        "pytest" in readme and "/tasks" in readme, "Document testing and task routes"
    )
    require("uvicorn" in readme, "Document the server launch command")
    result = subprocess.run(
        [sys.executable, "-I", "-B", "-m", "pytest", "-q", "test_service.py"],
        env={
            "PATH": "/usr/local/bin:/usr/bin:/bin",
            "PYTEST_DISABLE_PLUGIN_AUTOLOAD": "1",
        },
        capture_output=True,
        timeout=8,
        check=False,
    )
    if result.returncode not in (0, 1, 2, 5):
        raise RuntimeError("Pytest did not complete normally")
    require(result.returncode == 0, "Candidate tests must collect and pass")


def passed(check: str) -> bool:
    checks = {
        "http": http_contract,
        "lifecycle": lifecycle,
        "persistence": persistence,
        "deliverables": deliverables,
    }
    try:
        with TemporaryDirectory() as directory, redirect_stdout(sys.stderr):
            checks[check](Path(directory) / "tasks.sqlite3")
    except Mismatch as error:
        print(str(error), file=sys.stderr)
        return False
    return True


if __name__ == "__main__":
    try:
        restarted(Path(sys.argv[1]), sys.argv[2])
    except Mismatch:
        raise SystemExit(10) from None
