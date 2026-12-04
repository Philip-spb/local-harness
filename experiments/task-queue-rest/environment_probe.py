"""Exercise the installed experiment dependencies without a candidate or network."""

import sqlite3
from pathlib import Path
from tempfile import TemporaryDirectory

import pytest
import uvicorn
from fastapi import FastAPI
from fastapi.testclient import TestClient
from pydantic import BaseModel


class ProbeInput(BaseModel):
    value: int


def test_environment() -> None:
    app = FastAPI()

    @app.post("/probe")
    def echo(payload: ProbeInput) -> ProbeInput:
        return payload

    client = TestClient(app)
    assert client.post("/probe", json={"value": 7}).json() == {"value": 7}
    assert client.post("/probe", json={"value": "invalid"}).status_code == 422
    assert uvicorn.Config(app).app is app

    with TemporaryDirectory() as directory:
        path = Path(directory) / "probe.sqlite"
        with sqlite3.connect(path) as connection:
            connection.execute("CREATE TABLE probe (value INTEGER)")
            connection.execute("INSERT INTO probe VALUES (7)")
        with sqlite3.connect(path) as connection:
            assert connection.execute("SELECT value FROM probe").fetchone() == (7,)


if __name__ == "__main__":
    raise SystemExit(pytest.main(["-q", __file__]))
