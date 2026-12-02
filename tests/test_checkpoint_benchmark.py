import base64
import importlib
import os
from pathlib import Path
from threading import Event

import pytest

EXPERIMENT = (
    Path(__file__).resolve().parents[1] / "benchmark-results" / "ornith-early-stopping"
)


@pytest.fixture
def checkpoint_reader(monkeypatch, tmp_path):
    monkeypatch.syspath_prepend(str(EXPERIMENT))
    monkeypatch.syspath_prepend(str(EXPERIMENT.parent))
    reader = importlib.import_module("benchmark_support.artifacts")
    directory = tmp_path.resolve() / "workspace"
    directory.mkdir()
    monkeypatch.setattr(reader, "DIRECTORIES", directory.parts[1:])
    return reader, directory / "inventory.py"


def test_checkpoint_reader_recovers_exact_bytes(checkpoint_reader):
    reader, path = checkpoint_reader
    expected = b"\xef\xbb\xbf# byte proof\r\n\xff"
    path.write_bytes(expected)
    assert reader.snapshot(path.name) == expected


@pytest.mark.parametrize("kind", ["symlink", "hardlink", "fifo", "oversize", "parent"])
def test_checkpoint_reader_rejects_unsafe_artifacts(checkpoint_reader, kind):
    reader, path = checkpoint_reader
    source = path.parent.parent / "other.py"
    source.write_bytes(b"# synthetic")
    if kind == "symlink":
        path.symlink_to(source)
    elif kind == "hardlink":
        os.link(source, path)
    elif kind == "fifo":
        os.mkfifo(path)
    elif kind == "oversize":
        path.write_bytes(b"x" * (reader.MAX_BYTES + 1))
    else:
        directory = path.parent
        target = directory.with_name("displaced")
        directory.rename(target)
        (target / path.name).write_bytes(b"# synthetic")
        directory.symlink_to(target, target_is_directory=True)
    with pytest.raises((ValueError, OSError)):
        reader.snapshot(path.name)


def test_checkpoint_observer_deduplicates_bytes_and_keeps_reversions(
    checkpoint_reader,
):
    observer_module = importlib.import_module("checkpoint_observer")
    observer = observer_module.CheckpointObserver(
        "unused", "inventory.py", b"baseline", Event()
    )
    observer._frame(bytearray(b"R" + base64.b64encode(b"baseline")), 1.0)
    for index, raw in enumerate((b"one", b"one", b"two", b"one"), 2):
        observer._pending = {"step": index}
        observer._frame(bytearray(b"D" + base64.b64encode(raw)), float(index))
    assert observer.stats["unchanged"] == 1
    assert list(observer.artifacts.values()) == [b"one", b"two"]
    assert [point["step"] for point in observer.timeline] == [2, 4, 5]
    assert observer.timeline[0]["sha256"] == observer.timeline[2]["sha256"]
    assert observer.timeline[-1]["monotonic_seconds"] == 5.0


def test_canonical_timeout_leaves_regression_unknown(checkpoint_reader):
    benchmark = importlib.import_module("run_checkpoints")
    previous = {"canonical": "passed", "requirements": {"probe": "pass"}}
    current = {"canonical": "timeout", "requirements": {"probe": "fail"}}
    assert benchmark.compare(previous, current) == {
        "canonical": None,
        "requirements": ["probe"],
    }
