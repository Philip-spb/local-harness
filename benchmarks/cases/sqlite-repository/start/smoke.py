import tempfile
from pathlib import Path

from repository import NoteRepository

with tempfile.TemporaryDirectory() as directory:
    repo = NoteRepository(Path(directory) / "notes.db")
    note_id = repo.add("hello", "world")
    assert repo.get(note_id) == (note_id, "hello", "world")
    repo.close()
