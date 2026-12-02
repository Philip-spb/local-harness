"""Fixed guest code and bounded transports for exact artifact bytes."""

import base64
import zlib
from pathlib import Path

from local_harness.artifact_transport import argument_chunks, artifact_arguments

from . import artifacts

ARTIFACT_SOURCE = Path(artifacts.__file__).read_text()
RECOVER = (
    ARTIFACT_SOURCE
    + """
raw = snapshot(sys.argv[1])
print(digest(raw))
print(base64.b64encode(raw).decode('ascii'))
"""
)
ARTIFACT_CAPTURE = 65 + artifacts.encoded_size(artifacts.MAX_BYTES) + 1
MAX_TRACE_BYTES = 262144
# zlib's compressBound formula for its default deflate configuration.
MAX_COMPRESSED_TRACE = (
    MAX_TRACE_BYTES
    + (MAX_TRACE_BYTES >> 12)
    + (MAX_TRACE_BYTES >> 14)
    + (MAX_TRACE_BYTES >> 25)
    + 13
)
TRACE_CAPTURE = artifacts.encoded_size(MAX_COMPRESSED_TRACE) + 1
STAGE = """
import base64, json, pathlib, sys
root = pathlib.Path('benchmark-case')
root.mkdir()
for name, data in json.loads(''.join(sys.argv[2:])).items():
    with (root / name).open('xb') as out:
        out.write(base64.b64decode(data, validate=True))
if sys.argv[1]:
    p = pathlib.Path.home() / '.config/opencode/opencode.json'
    with p.open('x') as out:
        out.write(sys.argv[1])
"""

UNPACK_SCRIPT = """
import base64, sys, zlib
split = sys.argv.index("--", 1)
script = zlib.decompress(base64.b64decode("".join(sys.argv[1:split]), validate=True))
sys.argv[1:] = sys.argv[split + 1:]
exec(compile(script, "<operator guest script>", "exec"))
"""


def packed_script(source: str, *args: str) -> tuple[str, ...]:
    encoded = base64.b64encode(zlib.compress(source.encode())).decode("ascii")
    return (UNPACK_SCRIPT, *argument_chunks(encoded), "--", *args)


def stage_args(files: dict[str, bytes], overlay: str) -> tuple[str, ...]:
    return (
        overlay,
        *artifact_arguments(
            files,
            allowed_names=frozenset((*artifacts.MODULES, "AGENTS.md", "smoke.py")),
        ),
    )


def unpack_recovery(stdout: str) -> bytes:
    sha, encoded, terminator = stdout.split("\n")
    raw = artifacts.decode_artifact(encoded)
    if terminator or artifacts.digest(raw) != sha:
        raise ValueError("recovered artifact digest mismatch")
    return raw
