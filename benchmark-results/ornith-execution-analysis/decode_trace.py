"""Decode the bounded guest evidence envelope."""

import base64
import json
import zlib


def decode_trace(stdout):
    stream = zlib.decompressobj()
    decoded = stream.decompress(base64.b64decode(stdout.strip(), validate=True), 262145)
    if len(decoded) > 262144 or not stream.eof or stream.unused_data:
        raise ValueError("invalid guest trace bounds")
    return json.loads(decoded)
