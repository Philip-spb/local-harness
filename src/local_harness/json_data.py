"""Decode bounded UTF-8 records without accepting ambiguous object keys."""

import json


def json_object(raw: bytes | bytearray) -> dict[str, object]:
    def unique(pairs: list[tuple[str, object]]) -> dict:
        result = dict(pairs)
        if len(result) != len(pairs):
            raise ValueError("duplicate JSON object key")
        return result

    def invalid_constant(_: str) -> object:
        raise ValueError("invalid JSON numeric constant")

    obj = json.loads(
        raw.decode("utf-8"), object_pairs_hook=unique, parse_constant=invalid_constant
    )
    if not isinstance(obj, dict):
        raise json.JSONDecodeError("expected a JSON object", "", 0)
    return obj
