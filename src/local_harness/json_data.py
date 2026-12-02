"""Decode bounded UTF-8 records without accepting ambiguous object keys."""

import json


def json_value(raw: bytes | bytearray) -> object:
    def unique(pairs: list[tuple[str, object]]) -> dict:
        result = dict(pairs)
        if len(result) != len(pairs):
            raise ValueError("duplicate JSON object key")
        return result

    def invalid_constant(_: str) -> object:
        raise ValueError("invalid JSON numeric constant")

    return json.loads(
        raw.decode("utf-8"), object_pairs_hook=unique, parse_constant=invalid_constant
    )


def json_object(raw: bytes | bytearray) -> dict[str, object]:
    obj = json_value(raw)
    if not isinstance(obj, dict):
        raise json.JSONDecodeError("expected a JSON object", "", 0)
    return obj
