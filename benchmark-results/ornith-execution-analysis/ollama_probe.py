"""Measure native Ollama timing on synthetic input after the scored runs."""

import json
from urllib.request import ProxyHandler, Request, build_opener

from pilot import MODEL, OUT, now, record

PREFIX = (
    "This is a fictional inventory used to measure processing speed. "
    "The entries contain ordinary items such as notebooks, labels, and envelopes. "
    "Stock counts are examples only and are unrelated to any benchmark.\n"
)
FIELDS = (
    "done_reason",
    "total_duration",
    "load_duration",
    "prompt_eval_count",
    "prompt_eval_duration",
    "eval_count",
    "eval_duration",
)


def main():
    client = build_opener(ProxyHandler({}))
    rows = []
    for case, prefix, suffix in (
        ("short", "", "alpha"),
        ("long", PREFIX * 165, "bravo"),
        ("long_repeat_prefix", PREFIX * 165, "charlie"),
    ):
        request = Request(
            "http://127.0.0.1:11434/api/generate",
            data=json.dumps(
                {
                    "model": MODEL,
                    "prompt": prefix
                    + f"Write a long fictional office inventory starting with {suffix}.",
                    "stream": False,
                    "keep_alive": "5m",
                    "options": {"num_ctx": 49152, "num_predict": 128, "seed": 42},
                }
            ).encode(),
            headers={"Content-Type": "application/json"},
        )
        with client.open(request, timeout=180) as response:
            payload = response.read(65537)
        if len(payload) > 65536:
            raise ValueError("Ollama probe response exceeded its bound")
        data = json.loads(payload)
        if data.get("done") is not True:
            raise ValueError("Ollama probe response was incomplete")
        rows.append({"case": case, **{key: data.get(key) for key in FIELDS}})
        record(OUT / "ollama-probe.json", {"recorded_at": now(), "probes": rows})


if __name__ == "__main__":
    main()
