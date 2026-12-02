"""Entry point for the shared guest artifact sampler."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from benchmark_support.artifacts import stream_checkpoints

if __name__ == "__main__":
    stream_checkpoints(sys.argv[1])
