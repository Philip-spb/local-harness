"""Historical import paths for the shared worker implementation."""

import sys

from local_harness._workers import artifacts, lifecycle, output, sandbox, transport

for _module in (artifacts, lifecycle, output, sandbox, transport):
    sys.modules[f"{__name__}.{_module.__name__.rsplit('.', 1)[-1]}"] = _module
