# Ornith lightweight Python instructions benchmark

## Implementation

- The previous calculator harness guest had no `rg` on PATH. OpenCode 2.4.3's
  installed binary resolves `rg` on PATH, checks its own binary cache, then
  falls back to downloading ripgrep 15.1.0 from GitHub. The earlier guest's
  download log coincides with the sandbox policy denial. The kit now installs
  Debian's ripgrep at build time. The corrected calculator worker reported
  ripgrep 13.0.0. Runtime policy grants stayed limited to the three local Ollama
  HTTP routes. [Prior report](../ornith-2026-12-01/REPORT.md)
- Valid tool failures are counted in their open step. A session must still
  complete the OpenCode protocol before functional verification. The tests
  exercise successful recovery, premature EOF, and a reactive budget stop at
  the first accepted finish after a tool error.
- The optional Python profile is copied into the guest as `AGENTS.md`.
  The benchmark records the profile name and content hash independently of the
  starter-file hash. Post-run inspection checks OpenCode's initial instruction
  registry for the guest path and matching text.

## Pilot

Calculator arm C passed the canonical check on attempt one with OpenCode
2.4.3 and Ornith 1.5 9B. OpenCode ran for 148.52 seconds across six accepted
steps with zero tool errors. The first recorded direct implementation edit
was at 80.38 seconds after OpenCode recorded the user message, with two prior
assistant steps. The stop succeeded and the initial instruction registry
showed no workspace profile. [Result](calculator-C.json) · [Evidence](calculator-C.meta.json)

The first provisioning attempt stalled in the Docker Sandboxes daemon.
A fresh worker after daemon recovery ran the pilot successfully.

## Controlled comparison

| Arm | Mode | Python instructions |
| --- | --- | --- |
| A | Standalone OpenCode | Off |
| B | Standalone OpenCode | On |
| C | Local Harness | Off |
| D | Local Harness | On |

The round uses fresh 2-CPU, 2-GiB, mount-free workers from the same corrected
image, the same resident Ornith model and OpenCode configuration, identical
task and starter hashes within each case, and the original acceptance checks.
Each arm uses a 270-second agent limit and a 300-second task deadline.
Standalone observes reactive budgets and runs one attempt. Harness enforces
them and permits the task's bounded retry after a confirmed mismatch.

The calculator standalone baseline completed a `glob` call under the
corrected image. Its policy log recorded a denied model-catalog request and
local Ollama traffic. No GitHub request appeared in that run. OpenCode stored
the exact profile content in both profiled calculator sessions and no
workspace instructions in either baseline session.

## Results

The run JSON files hold raw token counts, budget estimates, acceptance outcomes,
and cleanup results. Companion metadata holds the post-stop trace observations.

| Case and arm | Outcome | OpenCode time | Attempts / steps | First direct edit / prior steps | Suspected Python execute calls | Tool errors | Source changed |
| --- | --- | ---: | ---: | ---: | ---: | ---: | --- |
| [calculator A](calculator-A.json) | Pass | 76.1 s | 1 / 6 | 39.7 s / 2 | 0 | 0 | yes |
| [calculator B](calculator-B.json) | Pass | 106.8 s | 1 / 8 | 25.7 s / 1 | 0 | 0 | yes |
| [calculator C](calculator-C.json) | Pass | 148.5 s | 1 / 6 | 80.4 s / 2 | 0 | 0 | yes |
| [calculator D](calculator-D.json) | Pass | 94.7 s | 1 / 6 | 53.3 s / 2 | 0 | 0 | yes |
| [csv-parser A](csv-parser-A.json) | Timeout | 271.2 s | 1 / 7 | — | 0 | 0 | no |
| [csv-parser B](csv-parser-B.json) | Timeout | 271.7 s | 1 / 6 | 150.0 s / 1 | 0 | 0 | yes |
| [csv-parser C](csv-parser-C.json) | Timeout | 271.7 s | 1 / 4 | 222.3 s / 2 | 0 | 0 | yes |
| [csv-parser D](csv-parser-D.json) | Timeout | 272.1 s | 1 / 8 | 135.0 s / 2 | 0 | 0 | yes |
| [async-rate-limiter A](async-rate-limiter-A.json) | Timeout | 271.7 s | 1 / 2 | — | 0 | 0 | no |
| [async-rate-limiter B](async-rate-limiter-B.json) | Timeout | 271.8 s | 1 / 1 | — | 0 | 0 | no |
| [async-rate-limiter C](async-rate-limiter-C.json) | Timeout | 271.7 s | 1 / 3 | — | 0 | 1 | no |
| [async-rate-limiter D](async-rate-limiter-D.json) | Timeout | 271.3 s | 1 / 6 | 106.0 s / 2 | 0 | 0 | yes |

Each arm passed 1 of 3 tasks. All four calculator runs passed on the first
attempt. All eight CSV and rate limiter runs timed out before acceptance, and
all workers stopped successfully. OpenCode's instruction registry confirmed the workspace profile in all six
profiled runs and recorded none in the six baselines. The selected profile SHA-256 was
`76d750cff93d053bf72c2893cb7db7504c8a3edd399d9eff4e9c3b116171eafc`.

A changed, syntactically valid module was present in three of four profiled
timeouts and one of four unprofiled timeouts. In each pair where both arms
had a recorded direct edit, the profiled arm edited sooner. No suspected
Python-in-JavaScript calls were found in the bounded traces. The unprofiled
harness rate limiter run made a successful read after a tool-local read error,
then reached its normal deadline. No run with a tool error reached successful
protocol completion in this sample. The recovery regression test covers that
case.

## Measurement limits

First-edit timings use completed direct file writes and edits in OpenCode's
stored session trace. They can miss changes made through shell or JavaScript.
The post-stop source snapshot reports whether the starter changed and parses as
Python. A changed, parseable module does not establish functional behavior.
Suspected Python calls to JavaScript `execute` are detected heuristically.
Functional checks run in the shared sandbox. One run per arm and task cannot
establish a stable success rate or isolate how individual instructions help.
