# Python Sandbox Kit

The kit is a standalone schema v3 OpenCode workload for local macOS Docker Sandboxes CLI and daemon v0.55.0. Docker supports adding a v3 mixin to a v3 workload with `sbx create WORKLOAD --kit MIXIN`. The stock OpenCode workload grants hosted-provider and package-registry access. This workload declares its own launch contract and inherits zero kit-level network or credential grants. The v2 `spec.yaml` and ZIP packaging workflow uses a different format. See [Docker Sandboxes v0.55.0 release notes](https://docs.docker.com/ai/sandboxes/release-notes/#0550), [kit version compatibility](https://docs.docker.com/ai/sandboxes/customize/#version-compatibility), and [v3 workload authoring](https://docs.docker.com/ai/sandboxes/customize/author/build-an-agent/).

The source build pins the Python and uv images by digest, checks the OpenCode release archive checksum, and installs pytest, Ruff, and their Python dependencies from hash-pinned wheels. Bash, Git, ripgrep, Vim Tiny and their OS dependencies resolve from Debian Bookworm repositories at build time. Their patch versions can change between builds. The OpenCode config pins the built-in OpenAI-compatible Chat adapter and model capabilities for both Ollama models so a blocked external catalog cannot leave either model without an adapter. Context, input, and output limits, timeout values, and compaction settings match the existing worker.

## Provision

Run from the repository root with a signed-in Docker Sandboxes CLI, local daemon, and a trusted kit builder that can reach Docker Hub, Debian, PyPI, and the OpenCode GitHub release assets. The daemon must already use a default-deny network policy. Review it with `sbx --no-input policy ls --wide` before provisioning. To recreate an existing worker, save its guest data, run `sbx stop python-worker` if it is running, and confirm `sbx rm python-worker`. Then run the provisioning commands again. Removing a sandbox also removes its scoped policy rules. Keep exclusive use of the sandbox while provisioning, inspecting, and running the harness.

```sh
sbx version
SBX_KIT_BUILDER=sandbox sbx --no-input create --name python-worker --cpus 2 --memory 2g \
  --skills off --static-mcp none ./kits/opencode
sbx --no-input policy allow network --sandbox python-worker --method GET --path /api/tags localhost:11434
sbx --no-input policy allow network --sandbox python-worker --method POST --path /api/show localhost:11434
sbx --no-input policy allow network --sandbox python-worker --method POST --path /v1/chat/completions localhost:11434
```

On v0.55.0, Docker may try to seed the sandbox builder from the host Docker CLI. If Docker Desktop is unavailable and that step hangs, stop the stalled create and retry with a command-local PATH that contains sbx and the system tools but excludes the unavailable Docker CLI. The standalone builder can pull the frontend and transfer the result as an OCI archive. Use `sbx kit builder status` and `sbx kit builder history ls` to check the builder.

The host Ollama service must listen on port 11434 and already have `ornith-1.5:9b` and `qwen3.5:9b`. The guest addresses it as `host.docker.internal`. Tool installation occurs during source build. The runtime HTTP rules are scoped to `python-worker`. If Docker requests a kit permission or build network approval, review it in trusted provisioning before continuing.

## Validate before running OpenCode

```sh
sbx --no-input inspect python-worker --json
sbx --no-input policy ls python-worker --wide
sbx --no-input secret ls --json --global
sbx --no-input secret ls --json --sandbox python-worker
```

Review inspection locally. Expect two CPUs, 2 GiB, empty host and runtime mount lists, and static MCP with zero servers. On v0.55.0, this workload omits `auth_mode`. The harness requires an empty credential specification and inventories, and verifies that the daemon's saved kit lock matches the workload and grants no permissions. Run the secret queries from a shell without provider credential environment variables and verify that both inventories are empty. The harness limits the environment passed to sbx for this check. Require a deny fallback and only the three HTTP allows above, including after inherited rules are applied. Stop if anything differs. Check guest tool versions and probe the HTTP policy before an agent runs. Docker may expose a GitHub proxy sentinel as `GH_TOKEN`. This worker grants zero credential capabilities and the GitHub request below must be denied.

```sh
sbx --no-input exec python-worker -- sh -ec '
  python3 --version
  uv --version
  pytest --version
  ruff --version
  git --version
  rg --version
  vim --version | head -n 1
  bash --version | head -n 1
  opencode --version
  curl -fsS --max-time 10 http://host.docker.internal:11434/api/tags >/dev/null
  for url in https://example.com https://pypi.org https://api.github.com/user http://host.docker.internal:11434/api/version; do
    codes=$(curl -sS -o /dev/null -w "%{http_code} %{http_connect}" --max-time 10 "$url") || true
    printf "%s %s\n" "$codes" "$url"
    case "$codes" in
      "000 403"|"403 000"|"403 200") ;;
      *) exit 1 ;;
    esac
  done
'
```

Confirm the denied probes appear in `sbx --no-input policy log python-worker`. After a daemon restart, v0.55.0 can omit MCP inventory for a stopped sandbox. Once you have audited the stored policy and sandbox settings, a trusted command such as `sbx --no-input exec python-worker -- /bin/true` initializes inspection data. The harness still requires explicit static MCP and an empty server list.

## Run the Ornith smoke task

```sh
guest_dir=$(sbx --no-input exec python-worker -- mktemp -d /home/agent/workspace/calculator.XXXXXXXX) &&
uv run --locked local-harness --sandbox python-worker --workdir "$guest_dir" \
  --model ollama/ornith-1.5:9b --task examples/python-calculator.json
```

Expect `functional_checks_passed` and `independently_verified: false`. Each run allocates a fresh guest directory. Select Qwen through `--model ollama/qwen3.5:9b`. The functional checks execute in the same sandbox as the agent and check ordinary addition, fractional division, negative operands, and a zero divisor. Each directory is retained in the guest so you can inspect the result.
