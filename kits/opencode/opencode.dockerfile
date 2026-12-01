FROM docker.io/astral/uv:0.13.7@sha256:96f40d3904aad8d0bd010539001d36c8e2188b981e1334471a90c4a1d93bb490 AS uv
FROM docker.io/library/python:3.12.12-slim-bookworm@sha256:593bd06efe90efa80dc4eee3948be7c0fde4134606dd40d8dd8dbcade98e669c

COPY --from=uv /uv /usr/local/bin/uv
COPY requirements.txt /tmp/python-kit-requirements.txt
ARG TARGETARCH
RUN apt-get update \
    && apt-get install -y --no-install-recommends bash ca-certificates curl git ripgrep vim-tiny \
    && rm -rf /var/lib/apt/lists/* \
    && ln -s /usr/bin/vim.tiny /usr/local/bin/vim \
    && uv pip install --system --no-cache --only-binary :all: --require-hashes -r /tmp/python-kit-requirements.txt \
    && rm /tmp/python-kit-requirements.txt \
    && case "$TARGETARCH" in \
        arm64) asset=arm64; checksum=6c7390a391917b0c241a1530b2efb40ac7255d9a2c49dd363f5c7dc8178adaeb ;; \
        amd64) asset=x64-baseline; checksum=1bf509e8055b00693bf14d1623fd74712a7c6c107565e2acf38044944e7535d7 ;; \
        *) exit 1 ;; \
    esac \
    && curl -fsSL "https://github.com/anomalyco/opencode/releases/download/v2.4.3/opencode-linux-${asset}.tar.gz" -o /tmp/opencode.tar.gz \
    && printf '%s  %s\n' "$checksum" /tmp/opencode.tar.gz | sha256sum -c - \
    && tar -xzf /tmp/opencode.tar.gz -C /usr/local/bin opencode \
    && rm /tmp/opencode.tar.gz \
    && groupadd --gid 1000 agent \
    && useradd --uid 1000 --gid 1000 --create-home --shell /bin/bash agent \
    && install -d -o agent -g agent /home/agent/workspace /home/agent/.config/opencode

COPY opencode.json /opt/python-kit/opencode.json
ENV HOME=/home/agent \
    OPENCODE_CONFIG=/opt/python-kit/opencode.json \
    OPENCODE_DISABLE_AUTOUPDATE=true
USER agent
WORKDIR /home/agent/workspace
ENTRYPOINT ["opencode"]
CMD []
