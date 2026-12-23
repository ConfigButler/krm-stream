# Devcontainer for krm-stream — a two-language repo (Go gateway + TypeScript client).
#
# Deliberately slimmer than gitops-api's: no Flux, no kcp, no cert-manager, no
# cloudflared. This repo knows nothing about ConfigButler — it knows KRM. What it
# needs is a Go toolchain, a Node toolchain, Task, and (for proving the gateway
# against a REAL API server rather than only a fake watch) k3d + kubectl.
#
# Stage 1 (ci): everything the test suites and CI need.
# Stage 2 (dev): editor tooling + the non-root `vscode` user.

# Base pinned by digest, on the same Go release gitops-reverser builds with. Dependabot's docker
# ecosystem moves the version and the digest together. This is the toolchain only: the `go` line in
# the two go.mod files is the minimum an ADOPTER needs, and does not follow it.
FROM golang:1.27.5-bookworm@sha256:d545147393d9f53226bb60624f0f53a6173493c9d3eb456ec800e15b9152036e AS ci

ENV DEBIAN_FRONTEND=noninteractive
SHELL ["/bin/bash", "-o", "pipefail", "-c"]

# shellcheck is here for actionlint, which shells out to it to check every `run:` block. Without it
# actionlint silently skips that half of its job and still exits 0, so the local lint passes on a
# workflow CI rejects. Found exactly that way: `task lint` green, CI red, same commit.
RUN apt-get update \
    && apt-get -y install --no-install-recommends \
    git curl ca-certificates vim less jq sudo acl gnupg unzip openssh-client shellcheck \
    && install -m 0755 -d /etc/apt/keyrings \
    && curl -fsSL https://cli.github.com/packages/githubcli-archive-keyring.gpg \
       -o /etc/apt/keyrings/githubcli-archive-keyring.gpg \
    && chmod a+r /etc/apt/keyrings/githubcli-archive-keyring.gpg \
    && echo "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/githubcli-archive-keyring.gpg] https://cli.github.com/packages stable main" \
       > /etc/apt/sources.list.d/github-cli.list \
    && curl -fsSL https://download.docker.com/linux/debian/gpg -o /etc/apt/keyrings/docker.asc \
    && chmod a+r /etc/apt/keyrings/docker.asc \
    && echo "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/docker.asc] https://download.docker.com/linux/debian $(. /etc/os-release && echo "$VERSION_CODENAME") stable" \
       > /etc/apt/sources.list.d/docker.list \
    && apt-get update \
    && apt-get -y install --no-install-recommends gh docker-ce-cli docker-buildx-plugin \
    && apt-get autoremove -y && apt-get clean -y && rm -rf /var/lib/apt/lists/*

# Tool versions — centralized.
# GOLANGCI_LINT_VERSION -> https://github.com/golangci/golangci-lint/releases
# TASK_VERSION          -> https://github.com/go-task/task/releases
# YQ_VERSION            -> https://github.com/mikefarah/yq/releases  (builds conformance/gen/*.json)
# KUBECTL_VERSION / K3D_VERSION — kept in lockstep with gitops-api, so a cluster stood up
#   here behaves identically to the one the gateway will really run against. kubectl supports one
#   minor either side of the server, so it may lead K3S_IMAGE (Taskfile.yml) by one and no more.
# NODE_MAJOR            -> the current Node LTS line. 24 runs `.ts` under `node --test`
#   natively (type stripping), which is why this repo's client suite needs ZERO test deps.
# ACTIONLINT_VERSION    -> https://github.com/rhysd/actionlint/releases
# HADOLINT_VERSION      -> https://github.com/hadolint/hadolint/releases
#   A workflow YAML and a Dockerfile were the only files here with no linter, which is how CI came to
#   pack a bundle it had never built.
ENV PATH="/go/bin:/usr/local/go/bin:${PATH}" \
    GOLANGCI_LINT_VERSION=v2.16.0 \
    TASK_VERSION=v3.55.0 \
    YQ_VERSION=v4.55.1 \
    KUBECTL_VERSION=v1.37.4 \
    K3D_VERSION=v5.9.0 \
    NODE_MAJOR=24 \
    ACTIONLINT_VERSION=1.7.12 \
    HADOLINT_VERSION=2.17.0

RUN test "$(dpkg --print-architecture)" = "amd64" \
    || (echo "This devcontainer currently supports amd64 only." && exit 1)

RUN curl -sSfL https://golangci-lint.run/install.sh | sh -s -- -b /usr/local/bin ${GOLANGCI_LINT_VERSION}

RUN curl -fsSL "https://github.com/go-task/task/releases/download/${TASK_VERSION}/task_linux_amd64.tar.gz" \
    | tar -xzO task > /usr/local/bin/task && chmod +x /usr/local/bin/task

RUN curl -fsSL -o /usr/local/bin/yq "https://github.com/mikefarah/yq/releases/download/${YQ_VERSION}/yq_linux_amd64" \
    && chmod +x /usr/local/bin/yq

RUN curl -fsSL -o /usr/local/bin/kubectl "https://dl.k8s.io/release/${KUBECTL_VERSION}/bin/linux/amd64/kubectl" \
    && chmod +x /usr/local/bin/kubectl

RUN curl -fsSL -o /usr/local/bin/k3d "https://github.com/k3d-io/k3d/releases/download/${K3D_VERSION}/k3d-linux-amd64" \
    && chmod +x /usr/local/bin/k3d

# actionlint: typechecks `${{ }}` expressions, catches invalid `runs-on`/`needs`, and shellchecks
# every `run:` block.
RUN asset="actionlint_${ACTIONLINT_VERSION}_linux_amd64.tar.gz" \
    && base="https://github.com/rhysd/actionlint/releases/download/v${ACTIONLINT_VERSION}" \
    && tmpdir="$(mktemp -d)" \
    && curl -fsSL "${base}/${asset}" -o "${tmpdir}/${asset}" \
    && sum="$(curl -fsSL "${base}/actionlint_${ACTIONLINT_VERSION}_checksums.txt" | awk -v f="${asset}" '$2 == f { print $1 }')" \
    && echo "${sum}  ${tmpdir}/${asset}" | sha256sum -c - \
    && tar -xzf "${tmpdir}/${asset}" -C /usr/local/bin actionlint \
    && rm -rf "${tmpdir}" \
    && actionlint --version

# hadolint: the same for this file. Config in .hadolint.yaml. The `# hadolint ignore=` comments below
# have, until now, been talking to a linter that was not installed. Its checksums.sha256 uses the
# `sha256sum` binary format (space-asterisk), unlike actionlint's.
RUN asset="hadolint-linux-x86_64" \
    && base="https://github.com/hadolint/hadolint/releases/download/v${HADOLINT_VERSION}" \
    && curl -fsSL "${base}/${asset}" -o /usr/local/bin/hadolint \
    && sum="$(curl -fsSL "${base}/checksums.sha256" | awk -v f="*${asset}" '$2 == f { print $1 }')" \
    && echo "${sum}  /usr/local/bin/hadolint" | sha256sum -c - \
    && chmod +x /usr/local/bin/hadolint \
    && hadolint --version

# Node.js — the client's test runner AND its build (tsc). Nothing else needs it.
RUN curl -fsSL https://deb.nodesource.com/gpgkey/nodesource-repo.gpg.key \
       | gpg --dearmor -o /etc/apt/keyrings/nodesource.gpg \
    && chmod a+r /etc/apt/keyrings/nodesource.gpg \
    && echo "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/nodesource.gpg] https://deb.nodesource.com/node_${NODE_MAJOR}.x nodistro main" \
       > /etc/apt/sources.list.d/nodesource.list \
    && apt-get update \
    && apt-get -y install --no-install-recommends nodejs \
    && apt-get autoremove -y && apt-get clean -y && rm -rf /var/lib/apt/lists/*

WORKDIR /workspaces

# Shared Go dir access for both root (build) and vscode (dev).
RUN groupadd --gid 2000 godev \
    && chgrp -R godev /go && chmod -R 2775 /go \
    && setfacl -d -m g:godev:rwx /go && setfacl -d -m u::rwx /go && setfacl -d -m o::rx /go

# `go clean -cache` in the same layer: a build cache cannot survive in an image (Go evicts entries by
# mtime, and a layer freezes those), so without it the cache is only dead weight.
RUN go install golang.org/x/tools/cmd/goimports@v0.54.0 \
    && go clean -cache

# hadolint ignore=SC2016
RUN printf '%s\n' 'export PATH="/go/bin:/usr/local/go/bin:${PATH}"' \
    > /etc/profile.d/go-toolchain-path.sh && chmod 0644 /etc/profile.d/go-toolchain-path.sh

ENV DEBIAN_FRONTEND=dialog
CMD ["/bin/bash"]

# --------------------------------------------------------------------- dev ---
FROM ci AS dev

USER root
ENV DEBIAN_FRONTEND=noninteractive
SHELL ["/bin/bash", "-o", "pipefail", "-c"]

ENV DLV_VERSION=v1.28.0 \
    GOPLS_VERSION=v0.25.0 \
    STATICCHECK_VERSION=v0.8.2 \
    CODEX_VERSION=0.180.0

RUN apt-get update \
    && apt-get -y install --no-install-recommends bash-completion \
    && apt-get autoremove -y && apt-get clean -y && rm -rf /var/lib/apt/lists/*

# Codex CLI. npm's prefix here is /usr, which lives in the container's writable layer — so this
# has to be baked into the image, not installed at post-create, or a rebuild silently loses it.
# The login it writes lands in ~/.codex/auth.json, which devcontainer.json mounts as a volume.
RUN npm install -g "@openai/codex@${CODEX_VERSION}" \
    && npm cache clean --force \
    && codex --version

# hadolint ignore=SC2016
RUN printf '%s\n' \
    '' \
    'if ! shopt -oq posix; then' \
    '  if [ -f /usr/share/bash-completion/bash_completion ]; then' \
    '    . /usr/share/bash-completion/bash_completion' \
    '  fi' \
    '  if command -v task >/dev/null 2>&1 && ! complete -p task >/dev/null 2>&1; then' \
    '    eval "$(task --completion bash)"' \
    '  fi' \
    'fi' \
    >> /etc/bash.bashrc

RUN go install github.com/go-delve/delve/cmd/dlv@${DLV_VERSION} \
    && go install golang.org/x/tools/gopls@${GOPLS_VERSION} \
    && go install honnef.co/go/tools/cmd/staticcheck@${STATICCHECK_VERSION} \
    && go clean -cache

RUN groupadd --gid 1000 vscode \
    && useradd --uid 1000 --gid vscode --shell /bin/bash --create-home vscode \
    && echo 'vscode ALL=(ALL) NOPASSWD:ALL' >> /etc/sudoers.d/vscode \
    && chmod 0440 /etc/sudoers.d/vscode \
    && usermod -aG godev vscode \
    && groupadd -f docker && usermod -aG docker vscode

RUN chown -R vscode:vscode /workspaces && chmod -R 755 /workspaces

USER vscode
ENV DEBIAN_FRONTEND=dialog
CMD ["/bin/bash"]
