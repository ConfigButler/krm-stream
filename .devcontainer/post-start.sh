#!/usr/bin/env bash
# Runs on every container start (not just create). Keep it cheap.
set -euo pipefail

workspace_dir="${1:-${containerWorkspaceFolder:-$(pwd)}}"

# A reconnect can change the agent socket or the loaded key. The helper reports missing credentials
# rather than failing: a contributor without a key gets a working container and unsigned commits.
bash "${workspace_dir}/.devcontainer/sync-signing-key.sh" \
  || echo "[post-start] WARNING: sync-signing-key.sh failed; run it by hand to see why." >&2
