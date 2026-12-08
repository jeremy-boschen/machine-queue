#!/usr/bin/env bash
# Shared environment for the Git Bash service entry points.
set -euo pipefail
project_root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
cd -- "$project_root"
python="$project_root/.venv/Scripts/python.exe"
if [[ ! -f "$python" ]]; then
    printf 'Missing Windows virtual environment. Run uv sync --locked first.\n' >&2
    exit 1
fi
