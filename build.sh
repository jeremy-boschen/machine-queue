#!/usr/bin/env bash
# Build Machine Queue. The same verbs work in every project's build.sh.
#
#   ./build.sh         make or refresh .venv from uv.lock (uv sync --locked); safe to run again
#   ./build.sh test    run the tests (pytest)
#
# Then ./services.sh restart picks up the new code.
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")"
verb="${1:-build}"
case "$verb" in build|test) ;; *) awk 'NR>1 && /^#/ {sub(/^# ?/, ""); print; next} NR>1 {exit}' "$(basename -- "$0")" >&2; exit 2 ;; esac
say() { printf '\n==> %s\n' "$*"; }
py=.venv/bin/python
case "$(uname -s)" in MINGW*|MSYS*|CYGWIN*) py=.venv/Scripts/python.exe ;; esac

if [[ "$verb" == test ]]; then
  say "Tests"
  exec "$py" -m pytest -q
fi
say "uv sync --locked"
uv sync --locked
say "Built. Restart it with ./services.sh restart"
