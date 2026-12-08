#!/usr/bin/env bash
# Start, stop, restart or check Machine Queue's supervisor (queue API, worker, engines, gateway).
# The same verbs work in every project's services.sh.
#
#   ./services.sh start      (does nothing if already up)
#   ./services.sh stop       pauses dispatch; refuses while jobs are running or cancelling
#   ./services.sh restart    as stop, then start; dispatch ends as it was before
#   ./services.sh status     exits 0 when it runs here (API answering, or supervisor alive but stuck)
#
# Windows (Git Bash): a hidden supervisor process. macOS: the launchd agent internal.machine-queue.
# The ComfyUI manager is separate:
#   .venv/bin/python -m machine_queue.comfy_manager status|restart|stop
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")"
verb="${1:-}"; shift || true
case "$verb" in start|stop|restart|status) ;; *) awk 'NR>1 && /^#/ {sub(/^# ?/, ""); print; next} NR>1 {exit}' "$(basename -- "$0")" >&2; exit 2 ;; esac
[[ $# == 0 ]] || { echo "unknown option: $1" >&2; exit 2; }
for python in .venv/Scripts/python.exe .venv/bin/python; do
  [[ -x "$python" ]] && exec "$python" -m machine_queue.service "$verb"
done
echo "No .venv here. Run uv sync --locked first." >&2
exit 1
