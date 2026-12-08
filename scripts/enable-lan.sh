#!/usr/bin/env bash
# Removes the retired 8788 rule; does not open a LAN port.
set -euo pipefail
source "$(dirname -- "${BASH_SOURCE[0]}")/_common.sh"
exec "$python" -m machine_queue.service enable-lan "$@"
