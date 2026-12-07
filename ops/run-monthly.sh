#!/usr/bin/env bash
# Cron wrapper for the monthly retention run.
set -euo pipefail

if [[ ! -r /etc/trk-archive.env ]]; then
  echo "missing /etc/trk-archive.env" >&2
  exit 2
fi

set -a
# shellcheck disable=SC1091
. /etc/trk-archive.env
set +a

exec /opt/trk-archive/venv/bin/python -m trk_archive run "$@"
