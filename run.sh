#!/usr/bin/env bash
# Thin wrapper: activate the venv and run the ingester with any passed args.
# Used by cron and for manual runs, e.g.:  ./run.sh --dry-run
set -euo pipefail
DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
exec "$DIR/.venv/bin/python" "$DIR/ingest.py" "$@"
