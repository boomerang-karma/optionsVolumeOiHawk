#!/usr/bin/env bash
# ===========================================================================
# optionsVolumeOiHawk - environment setup for an Oracle Cloud (OCI) VM.
#
# Works on Oracle Linux (dnf/yum) and Ubuntu (apt). Installs Python + a venv,
# the Python deps, scaffolds .env, optionally applies the DB schema, and
# installs cron jobs for the daily EOD pull + a morning OI-finalize pass.
#
# Usage:
#   ./install.sh                 # full setup + cron, in this directory
#   ./install.sh --apply-schema  # also create tables in $DATABASE_URL
#   ./install.sh --no-cron       # skip cron installation
#   ./install.sh --dir /opt/oihawk
# ===========================================================================
set -euo pipefail

# ---- args -----------------------------------------------------------------
APP_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
INSTALL_CRON=true
APPLY_SCHEMA=false

while [[ $# -gt 0 ]]; do
  case "$1" in
    --dir)           APP_DIR="$2"; shift 2 ;;
    --no-cron)       INSTALL_CRON=false; shift ;;
    --apply-schema)  APPLY_SCHEMA=true; shift ;;
    -h|--help)
      grep '^#' "$0" | sed 's/^# \{0,1\}//'; exit 0 ;;
    *) echo "Unknown option: $1" >&2; exit 1 ;;
  esac
done

say()  { printf '\033[1;32m==>\033[0m %s\n' "$*"; }
warn() { printf '\033[1;33m[warn]\033[0m %s\n' "$*"; }
die()  { printf '\033[1;31m[error]\033[0m %s\n' "$*" >&2; exit 1; }

# ---- privilege ------------------------------------------------------------
SUDO=""
if [[ "$(id -u)" -ne 0 ]]; then
  command -v sudo >/dev/null 2>&1 && SUDO="sudo" || die "Run as root or install sudo."
fi

# ---- detect package manager ----------------------------------------------
say "Detecting package manager..."
if   command -v dnf >/dev/null 2>&1; then PKG=dnf
elif command -v yum >/dev/null 2>&1; then PKG=yum
elif command -v apt-get >/dev/null 2>&1; then PKG=apt
else die "No supported package manager (dnf/yum/apt) found."; fi
say "Using: $PKG"

install_packages() {
  case "$PKG" in
    apt)
      $SUDO apt-get update -y
      $SUDO apt-get install -y python3 python3-venv python3-pip git cron
      $SUDO systemctl enable --now cron 2>/dev/null || true
      ;;
    dnf|yum)
      $SUDO $PKG install -y python3 python3-pip git cronie
      $SUDO systemctl enable --now crond 2>/dev/null || true
      ;;
  esac
}

say "Installing system packages (python3, pip, venv, git, cron)..."
install_packages

# ---- python venv + deps ---------------------------------------------------
say "Creating virtualenv at $APP_DIR/.venv ..."
python3 -m venv "$APP_DIR/.venv"
"$APP_DIR/.venv/bin/python" -m pip install --upgrade pip >/dev/null
say "Installing Python dependencies..."
"$APP_DIR/.venv/bin/pip" install -r "$APP_DIR/requirements.txt"

# ---- .env scaffold --------------------------------------------------------
if [[ ! -f "$APP_DIR/.env" ]]; then
  cp "$APP_DIR/.env.example" "$APP_DIR/.env"
  chmod 600 "$APP_DIR/.env"
  warn "Created $APP_DIR/.env from template - EDIT IT and add MARKETDATA_TOKEN + DATABASE_URL."
else
  say ".env already exists; leaving it untouched."
fi

mkdir -p "$APP_DIR/logs"
chmod +x "$APP_DIR/run.sh" 2>/dev/null || true

# ---- optional schema apply ------------------------------------------------
env_has_placeholders() {
  grep -Eq 'your_marketdata_token_here|user:password@host' "$APP_DIR/.env"
}

if $APPLY_SCHEMA; then
  if env_has_placeholders; then
    warn ".env still has placeholder values; skipping schema apply."
    warn "Fill .env, then run:  cd $APP_DIR && ./run.sh --apply-schema"
  else
    say "Applying database schema..."
    ( cd "$APP_DIR" && "$APP_DIR/.venv/bin/python" - <<'PY'
import os
from dotenv import load_dotenv
import psycopg2
load_dotenv()
url = os.environ.get("DATABASE_URL")
if not url:
    raise SystemExit("DATABASE_URL not set in .env")
with open("schema.sql") as fh:
    ddl = fh.read()
conn = psycopg2.connect(url)
with conn.cursor() as cur:
    cur.execute(ddl)
conn.commit()
conn.close()
print("Schema applied.")
PY
    ) || warn "Schema apply failed - check DATABASE_URL."
  fi
fi

# ---- cron -----------------------------------------------------------------
# Times are UTC (OCI VMs default to UTC). US market closes 16:00 ET.
#   Evening EOD pull : 21:00 UTC, Mon-Fri  (~17:00 EDT, after the close)
#   Morning finalize : 11:00 UTC, Tue-Sat  (re-pulls the *previous* session,
#                      whose OI the OCC finalizes overnight, via --date yesterday)
# Adjust the hours if your VM is not on UTC or for EST (shift +1h in winter).
install_cron() {
  local marker="# optionsVolumeOiHawk"
  local evening="0 21 * * 1-5 $APP_DIR/run.sh >> $APP_DIR/logs/ingest.log 2>&1 $marker"
  local morning="0 11 * * 2-6 $APP_DIR/run.sh --date \$(date -u -d yesterday +\\%F) >> $APP_DIR/logs/ingest.log 2>&1 $marker"
  ( crontab -l 2>/dev/null | grep -v "$marker" || true
    echo "$evening"
    echo "$morning"
  ) | crontab -
  say "Installed cron jobs (view with: crontab -l)."
}

if $INSTALL_CRON; then
  if command -v crontab >/dev/null 2>&1; then
    install_cron
  else
    warn "crontab not available; skipping cron install."
  fi
else
  say "Skipping cron (--no-cron)."
fi

# ---- done -----------------------------------------------------------------
cat <<EOF

$(say "Setup complete.")
Next steps:
  1. Edit secrets:        nano $APP_DIR/.env
  2. Create the tables:   cd $APP_DIR && ./run.sh --apply-schema   (first run also ingests)
  3. Test a pull:         ./run.sh --dry-run
  4. Logs:                $APP_DIR/logs/ingest.log
  5. Cron schedule:       crontab -l
EOF
