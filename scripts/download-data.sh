#!/bin/bash
set -euo pipefail

# ── Helpers ──────────────────────────────────────────────
readonly RED='\033[0;31m'
readonly GREEN='\033[0;32m'
readonly BLUE='\033[0;34m'
readonly CYAN='\033[0;36m'
readonly BOLD='\033[1m'
readonly NC='\033[0m' # No Color / reset

info()    { echo -e "${BLUE}ℹ${NC}  $*"; }
success() { echo -e "${GREEN}✔${NC}  $*"; }
error()   { echo -e "${RED}✖ Error:${NC}  $*" >&2; }
step()    { echo -e "\n${BOLD}${CYAN}▶ $*${NC}"; }
header()  { echo -e "\n${BOLD}══════════════════════════════════════${NC}";
            echo -e "${BOLD}  $*${NC}";
            echo -e "${BOLD}══════════════════════════════════════${NC}\n"; } 
            
# ── Main ─────────────────────────────────────────────────
header "Prime Time Travelers raw data downloader"

PROJECT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$PROJECT_DIR"

DATA_DIR="raw"
VENV_DIR=".venv-kaggle"

if [[ -d "$DATA_DIR" ]] && [[ -n "$(find "$DATA_DIR" -mindepth 1 -print -quit)" ]]; then
    info "Dataset already exists in $DATA_DIR. Skipping download."
    exit 0
fi

python3 -m venv "$VENV_DIR"

"$VENV_DIR/bin/pip" install --upgrade pip
"$VENV_DIR/bin/pip" install kaggle six

mkdir -p "$DATA_DIR"

"$VENV_DIR/bin/kaggle" datasets download \
    -d elemento/nyc-yellow-taxi-trip-data \
    --unzip \
    -p "$DATA_DIR"

success "Dataset downloaded."