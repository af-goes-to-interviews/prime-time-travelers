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
check_cmd() {
    if ! command -v "$1" &>/dev/null; then
        error "$1 is required but not installed."
        exit 1
    fi
}
 
# ── Main ─────────────────────────────────────────────────
header "Prime Time Travelers Pipeline Setup"

PROJECT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$PROJECT_DIR"

step "Check prerequisites"

check_cmd java
check_cmd sbt
check_cmd python3
check_cmd docker
check_cmd terraform
check_cmd gcloud
check_cmd curl
check_cmd sha256sum

if ! docker compose version &>/dev/null; then
    error "'docker compose' plugin is required but not installed."
    exit 1
fi

if ! docker info &>/dev/null; then 
    error "Docker daemon is not running."
    exit 1
fi

success "All prerequisites satisfied."

step "Create .env"

echo "HOST_GID=$(id -g)" > .env

success "Created/overwrote .env."

step "Download Spark BigQuery connector"

CONNECTOR_VERSION="0.46.2"
CONNECTOR_DIR="infrastructure/docker/lib"
CONNECTOR_JAR="spark-4.1-bigquery-${CONNECTOR_VERSION}.jar"
CONNECTOR_PATH="${CONNECTOR_DIR}/${CONNECTOR_JAR}"
CONNECTOR_URL="https://storage.googleapis.com/spark-lib/bigquery/${CONNECTOR_JAR}"
CONNECTOR_SHA256="4bcfadd6898f98141a44d696824f807bb3d0565e7ec590854ef9d7a7b294b6da"

mkdir -p "$CONNECTOR_DIR"

if [[ ! -f "${CONNECTOR_DIR}/${CONNECTOR_JAR}" ]]; then    
    curl -fL "$CONNECTOR_URL" -o "${CONNECTOR_DIR}/${CONNECTOR_JAR}"    
fi

if ! echo "$CONNECTOR_SHA256  $CONNECTOR_PATH" | sha256sum --check; then
    rm -f "$CONNECTOR_PATH"
    exit 1
fi

success "Spark BigQuery connector is available and verified."


step "Configure Google Cloud authentication"

ADC="$HOME/.config/gcloud/application_default_credentials.json"
SPARK_ADC="$HOME/.config/ptt/spark-writer-adc.json"
SERVICE_ACCOUNT="ptt-spark-writer@prime-time-travelers.iam.gserviceaccount.com"

if ! gcloud auth application-default print-access-token &>/dev/null; then
    info "Google Cloud credentials not found or expired."
    info "Run the following command to authenticate: gcloud auth application-default login"
    exit 1
else
    success "Application Default Credentials available."
fi

gcloud config set project prime-time-travelers

if [[ ! -f "$SPARK_ADC" ]]; then
    info "Generating Spark service-account credentials..."
    (
        set -e

        BACKUP="$(mktemp)"
        cp "$ADC" "$BACKUP"

        # shellcheck disable=SC2329
        restore_adc() {
            cp "$BACKUP" "$ADC"
            rm -f "$BACKUP"
        }
        trap restore_adc EXIT

        gcloud auth application-default login \
            --impersonate-service-account="$SERVICE_ACCOUNT" \
            --scopes=https://www.googleapis.com/auth/cloud-platform

        install -D -m 640 "$ADC" "$SPARK_ADC"
    )
else
    success "Spark service-account credentials already exist."
fi

step "Check Spark credentials permissions"

SPARK_ADC="$HOME/.config/ptt/spark-writer-adc.json"
HOST_GID="$(id -g)"

if [[ ! -r "$SPARK_ADC" ]]; then
    error "Spark ADC file is not readable by the current user."
    exit 1
fi

if [[ "$(stat -c '%g' "$SPARK_ADC")" != "$HOST_GID" ]]; then
    info "Updating Spark ADC file group ownership to GID $HOST_GID."
    chgrp "$HOST_GID" "$SPARK_ADC"
fi

chmod 640 "$SPARK_ADC"

if [[ "$(stat -c '%g' "$SPARK_ADC")" != "$HOST_GID" ]]; then
    error "Spark ADC file group ownership does not match host GID."
    exit 1
fi

success "Spark ADC permissions configured."

success "Google Cloud project configured."

step "Initialize Terraform"

cd infrastructure/terraform

export TF_VAR_project_id="prime-time-travelers"

terraform init -input=false
terraform validate

cd "$PROJECT_DIR"

success "Terraform initialized and configuration validated."

step "Build pipeline"

cd "$PROJECT_DIR/pipeline"
sbt clean assembly
cd "$PROJECT_DIR"

success "Pipeline assembly built."

success "Finished setting up Prime Time Travelers"