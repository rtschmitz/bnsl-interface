#!/usr/bin/env bash
set -euo pipefail

repo_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
cd "$repo_dir"
export BNSL_DATA_DIR="${BNSL_DATA_DIR:-$HOME/bnsldata}"
export BNSL_DB_DIR="$BNSL_DATA_DIR"
export BNSL_INPUT_DIR="$BNSL_DATA_DIR/inputs"
export BNSL_GENERATED_DIR="$BNSL_DATA_DIR/generated"
export BNSL_CACHE_DIR="$BNSL_DATA_DIR/cache"
unset FA_DB_PATH DRAFT_DB_PATH DB_PATH BNSL_MIGRATION_BUILD
# Local testing must not send league notifications.
export BNSL_TEST_MODE="${BNSL_TEST_MODE:-1}"
printf 'BNSL data: %s\nTest mode: %s (1 disables Discord/email)\nOpen http://127.0.0.1:%s\n' "$BNSL_DATA_DIR" "$BNSL_TEST_MODE" "${BNSL_PORT:-5000}"
exec "$repo_dir/venv/bin/python" -m flask --app app:create_app run --host 127.0.0.1 --port "${BNSL_PORT:-5000}"
