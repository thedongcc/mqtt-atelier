#!/bin/sh
set -eu

export ATELIER_DATA_DIR="${ATELIER_DATA_DIR:-/data}"
export ATELIER_OPTIONS="${ATELIER_OPTIONS:-/data/options.json}"
export ATELIER_STATIC_DIR="${ATELIER_STATIC_DIR:-/opt/mqtt_atelier/static}"
export ATELIER_HOST="${ATELIER_HOST:-0.0.0.0}"
export ATELIER_PORT="${ATELIER_PORT:-8765}"

exec python3 -m atelier
