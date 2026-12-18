#!/usr/bin/env sh
set -eu

MODE="${1:-worker}"

if [ "$MODE" = "worker" ]; then
  exec python app.py
fi

if [ "$MODE" = "web" ]; then
  # Run schema DDL once in the container before forking Gunicorn workers.
  # Workers then perform only read-only schema checks in create_app().
  python -c 'from app import initialize_web_databases_once; initialize_web_databases_once()'
  exec gunicorn \
    -w "${WEB_WORKERS:-2}" \
    --timeout "${WEB_TIMEOUT:-180}" \
    -b 0.0.0.0:5000 \
    'web_app:create_app()'
fi

echo "Unknown mode: $MODE (expected: worker | web)" >&2
exit 1
