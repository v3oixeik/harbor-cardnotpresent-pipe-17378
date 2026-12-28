#!/bin/sh
# Local mode needs only python3 and git. Container mode is optional.
set -eu
cd "$(dirname "$0")/.."
if [ "${1:-}" = "docker" ]; then
  docker compose build
  docker compose run --rm app python -m pytest tests -q
fi
python3 audit/verify_all.py
sha256sum -c audit/SHA256SUMS
