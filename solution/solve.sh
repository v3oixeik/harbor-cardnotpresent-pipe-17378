#!/bin/sh
# Apply the reference implementation to the legacy pipeline.
set -eu
cd "$(dirname "$0")/.."
if [ "${ALT:-0}" = "1" ]; then
  git apply solution/alt_impl.patch
  echo "alternative patch applied"
else
  git apply solution/reference.patch
  echo "reference patch applied"
fi
