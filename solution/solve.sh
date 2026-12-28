#!/bin/sh
# Apply the reference implementation to the legacy pipeline.
set -eu
cd "$(dirname "$0")/.."
git apply solution/reference.patch
echo "reference patch applied"
