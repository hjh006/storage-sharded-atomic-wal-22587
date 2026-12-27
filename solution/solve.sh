#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
TARGET_DIR="${1:-/workspace}"

cp "${SCRIPT_DIR}/engine.py" "${TARGET_DIR}/engine.py"
if [ -f "${SCRIPT_DIR}/test.py" ]; then
  cp "${SCRIPT_DIR}/test.py" "${TARGET_DIR}/test.py"
fi
if [ -f "${SCRIPT_DIR}/notes.md" ]; then
  cp "${SCRIPT_DIR}/notes.md" "${TARGET_DIR}/notes.md"
fi
