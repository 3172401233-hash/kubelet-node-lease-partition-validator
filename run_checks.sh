#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")"

echo "== compileall =="
python3 -m compileall -q node_lease_partition_validator run_validator.py

echo "== unit tests =="
python3 -m unittest discover -s tests -p 'test_*.py'

echo "== acceptance gates =="
python3 run_validator.py acceptance --artifacts-dir artifacts
