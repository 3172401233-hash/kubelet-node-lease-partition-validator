#!/usr/bin/env python3
"""Root wrapper so the validator can be run from the repository root."""

from __future__ import annotations

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from node_lease_partition_validator.cli import main  # noqa: E402


if __name__ == "__main__":
    raise SystemExit(main())
