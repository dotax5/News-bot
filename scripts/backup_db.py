#!/usr/bin/env python3
"""CLI резервного копирования базы News Bot."""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from newsbot.backup import main

if __name__ == "__main__":
    raise SystemExit(main())
