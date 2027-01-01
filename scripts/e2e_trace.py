#!/usr/bin/env python3
"""Thin entry point for the Phase 1.5/2 end-to-end trace driver.

Equivalent to ``python3 -m sheaf_e2e.trace`` with the ``scripts`` directory on
the import path. See ``--help`` for the full option list.

Exit codes: 0 all-ok, 1 a check failed, 2 a binary/tool/environment was
unavailable (explicit, never a silent pass), 3 usage error.
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from sheaf_e2e.trace import main  # noqa: E402

if __name__ == "__main__":
    raise SystemExit(main())
