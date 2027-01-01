"""Pytest configuration for the Sheaf v2 tooling test suite.

Puts the ``scripts`` directory on the import path so ``sheaf_e2e`` resolves
regardless of the pytest invocation cwd. These tests never target the live
development tree or the installed v1 store; anything that needs a repository
uses an isolated ``tempfile`` directory via the harness.
"""

from __future__ import annotations

import sys
from pathlib import Path

SCRIPTS_DIR = Path(__file__).resolve().parents[1]
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))
