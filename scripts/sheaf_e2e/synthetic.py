"""Loaders/validators for the deterministic synthetic trace fixtures.

The fixtures under ``scripts/fixtures/synthetic`` are **hand-authored syscall /
filesystem-op sequences**, explicitly labeled ``synthetic: true``. They are *not*
recordings of real tools. This module:

* loads and schema-validates them (refusing any entry that is not labeled
  synthetic, so a recording can never be mistaken for one or vice versa), and
* provides a deliberately coarse, clearly-labeled expectation model used only
  for internal-consistency replay — the authoritative verification runs against
  the real backend in ``trace.py``.

Recorded traces (real ``strace`` output) live under ``scripts/fixtures/recorded``
and carry ``recorded: true`` metadata written by
``harness.StraceRecorder``. The two corpora are kept separate and self-labelled.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

FIXTURES_DIR = Path(__file__).resolve().parents[1] / "fixtures" / "synthetic"
SAVE_PATTERNS_FILE = FIXTURES_DIR / "save_patterns.json"

VALID_OPS = {
    "write_file",
    "truncate_write",
    "temp_rename",
    "backup_rename",
    "probe",
    "lock_file",
    "autosave",
    "delete_recreate",
    "rename_new",
    "rename_overwrite",
    "long_lived_open",
    "symlink",
    "chmod",
    "mkdir",
    "sleep",
    "unlink",
}
VALID_KINDS = {"Upsert", "Remove", "Rename", "Mkdir", "None"}


class FixtureError(Exception):
    pass


@dataclass
class Pattern:
    id: str
    name: str
    design_ref: str
    synthetic: bool
    source: str
    example_tools: list[str]
    setup: list[dict[str, Any]]
    ops: list[dict[str, Any]]
    expected: list[dict[str, Any]]
    note: str = ""
    raw: dict[str, Any] = field(default_factory=dict, repr=False)


def _validate_pattern(entry: dict[str, Any], index: int) -> Pattern:
    if not isinstance(entry, dict):
        raise FixtureError(f"pattern #{index} is not an object")
    pid = entry.get("id")
    if not isinstance(pid, str) or not pid:
        raise FixtureError(f"pattern #{index} missing id")
    if entry.get("synthetic") is not True:
        raise FixtureError(
            f"pattern {pid!r} is not labeled synthetic=true; recorded fixtures "
            f"must live under fixtures/recorded with recorded=true metadata"
        )
    for key in ("ops", "expected"):
        if not isinstance(entry.get(key), list):
            raise FixtureError(f"pattern {pid!r}: {key} must be a list")
    for op in entry["ops"] + entry.get("setup", []):
        if op.get("op") not in VALID_OPS:
            raise FixtureError(f"pattern {pid!r}: unknown op {op.get('op')!r}")
    for exp in entry["expected"]:
        if exp.get("kind") not in VALID_KINDS:
            raise FixtureError(f"pattern {pid!r}: unknown expected kind {exp.get('kind')!r}")
    return Pattern(
        id=pid,
        name=entry.get("name", pid),
        design_ref=entry.get("design_ref", ""),
        synthetic=True,
        source=entry.get("source", ""),
        example_tools=entry.get("example_tools", []),
        setup=entry.get("setup", []),
        ops=entry["ops"],
        expected=entry["expected"],
        note=entry.get("note", ""),
        raw=entry,
    )


def load_patterns(path: Path | None = None) -> list[Pattern]:
    """Load and validate the save-pattern fixture corpus."""
    file = path or SAVE_PATTERNS_FILE
    if not file.is_file():
        raise FixtureError(f"fixture corpus not found: {file}")
    data = json.loads(file.read_text())
    if data.get("synthetic") is not True:
        raise FixtureError(f"corpus {file} is not labeled synthetic=true at the top level")
    patterns = data.get("patterns")
    if not isinstance(patterns, list) or not patterns:
        raise FixtureError(f"corpus {file} has no patterns")
    return [_validate_pattern(p, i) for i, p in enumerate(patterns)]


def by_id(patterns: list[Pattern]) -> dict[str, Pattern]:
    return {p.id: p for p in patterns}


def coarse_expected_events(pattern: Pattern) -> list[str]:
    """A coarse, clearly-synthetic expectation derived purely from the ops.

    This is an internal-consistency aid only (it encodes §4.3 litter rules and
    the §4.5 handling column at a high level). It is NOT a substitute for the
    real backend verification in ``trace.py``. Returns human-readable strings.
    """
    out: list[str] = []
    litter_paths = {"4913", ".#buffer.txt", "#buffer.txt#"}
    for op in pattern.ops:
        kind = op["op"]
        path = op.get("path", "")
        if kind in ("probe", "lock_file", "autosave") or path in litter_paths:
            out.append(f"litter(no-track): {path or kind}")
            continue
        if kind in ("write_file", "truncate_write", "temp_rename", "backup_rename",
                    "delete_recreate", "long_lived_open", "chmod"):
            out.append(f"Upsert: {path}")
        elif kind == "rename_new":
            out.append(f"Rename: {op.get('from')} -> {op.get('to')}")
        elif kind == "rename_overwrite":
            out.append(f"Upsert(overwrite dst): {op.get('to')}")
        elif kind == "symlink":
            out.append(f"Upsert(symlink): {op.get('linkpath')}")
        elif kind == "mkdir":
            out.append(f"Mkdir: {path}")
    return out


def assert_internal_consistency(pattern: Pattern) -> None:
    """Check the fixture's own expectations match the coarse model.

    Catches a fixture that drifts from its own stated ops. Labelled synthetic;
    only meaningful as a self-consistency check.
    """
    coarse = coarse_expected_events(pattern)
    # Litter ops legitimately produce no tracked events, so only *trackable*
    # coarse expectations contradict an empty `expected` list.
    trackable = [c for c in coarse if not c.startswith("litter")]
    if not pattern.expected and trackable:
        # A pattern that expects nothing but performs trackable ops is suspicious
        # (e.g. a real save mislabeled as litter). Flag it.
        raise FixtureError(
            f"pattern {pattern.id!r} expects no events but coarse model derived trackable {trackable}"
        )
