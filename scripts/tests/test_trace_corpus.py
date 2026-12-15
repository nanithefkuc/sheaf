"""Tests for the Sheaf v2 Phase 1.5/2 tooling.

Two groups:

* **Pure tests** (no binaries, no mounts): the synthetic fixture corpus is
  labeled and internally consistent, and the budget ratchet semantics
  (tighten / widen-blocked / never-tighten-on-failure / atomic caller-path
  write) behave correctly.
* **Honesty tests** (no real binaries needed): with deliberately bogus binary
  paths both drivers report *unavailable* (exit 2) — never a silent pass
  (exit 0) — and an unacknowledged full-scale run is a usage error.

An optional real end-to-end test runs the driver when the v2 binaries are
actually staged/built; otherwise it skips with an explicit reason (a skip is a
report, not a pass).

These tests never rewrite the repository budget fixture: ratchet writes go to
caller-selected temporary paths, and ``perf_gate`` is pointed at a temp file
via ``--budgets``.
"""

from __future__ import annotations

import inspect
import json
import subprocess
import sys
from pathlib import Path

import pytest

import perf_gate
from sheaf_e2e import harness as H
from sheaf_e2e import synthetic as S

REPO_ROOT = Path(__file__).resolve().parents[2]
SCRIPTS = REPO_ROOT / "scripts"


# --------------------------------------------------------------------------
# Fixtures: synthetic corpus (properties, not length or wiring).
# --------------------------------------------------------------------------


def test_fixtures_are_labeled_synthetic() -> None:
    for p in S.load_patterns():
        assert p.synthetic is True, f"{p.id} is not labeled synthetic"
        assert "synthetic" in p.source.lower() or "hand-authored" in p.source.lower(), (
            f"{p.id} source does not declare itself synthetic/hand-authored"
        )


def test_coarse_expectation_model_is_consistent() -> None:
    for p in S.load_patterns():
        S.assert_internal_consistency(p)


def test_recorded_fixtures_are_not_mislabeled_as_synthetic() -> None:
    recorded = SCRIPTS / "fixtures" / "recorded"
    if not recorded.is_dir():
        pytest.skip("no recorded fixtures yet (strace recordings are produced on demand)")
    for meta in recorded.glob("*.json"):
        data = json.loads(meta.read_text())
        assert data.get("synthetic") is not True, f"{meta} is a recording but labeled synthetic"


def test_strace_default_trace_expr_is_arm64_safe() -> None:
    trace_expr = inspect.signature(H.StraceRecorder.record).parameters["trace_expr"].default
    tokens = [tok.strip() for tok in trace_expr.split(",") if tok.strip()]
    for legacy in ("open", "rename", "renameat", "unlink", "mkdir", "link", "symlink", "chmod"):
        assert legacy not in tokens, f"bare legacy syscall {legacy!r} breaks strace on aarch64"
        assert f"?{legacy}" in tokens, f"optional legacy syscall ?{legacy!r} missing from trace_expr"
    for modern in (
        "openat",
        "renameat2",
        "unlinkat",
        "mkdirat",
        "linkat",
        "symlinkat",
        "fchmod",
        "fchmodat",
    ):
        assert modern in tokens, f"modern syscall {modern!r} missing from trace_expr"


# --------------------------------------------------------------------------
# Budget ratchet semantics (pure; no binaries, no repository writes).
# --------------------------------------------------------------------------


def _budget_doc() -> dict:
    # Minimal budget document for ratchet tests. Status values here are inputs,
    # not assertions; the ratchet only special-cases "report_only".
    return {
        "policy": {"ratchet": "tighten_only"},
        "micro": {
            "m_typical": {"budget": 10.0, "unit": "ms", "status": "aspirational", "direction": "lower_is_better"},
            "m_large": {"budget": 20.0, "unit": "ms", "status": "aspirational", "direction": "lower_is_better"},
        },
        "e2e": {
            "e_rss": {"budget": 200.0, "unit": "MB", "status": "aspirational", "direction": "lower_is_better"},
            "e_growth": {"budget": None, "unit": "MB", "status": "report_only", "direction": "lower_is_better"},
        },
    }


def test_ratchet_tightening_succeeds() -> None:
    data = _budget_doc()
    _d, tightened, widened, refused = perf_gate.update_budgets(
        data, {"m_typical": 5.0}, margin=0.0, allow_widen=False
    )
    assert "m_typical" in tightened
    assert data["micro"]["m_typical"]["budget"] == 5.0
    assert widened == [] and refused == []


def test_ratchet_widening_blocked_unless_explicit() -> None:
    data = _budget_doc()
    _d, tightened, widened, refused = perf_gate.update_budgets(
        data, {"m_typical": 50.0}, margin=0.0, allow_widen=False
    )
    assert data["micro"]["m_typical"]["budget"] == 10.0  # unchanged: widening blocked
    assert "m_typical" in refused and tightened == [] and widened == []

    data2 = _budget_doc()
    _d2, t2, w2, r2 = perf_gate.update_budgets(
        data2, {"m_typical": 50.0}, margin=0.0, allow_widen=True
    )
    assert data2["micro"]["m_typical"]["budget"] == 50.0  # widened with the explicit flag
    assert "m_typical" in w2 and t2 == [] and r2 == []


def test_ratchet_failed_or_unavailable_never_tightens() -> None:
    data = _budget_doc()
    _d, tightened, widened, refused = perf_gate.update_budgets(
        data, {"m_typical": None, "e_rss": None}, margin=0.0, allow_widen=False
    )
    assert data["micro"]["m_typical"]["budget"] == 10.0
    assert data["e2e"]["e_rss"]["budget"] == 200.0
    assert tightened == [] and widened == []
    assert set(refused) == {"m_typical", "e_rss"}


def test_ratchet_report_only_never_changes() -> None:
    data = _budget_doc()
    _d, tightened, _widened, refused = perf_gate.update_budgets(
        data, {"e_growth": 42.0}, margin=0.0, allow_widen=False
    )
    assert data["e2e"]["e_growth"]["budget"] is None
    assert tightened == [] and "e_growth" in refused


def test_ratchet_margin_applied() -> None:
    data = _budget_doc()
    perf_gate.update_budgets(data, {"m_typical": 4.0}, margin=0.1, allow_widen=False)
    assert data["micro"]["m_typical"]["budget"] == 4.4  # 4.0 * (1 + 0.1)


def test_write_budgets_atomic_targets_caller_path_only(tmp_path) -> None:
    repo_fixture = SCRIPTS / "perf-budgets.json"
    original = repo_fixture.read_bytes()
    target = tmp_path / "chosen-budgets.json"
    perf_gate.write_budgets_atomic(_budget_doc(), target)
    assert target.is_file()
    assert json.loads(target.read_text())["micro"]["m_typical"]["budget"] == 10.0
    assert list(tmp_path.glob("*.tmp-*")) == []  # atomic: no leftover temp file
    assert repo_fixture.read_bytes() == original  # repository fixture untouched


# --------------------------------------------------------------------------
# Honesty: drivers report unavailable / usage errors, never a false pass.
# --------------------------------------------------------------------------


def _run(script: str, args: list[str]) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, str(SCRIPTS / script), *args],
        capture_output=True,
        text=True,
        timeout=180,
    )


BOGUS = ["--sheaf", "/nonexistent-sheaf-bin/sheaf", "--sheafd", "/nonexistent-sheafd-bin/sheafd"]


def test_trace_driver_reports_unavailable_not_pass() -> None:
    proc = _run("e2e_trace.py", [*BOGUS, "--skip-crash", "--skip-watchdog", "--summary-only"])
    assert proc.returncode == H.EXIT_UNAVAILABLE, (
        f"expected exit {H.EXIT_UNAVAILABLE}, got {proc.returncode}\n{proc.stdout}\n{proc.stderr}"
    )
    assert "unavailable" in proc.stdout.lower()


def test_perf_gate_reports_unavailable_not_pass() -> None:
    proc = _run("perf_gate.py", [*BOGUS, "--scale", "quick", "--group", "smoke", "--summary-only"])
    assert proc.returncode == H.EXIT_UNAVAILABLE, (
        f"expected exit {H.EXIT_UNAVAILABLE}, got {proc.returncode}\n{proc.stdout}\n{proc.stderr}"
    )


def test_perf_gate_rejects_unacked_full_scale() -> None:
    proc = _run("perf_gate.py", [*BOGUS, "--scale", "full", "--group", "smoke"])
    assert proc.returncode == H.EXIT_USAGE, (
        f"--scale full without --acknowledge-full-scale must be a usage error, got {proc.returncode}"
    )


def test_cli_update_writes_only_to_budgets_path(tmp_path) -> None:
    repo_fixture = SCRIPTS / "perf-budgets.json"
    original = repo_fixture.read_bytes()
    target = tmp_path / "budgets.json"
    target.write_bytes(original)  # caller-selected temp budget file, pre-seeded
    proc = _run(
        "perf_gate.py",
        [
            *BOGUS,
            "--scale", "quick", "--group", "smoke",
            "--budgets", str(target), "--update", "--summary-only",
        ],
    )
    # bogus binaries -> unavailable measurements -> explicit exit 2, but the
    # run rewrote the caller-selected file, never the repository fixture
    assert proc.returncode == H.EXIT_UNAVAILABLE
    assert target.is_file()
    assert repo_fixture.read_bytes() == original


# --------------------------------------------------------------------------
# Source discovery: an explicit --prefix fails closed on a partial set.
# --------------------------------------------------------------------------


def test_partial_prefix_refuses_mixed_set(tmp_path) -> None:
    # A staged prefix whose bin/current carries ONLY `sheaf` must not be
    # silently topped up from the build tree: the missing binaries stay
    # unresolved and require() fails closed (no mixed-source set).
    prefix = tmp_path / "prefix"
    current = prefix / "bin" / "current"
    current.mkdir(parents=True)
    sheaf_bin = current / "sheaf"
    sheaf_bin.write_text("#!/bin/sh\nexit 0\n")
    sheaf_bin.chmod(0o755)
    # A build tree that DOES contain sheafd — it must NOT be mixed in.
    build_tree = tmp_path / "build" / "target" / "release"
    build_tree.mkdir(parents=True)
    stray = build_tree / "sheafd"
    stray.write_text("#!/bin/sh\nexit 0\n")
    stray.chmod(0o755)

    bset = H.discover_binaries(
        prefix=str(prefix), repo_root=str(tmp_path / "build"), profile="release"
    )
    assert bset.get("sheaf") == sheaf_bin
    assert bset.get("sheafd") is None  # not pulled from the build tree
    assert bset.get("sheaf-mcp") is None
    with pytest.raises(H.ToolUnavailable):
        bset.require("sheaf", "sheafd")

# --------------------------------------------------------------------------
# Optional: real end-to-end verification (only when binaries are present).
# --------------------------------------------------------------------------


def _binaries_available() -> bool:
    try:
        H.discover_binaries().require("sheaf", "sheafd")
        return True
    except H.ToolUnavailable:
        return False


@pytest.mark.skipif(
    not _binaries_available(),
    reason="v2 binaries not staged/built; real E2E verification requires them (explicit skip, not a pass)",
)
def test_real_end_to_end_pattern_corpus() -> None:
    proc = _run("e2e_trace.py", ["--skip-crash", "--skip-watchdog", "--summary-only"])
    assert proc.returncode == H.EXIT_OK, f"E2E corpus failed:\n{proc.stdout}\n{proc.stderr}"
