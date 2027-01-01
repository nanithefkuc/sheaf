"""Focused measurement-correctness tests (no real binaries required).

These exercise the pure decision logic the §10.3 metrics depend on, so a false
proof cannot slip back in:

* a tool that runs and fails is a **FAIL**; only a missing tool / unusable
  environment is *unavailable* (never a silent pass, never a dressed-up failure);
* content-completion requires EVERY expected file's exact final image — a
  partial capture, a quiet Lsn, or a wrong image can never count as complete;
* the temp-repo container keeps daemon logs OUTSIDE the captured project and
  excludes the live store from git before any ``git add``.

The fakes here are isolated test doubles for one test's duration; they are not
permanent feature fallbacks in the drivers.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

import pytest

import perf_gate
from sheaf_e2e import harness as H


def _opts(tmp_path: Path) -> argparse.Namespace:
    budgets = tmp_path / "budgets.json"
    budgets.write_text(json.dumps({"policy": {}, "micro": {}, "e2e": {}}))
    return argparse.Namespace(
        sheaf=None,
        sheafd=None,
        prefix=None,
        profile="release",
        scale="quick",
        acknowledge_full_scale=False,
        group="smoke",
        micro=False,
        build=False,
        settle_ms=75,
        margin=0.05,
        summary_only=False,
        json_out=None,
        strict=False,
        update=False,
        allow_widen=False,
        budgets=str(budgets),
    )


# --------------------------------------------------------------------------
# FAIL vs unavailable (a tool that ran and failed is never "unavailable").
# --------------------------------------------------------------------------


def test_tool_failure_is_fail_not_unavailable(tmp_path: Path) -> None:
    gate = perf_gate.PerfGate(_opts(tmp_path))
    # Missing tool / unusable environment are the ONLY unavailable cases.
    assert (
        gate._status_for_exc("m", H.ToolUnavailable("git", "missing"), {}).status
        is H.Status.UNAVAILABLE
    )
    assert (
        gate._status_for_exc("m", H.EnvironmentUnavailable("FUSE", "no /dev/fuse"), {}).status
        is H.Status.ENVIRONMENT_UNAVAILABLE
    )
    # A CLI/protocol HarnessError (the tool ran and failed) is a FAIL.
    assert gate._status_for_exc("m", H.HarnessError("sheaf up failed"), {}).status is H.Status.FAIL


# --------------------------------------------------------------------------
# Content completion: every expected file must have its exact final image.
# --------------------------------------------------------------------------


def test_content_completion_requires_every_exact_image(tmp_path: Path) -> None:
    gate = perf_gate.PerfGate(_opts(tmp_path))
    expected = {"src/a.txt": "alpha", "src/b.txt": "beta"}

    class CompleteDaemon:
        def call(self, method, params=None):
            assert method == "diff"
            part = (params or {}).get("path")
            files = [
                {"path": rel, "after": {"text": text}}
                for rel, text in expected.items()
                if part is None or rel.startswith(f"{part}/")
            ]
            return {"files": files, "truncated": False}

    assert gate._wait_content_complete(CompleteDaemon(), expected, timeout=2.0) is True

    class PartialDaemon:
        """Only one file ever lands; the other never does."""

        def call(self, method, params=None):
            return {"files": [{"path": "src/a.txt", "after": {"text": "alpha"}}], "truncated": False}

    # A partial capture must NOT count complete (times out -> False).
    assert gate._wait_content_complete(PartialDaemon(), expected, timeout=0.3) is False

    class WrongImageDaemon:
        """All files present, but one carries the wrong bytes."""

        def call(self, method, params=None):
            return {
                "files": [
                    {"path": "src/a.txt", "after": {"text": "alpha"}},
                    {"path": "src/b.txt", "after": {"text": "WRONG"}},
                ],
                "truncated": False,
            }

    assert gate._wait_content_complete(WrongImageDaemon(), expected, timeout=0.3) is False


# --------------------------------------------------------------------------
# Temp-repo container: logs outside the project, store excluded from git.
# --------------------------------------------------------------------------


def test_temp_repo_container_keeps_logs_outside_project() -> None:
    repo = H.TempRepo(git=False, prefix="sheaf-test-container-")
    try:
        # The project is a subdir of the owned container; logs live beside it.
        assert repo.root.parent == repo.container
        log = repo.log_path("daemon.log")
        assert log.parent == repo.logs_dir
        assert repo.container in log.parents
        assert repo.root not in log.parents  # a log is never inside the captured project
    finally:
        repo.cleanup()


@pytest.mark.skipif(not H.tool_has("git"), reason="git not available")
def test_temp_repo_git_excludes_store_before_add() -> None:
    repo = H.TempRepo(git=True, prefix="sheaf-test-git-")
    try:
        exclude = repo.root / ".git" / "info" / "exclude"
        text = exclude.read_text()
        # The live WAL and build artifacts must be ignored BEFORE any git add,
        # so the WAL is never committed/checked out as files.
        assert ".sheaf/" in text
        assert "target/" in text
    finally:
        repo.cleanup()


# --------------------------------------------------------------------------
# SHEAF_NO_COMPILE actually skips the compiling tiers (not just annotates).
# --------------------------------------------------------------------------


def test_no_compile_actually_skips_compiling_tiers(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setenv("SHEAF_NO_COMPILE", "1")
    budgets = tmp_path / "budgets.json"
    budgets.write_text(
        json.dumps(
            {
                "micro": {
                    "m_typical": {
                        "budget": 10.0,
                        "unit": "ms",
                        "status": "aspirational",
                        "criterion": "diff:bench_x",
                    }
                },
                "e2e": {
                    "cargo_build_incremental_ratio": {
                        "budget": 2.0,
                        "unit": "ratio",
                        "status": "aspirational",
                    }
                },
            }
        )
    )
    opts = argparse.Namespace(
        sheaf="/nonexistent-sheaf-bin/sheaf",
        sheafd="/nonexistent-sheafd-bin/sheafd",
        prefix=None,
        profile="release",
        scale="quick",
        acknowledge_full_scale=False,
        group="all",
        micro=True,
        build=True,
        settle_ms=75,
        margin=0.05,
        summary_only=False,
        json_out=None,
        strict=False,
        update=False,
        allow_widen=False,
        budgets=str(budgets),
    )
    gate = perf_gate.PerfGate(opts)
    gate.run()
    names = {r.name for r in gate.results}
    assert "compile_guard" in names
    # Both compiling tiers were actually skipped (never dispatched), not merely
    # annotated — SHEAF_NO_COMPILE must prevent any compilation.
    assert "m_typical" not in names
    assert "cargo_build_incremental_ratio" not in names


# --------------------------------------------------------------------------
# Protected benchmark workspace input + honest missing-tool handling.
# --------------------------------------------------------------------------


def test_bench_workspace_copy_preserves_input_bytes(tmp_path: Path) -> None:
    """The supplied benchmark workspace is read-only: the copy keeps every
    source byte/metadata file and excludes build/credential state, so cargo
    clean/build can never run against (or touch) the input."""
    ws = tmp_path / "workspace"
    (ws / "src").mkdir(parents=True)
    (ws / "Cargo.toml").write_text('[package]\nname = "bench"\nversion = "0.1.0"\n')
    (ws / "Cargo.lock").write_text("# lock\n")
    (ws / "src" / "lib.rs").write_text("pub fn f() -> i32 { 42 }\n")
    # build/credential state that must NOT be copied
    (ws / ".git").mkdir()
    (ws / ".git" / "HEAD").write_text("ref: refs/heads/main\n")
    (ws / "target").mkdir()
    (ws / "target" / "debug").mkdir()
    (ws / "target" / "debug" / "artifact").write_bytes(b"\x00" * 16)
    (ws / ".cargo-home").mkdir()
    (ws / ".cargo-home" / "credentials").write_text("secret\n")
    (ws / ".sheaf").mkdir()
    (ws / ".sheaf" / "store").mkdir()

    before = {p.relative_to(ws): p.read_bytes() for p in ws.rglob("*") if p.is_file()}

    dst = tmp_path / "copy" / "ws"
    perf_gate._copy_workspace(ws, dst)

    # input preserved byte-for-byte
    after = {p.relative_to(ws): p.read_bytes() for p in ws.rglob("*") if p.is_file()}
    assert after == before
    # the copy keeps source metadata and drops build/credential state
    for rel in ("Cargo.toml", "Cargo.lock", "src/lib.rs"):
        assert (dst / rel).read_bytes() == (ws / rel).read_bytes()
    for excluded in (".git", "target", ".cargo-home", ".sheaf"):
        assert not (dst / excluded).exists()


def test_missing_external_tool_is_unavailable_not_crash(tmp_path: Path, monkeypatch) -> None:
    """A missing external tool (find_tool) surfaces as an explicit
    *unavailable* metric, never an uncaught traceback out of the dispatch."""
    opts = _opts(tmp_path)
    # A separate file: _opts() seeds tmp_path/budgets.json with an empty doc.
    budgets = tmp_path / "fuse-budgets.json"
    budgets.write_text(json.dumps({
        "policy": {},
        "micro": {},
        "e2e": {
            "git_status_ratio": {"budget": 1.3, "unit": "ratio", "status": "aspirational",
                                  "direction": "lower_is_better", "requires_fuse": True},
            "rg_ratio": {"budget": 1.3, "unit": "ratio", "status": "aspirational",
                          "direction": "lower_is_better", "requires_fuse": True},
        },
    }))
    opts.budgets = str(budgets)
    opts.group = "fuse"
    real_find_tool = H.find_tool

    def fake_find_tool(name: str) -> str:
        if name == "rg":
            raise H.ToolUnavailable("rg", "not found on PATH (test fixture)")
        return real_find_tool(name)

    monkeypatch.setattr(H, "find_tool", fake_find_tool)
    gate = perf_gate.PerfGate(opts)
    code = gate.run()
    statuses = {r.name: r.status for r in gate.results}
    assert statuses["rg_ratio"] is H.Status.UNAVAILABLE
    # no metric FAILed, so the exit code is the explicit unavailable code
    assert code == H.EXIT_UNAVAILABLE


@pytest.mark.parametrize(
    ("status", "strict", "expected"),
    [
        ("aspirational", False, H.Status.OK),
        ("aspirational", True, H.Status.FAIL),
        ("measured", False, H.Status.FAIL),
        ("report_only", True, H.Status.OK),
    ],
)
def test_strict_enforces_aspirational_overruns(tmp_path, status, strict, expected) -> None:
    opts = _opts(tmp_path)
    opts.strict = strict
    gate = perf_gate.PerfGate(opts)
    gate.budgets["ratio"] = ("e2e", {"budget": 1.2, "unit": "ratio", "status": status})
    result = gate.finalize(H.CheckResult("ratio", H.Status.OK, measured=1.4))
    assert result.status is expected
    assert result.extra["enforced"] is (status != "report_only" and (strict or status == "measured"))