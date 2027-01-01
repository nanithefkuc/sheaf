#!/usr/bin/env python3
"""Sheaf v2 §10.3 performance gate.

Measures the §10.3 budgets against the **real** staged backend and the real
external tools (git, rg, cargo, rust-analyzer). Nothing here is a static
constant or a no-op: every reported number comes from an actual run against the
real daemon, and anything that cannot run reports an explicit *unavailable*
status with a reason instead of passing.

Correctness invariants (host review):

* Checkout latency is the **capture-complete** time measured AFTER ``git
  checkout`` exits, proven by waiting until every expected file's daemon
  ``diff`` after-image equals its exact final bytes — not a quiet Lsn, and not
  Git's own walltime. A timeout is a FAIL, never a padded OK.
* The undo benchmark undoes a real **Chapter** across all n files (not the
  default latest Sheet) and verifies every original projection is restored
  after the timer; a partial/no-op undo is a FAIL.
* RSS is measured only after the daemon has settled (``status.watching`` at n,
  no pending events, no commit uncertainty) over a tree populated BEFORE
  ``init`` so all n files are really tracked.
* cargo-build / rust-analyzer ratios run against **two independent temp copies**
  of ``SHEAF_BENCH_WORKSPACE`` with an explicit ``CARGO_TARGET_DIR`` inside each
  copy; the supplied workspace is never modified. rust-analyzer uses its real
  ``analysis-stats`` CLI (or an operator command on a valid workspace).
* ``SHEAF_NO_COMPILE`` actually skips the compiling micro/build tiers.
* A tool that runs and fails is a FAIL; only a missing tool / unusable
  environment is *unavailable*.

Metric tiers (kept separate, per design §10.3):

* ``smoke``  (default) — fast, no compilation: git-status / rg ratios (Tier F,
  need FUSE), checkout capture latency, 300-file undo, daemon RSS, store-growth
  snapshot. Scaled down; ``--scale quick`` finishes in seconds.
* ``micro``  (``--micro``) — the existing ``sheaf-core`` criterion benches.
  Compiles; skipped when ``SHEAF_NO_COMPILE``.
* ``build``  (``--build``) — cargo-build and rust-analyzer index ratios. Compile;
  skipped when ``SHEAF_NO_COMPILE``; need an operator workspace.

Budget semantics (``scripts/perf-budgets.json``):

* Budgets are **aspirational** until measured on CI. Aspirational overruns are
  reported but do **not** fail the gate. Only ``status: "measured"`` entries
  fail (and only under ``--strict`` for aspirational ones). ``report_only``
  never fails.
* ``--update`` only **tightens** a budget (lowers it toward the measurement).
  Widening requires an explicit ``--allow-widen``. It records the latest
  measurement but never claims a ratchet history that does not exist.

Exit codes: 0 ok, 1 a (enforced) budget failed, 2 something unavailable,
3 usage error.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import shlex
import shutil
import subprocess
import sys
import time
from pathlib import Path
from typing import Any, Callable

sys.path.insert(0, str(Path(__file__).resolve().parent))
from sheaf_e2e import harness as H  # noqa: E402

BUDGETS_FILE = Path(__file__).resolve().parent / "perf-budgets.json"

# Scaled-down fixtures per scale. `full` is the §10.3 CI scale and is explicit.
SCALES: dict[str, dict[str, int]] = {
    "quick": {
        "git_status_files": 300,
        "rg_files": 300,
        "checkout_files": 200,
        "undo_files": 30,
        "rss_files": 2000,
    },
    "standard": {
        "git_status_files": 5000,
        "rg_files": 5000,
        "checkout_files": 2000,
        "undo_files": 150,
        "rss_files": 20000,
    },
    "full": {
        "git_status_files": 100000,
        "rg_files": 100000,
        "checkout_files": 10000,
        "undo_files": 300,
        "rss_files": 100000,
    },
}

UNIT_TO_MS = {"ns": 1e-6, "µs": 1e-3, "us": 1e-3, "ms": 1.0, "s": 1e3}

#: Metric ids that compile; skipped entirely when SHEAF_NO_COMPILE is set.
_COMPILE_METRICS = frozenset(
    {"cargo_build_incremental_ratio", "cargo_build_clean_ratio", "rust_analyzer_index_ratio"}
)

#: Directories never copied out of a benchmark workspace (build/credential state).
_WORKSPACE_EXCLUDE = (".git", ".sheaf", "target", ".cargo-home")

#: Per-partition file bound for content verification (daemon caps diff at 2000
#: files / 4 MiB inline text per response, so each partition stays well under).
_CONTENT_PARTITION = 1500


def load_budgets(path: Path = BUDGETS_FILE) -> dict[str, Any]:
    if not path.is_file():
        raise H.HarnessError(f"budget file not found: {path}")
    return json.loads(path.read_text())


def flat_budgets(data: dict[str, Any]) -> dict[str, tuple[str, dict[str, Any]]]:
    out: dict[str, tuple[str, dict[str, Any]]] = {}
    for section in ("micro", "e2e"):
        for mid, entry in (data.get(section) or {}).items():
            out[mid] = (section, entry)
    return out


def update_budgets(
    data: dict[str, Any],
    measurements: dict[str, float | None],
    margin: float,
    allow_widen: bool,
) -> tuple[dict[str, Any], list[str], list[str], list[str]]:
    """Apply ratchet semantics to *data* in place (pure; no I/O, no clock).

    *data* is the loaded budget document; *measurements* maps a metric id to a
    measured value or ``None``. Returns ``(data, tightened, widened, refused)``.

    Ratchet rules:
      * a measurement below the current budget tightens it to ``measured*(1+margin)``;
      * a measurement above the current budget widens it only when *allow_widen*;
      * ``None`` (failed/unavailable) measurements never change a budget;
      * ``report_only`` entries and unknown metric ids are never changed.
    """
    flat = flat_budgets(data)
    tightened: list[str] = []
    widened: list[str] = []
    refused: list[str] = []
    for mid, value in measurements.items():
        found = flat.get(mid)
        if found is None:
            refused.append(mid)
            continue
        _section, entry = found
        if entry.get("status") == "report_only":
            refused.append(mid)
            continue
        if value is None:
            refused.append(mid)  # failed/unavailable: never tighten
            continue
        current = entry.get("budget")
        new = round(value * (1 + margin), 4)
        if current is None or new < current:
            entry["budget"] = new
            tightened.append(mid)
        elif new > current:
            if allow_widen:
                entry["budget"] = new
                widened.append(mid)
            else:
                refused.append(mid)  # widening blocked unless explicit
    return data, tightened, widened, refused


def write_budgets_atomic(data: dict[str, Any], path: Path) -> None:
    """Atomically write *data* as JSON to *path* (temp + fsync + replace + dir fsync).

    The caller selects *path*, so tests/updates never rewrite a repository
    fixture implicitly. Readers see either the old file or the new one, never
    a partial document.
    """
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f"{path.name}.tmp-{os.getpid()}")
    with open(tmp, "w", encoding="utf-8") as fh:
        fh.write(json.dumps(data, indent=2) + "\n")
        fh.flush()
        os.fsync(fh.fileno())
    os.replace(tmp, path)
    dir_fd = os.open(path.parent, os.O_RDONLY)
    try:
        os.fsync(dir_fd)
    finally:
        os.close(dir_fd)


class PerfGate:
    def __init__(self, opts: argparse.Namespace) -> None:
        self.opts = opts
        self.budget_data = load_budgets(Path(opts.budgets))
        self.budgets = flat_budgets(self.budget_data)
        self.binaries = H.discover_binaries(
            sheaf=opts.sheaf, sheafd=opts.sheafd, prefix=opts.prefix, profile=opts.profile
        )
        self.fuse = H.FuseProbe.check()
        self.scale = SCALES[opts.scale]
        self.results: list[H.CheckResult] = []
        self.margin = opts.margin

    # -- budget helpers --------------------------------------------------
    def budget_entry(self, metric_id: str) -> dict[str, Any] | None:
        found = self.budgets.get(metric_id)
        return found[1] if found else None

    def add(self, result: H.CheckResult) -> None:
        self.results.append(result)
        # attach budget info for reporting
        entry = self.budget_entry(result.name)
        if entry and result.budget is None:
            result.budget = entry.get("budget")
            result.unit = entry.get("unit", "")

    def finalize(self, result: H.CheckResult) -> H.CheckResult:
        """Apply budget enforcement to a measured result."""
        entry = self.budget_entry(result.name)
        if result.status != H.Status.OK or result.measured is None or entry is None:
            return result
        budget = entry.get("budget")
        status = entry.get("status", "aspirational")
        result.budget = budget
        result.unit = entry.get("unit", "")
        if budget is None or status == "report_only":
            result.extra["enforced"] = False
            return result
        exceeded = result.measured > budget  # lower_is_better for every metric
        enforced = status == "measured" or self.opts.strict
        result.extra["enforced"] = enforced
        result.extra["exceeded"] = exceeded
        if exceeded and enforced:
            result.status = H.Status.FAIL
            result.detail = f"measured {result.measured:g}{result.unit} exceeds budget {budget:g}{result.unit}"
        elif exceeded:
            result.detail = (
                f"aspirational budget {budget:g}{result.unit} exceeded by "
                f"{result.measured:g}{result.unit} (not enforced)"
            )
        return result

    def _status_for_exc(
        self, name: str, exc: BaseException, entry: dict[str, Any]
    ) -> H.CheckResult:
        """Map an exception to an honest status.

        Only ``ToolUnavailable`` / ``EnvironmentUnavailable`` count as
        *unavailable*; any other ``HarnessError`` (a CLI / protocol failure) is
        a FAIL — a tool that ran and failed is never dressed up as missing.
        """
        budget = entry.get("budget")
        unit = entry.get("unit", "")
        if isinstance(exc, H.ToolUnavailable):
            return H.CheckResult(name=name, status=H.Status.UNAVAILABLE, detail=str(exc),
                                 budget=budget, unit=unit)
        if isinstance(exc, H.EnvironmentUnavailable):
            return H.CheckResult(name=name, status=H.Status.ENVIRONMENT_UNAVAILABLE,
                                 detail=str(exc), budget=budget, unit=unit)
        return H.CheckResult(name=name, status=H.Status.FAIL, detail=str(exc),
                             budget=budget, unit=unit)

    # -- capture-settling / content-completion helpers -------------------
    def _wait_settled(self, daemon: H.Daemon, min_watching: int, timeout: float = 30.0) -> bool:
        """Wait until the daemon tracks >= *min_watching* paths with no pending
        events and no commit uncertainty (the real "capture settled" gate)."""
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            try:
                st = daemon.call("status")
            except H.HarnessError:
                return False
            watching = st.get("watching", 0)
            pending = (st.get("pending") or {}).get("events", 0)
            uncertain = (st.get("capture") or {}).get("commit_uncertain", False)
            if isinstance(watching, int) and watching >= min_watching and pending == 0 and not uncertain:
                return True
            time.sleep(0.1)
        return False

    def _wait_content_complete(
        self,
        daemon: H.Daemon,
        expected: dict[str, str],
        timeout: float,
        partitions: list[str] | None = None,
    ) -> bool:
        """Wait until EVERY path in *expected* has a daemon ``diff`` after-image
        whose inline ``text`` equals the exact expected bytes.

        Batches one bounded ``diff`` call per directory partition (the daemon
        caps a response at 2000 files / 4 MiB inline text), so this never does a
        per-path full-history dump. Returns False on timeout — the caller must
        treat that as incomplete, never as success.
        """
        if partitions is None:
            parents = sorted({str(Path(p).parent) for p in expected})
            partitions = [p for p in parents if p not in (".", "")] or [None]  # type: ignore[list-item]
        by_part: dict[Any, list[str]] = {p: [] for p in partitions}
        for rel in expected:
            for p in partitions:
                if p is None or rel.startswith(f"{p}/"):
                    by_part.setdefault(p, []).append(rel)
                    break
            else:
                by_part.setdefault(None, []).append(rel)
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            ok = True
            for part, rels in by_part.items():
                params: dict[str, Any] = {"from": 0}
                if part is not None:
                    params["path"] = part
                try:
                    res = daemon.call("diff", params)
                except H.HarnessError:
                    ok = False
                    continue
                after: dict[str, Any] = {}
                for f in res.get("files", []):
                    path = f.get("path")
                    if isinstance(path, str):
                        after[path] = (f.get("after") or {}).get("text")
                for rel in rels:
                    if after.get(rel) != expected[rel]:
                        ok = False
                        break
                if not ok:
                    break
            if ok:
                return True
            time.sleep(0.1)
        return False

    # -- measurement: ratio against a no-Sheaf control -------------------
    def _control_repo(self, n_files: int, git: bool = True) -> H.TempRepo:
        repo = H.TempRepo(git=git, prefix="sheaf-perf-control-")
        H.populate_repo(repo.root, n_files, subdir="src")
        return repo

    def measure_tool_ratio(
        self,
        metric_id: str,
        tool: Callable[[Path], list[str]],
        n_files: int,
        requires_fuse: bool,
        sheaf_mount: bool = False,
    ) -> H.CheckResult:
        entry = self.budget_entry(metric_id) or {}
        if requires_fuse and not self.fuse.available:
            return H.CheckResult(
                name=metric_id,
                status=H.Status.ENVIRONMENT_UNAVAILABLE,
                detail=f"Tier F ratio requires a FUSE mount: {self.fuse.reason}",
                budget=entry.get("budget"),
                unit=entry.get("unit", "ratio"),
            )
        try:
            sheaf_path = self.binaries.require("sheaf")["sheaf"]
            sheafd_path = self.binaries.require("sheafd")["sheafd"]
        except H.ToolUnavailable as exc:
            return self._status_for_exc(metric_id, exc, entry)

        control = self._control_repo(n_files)
        sheaf_repo = self._control_repo(n_files)
        cli: H.Cli | None = None
        daemon: H.Daemon | None = None
        mounted = False
        try:
            # control timing (no sheaf)
            _, t_control = H.timed(lambda: self._run_tool(tool, control.root))
            # sheaf timing: explicitly own the daemon. `up` talks to a running
            # daemon; we start/stop it ourselves so nothing is auto-spawned and
            # leaked after the temp tree is removed.
            cli = H.Cli(sheaf_path)
            cli.run("init", root=sheaf_repo.root)
            daemon = H.Daemon(
                Path(sheafd_path), sheaf_repo.root, log_path=sheaf_repo.log_path("ratio-daemon.log")
            )
            daemon.start()
            if sheaf_mount:
                if not self.fuse.available:
                    raise H.EnvironmentUnavailable("FUSE", self.fuse.reason)
                cli.run("up", root=sheaf_repo.root)
                mounted = True
            _, t_sheaf = H.timed(lambda: self._run_tool(tool, sheaf_repo.root))
            ratio = t_sheaf / t_control if t_control > 0 else float("inf")
            return H.CheckResult(
                name=metric_id,
                status=H.Status.OK,
                detail=f"sheaf {t_sheaf*1000:.1f}ms vs control {t_control*1000:.1f}ms",
                measured=ratio,
                extra={"t_sheaf_s": t_sheaf, "t_control_s": t_control, "n_files": n_files},
            )
        except H.HarnessError as exc:
            return self._status_for_exc(metric_id, exc, entry)
        except (OSError, subprocess.TimeoutExpired, subprocess.CalledProcessError) as exc:
            return H.CheckResult(name=metric_id, status=H.Status.FAIL,
                                 detail=f"tool error: {exc}", budget=entry.get("budget"),
                                 unit=entry.get("unit", "ratio"))
        finally:
            # always release the mount (best effort) before stop/cleanup
            if mounted and cli is not None:
                try:
                    cli.run("down", root=sheaf_repo.root, check=False)
                except (H.HarnessError, OSError, subprocess.TimeoutExpired):
                    pass
            if daemon is not None:
                daemon.stop()
            control.cleanup()
            sheaf_repo.cleanup()

    @staticmethod
    def _run_tool(tool: Callable[[Path], list[str]], repo: Path) -> None:
        cmd = tool(repo)
        # check=True: a tool that runs and fails raises CalledProcessError, which
        # the caller reports as FAIL (never as unavailable).
        subprocess.run(cmd, check=True, capture_output=True, timeout=600)

    # -- measurement: checkout capture latency ---------------------------
    def _make_checkout_fixture(self, repo: H.TempRepo, n: int) -> tuple[dict[str, str], list[str]]:
        """Create n files in partitioned subdirs; return (expected_touched, partitions).

        Each partition holds <= ``_CONTENT_PARTITION`` files so one bounded diff
        call per partition can verify its whole after-image set.
        """
        per = _CONTENT_PARTITION
        n_parts = max(1, (n + per - 1) // per)
        expected: dict[str, str] = {}
        for i in range(n):
            part = i // per
            rel = f"src/g{part:02d}/f{i:06d}.rs"
            content = "".join(f"fn item_{i}: i32 = {i};\n" for _ in range(5))
            target = repo.root / rel
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text(content)
            expected[rel] = content + "\n// touched\n"
        partitions = [f"src/g{p:02d}" for p in range(n_parts)]
        return expected, partitions

    def measure_checkout_latency(self) -> H.CheckResult:
        name = "checkout_capture_latency"
        n = self.scale["checkout_files"]
        entry = self.budget_entry(name) or {}
        try:
            git = H.find_tool("git")
            sheafd = self.binaries.require("sheafd")["sheafd"]
            cli = H.Cli(self.binaries.require("sheaf")["sheaf"])
        except H.ToolUnavailable as exc:
            return self._status_for_exc(name, exc, entry)

        repo = H.TempRepo(git=True, prefix="sheaf-perf-checkout-")
        daemon: H.Daemon | None = None
        try:
            expected, partitions = self._make_checkout_fixture(repo, n)
            # Git history is built BEFORE init/daemon so the live WAL (excluded
            # via .git/info/exclude) is never committed or checked out as files.
            subprocess.run([git, "-C", str(repo.root), "add", "-A"], check=True, capture_output=True)
            subprocess.run([git, "-C", str(repo.root), "commit", "-qm", "base"], check=True, capture_output=True)
            default_branch = subprocess.run(
                [git, "-C", str(repo.root), "rev-parse", "--abbrev-ref", "HEAD"],
                check=True, capture_output=True, text=True,
            ).stdout.strip()
            subprocess.run([git, "-C", str(repo.root), "checkout", "-qb", "perf"], check=True, capture_output=True)
            for rel in expected:
                p = repo.root / rel
                p.write_text(p.read_text() + "\n// touched\n")
            subprocess.run([git, "-C", str(repo.root), "commit", "-aqm", "touch"], check=True, capture_output=True)
            subprocess.run([git, "-C", str(repo.root), "checkout", default_branch], check=True, capture_output=True)

            cli.run("init", root=repo.root)
            daemon = H.Daemon(Path(sheafd), repo.root, log_path=repo.log_path("checkout-daemon.log"))
            daemon.start()
            if not self._wait_settled(daemon, n, timeout=30):
                return H.CheckResult(name=name, status=H.Status.FAIL,
                                     detail="base state did not settle (watching/pending/uncertain) before checkout",
                                     budget=entry.get("budget"), unit=entry.get("unit", "s"))

            # t_git_exit = the moment Git returns; latency is measured from there
            # until the daemon has captured EVERY file's exact final image.
            subprocess.run([git, "-C", str(repo.root), "checkout", "perf"], check=True, capture_output=True)
            t_git_exit = time.monotonic()
            complete = self._wait_content_complete(daemon, expected, timeout=30, partitions=partitions)
            latency = time.monotonic() - t_git_exit
            if not complete:
                return H.CheckResult(name=name, status=H.Status.FAIL,
                                     detail=f"capture of {n} files did not reach exact final images within timeout",
                                     budget=entry.get("budget"), unit=entry.get("unit", "s"))
            return H.CheckResult(
                name=name,
                status=H.Status.OK,
                detail=f"capture-complete {latency:.2f}s after git exit; {n} files content-verified",
                measured=latency,
                extra={"n_files": n, "content_verified": True},
            )
        except H.HarnessError as exc:
            return self._status_for_exc(name, exc, entry)
        except (OSError, subprocess.TimeoutExpired, subprocess.CalledProcessError) as exc:
            return H.CheckResult(name=name, status=H.Status.FAIL,
                                 detail=f"git/daemon error: {exc}", budget=entry.get("budget"),
                                 unit=entry.get("unit", "s"))
        finally:
            if daemon is not None:
                daemon.stop()
            repo.cleanup()

    # -- measurement: Chapter undo across n files ------------------------
    def measure_undo(self) -> H.CheckResult:
        name = "undo_300_files"
        n = self.scale["undo_files"]
        entry = self.budget_entry(name) or {}
        try:
            sheafd = self.binaries.require("sheafd")["sheafd"]
            cli = H.Cli(self.binaries.require("sheaf")["sheaf"])
        except H.ToolUnavailable as exc:
            return self._status_for_exc(name, exc, entry)
        repo = H.TempRepo(prefix="sheaf-perf-undo-")
        daemon: H.Daemon | None = None
        try:
            # Base files captured BEFORE the chapter; modified images after it.
            (repo.root / "src").mkdir(parents=True, exist_ok=True)
            expected_base: dict[str, str] = {}
            expected_modified: dict[str, str] = {}
            for i in range(n):
                rel = f"src/file_{i:06d}.txt"
                base = f"base line {i}\n" * 3
                (repo.root / rel).write_text(base)
                expected_base[rel] = base
                expected_modified[rel] = f"modified line {i}\n" * 3
            cli.run("init", root=repo.root)
            daemon = H.Daemon(Path(sheafd), repo.root, log_path=repo.log_path("undo-daemon.log"))
            daemon.start()
            if not self._wait_settled(daemon, n, timeout=30):
                return H.CheckResult(name=name, status=H.Status.FAIL,
                                     detail="base files did not settle before the chapter boundary",
                                     budget=entry.get("budget"), unit=entry.get("unit", "s"))
            # Stamp the Chapter boundary (scope all) BEFORE the edits. TierW
            # cannot attribute processes, so the Chapter is the undo target.
            daemon.call("chapter", {"label": "benchmark-before-edit"})
            for rel, content in expected_modified.items():
                (repo.root / rel).write_text(content)
            if not self._wait_content_complete(daemon, expected_modified, timeout=30):
                return H.CheckResult(name=name, status=H.Status.FAIL,
                                     detail="modified images were not captured before the undo",
                                     budget=entry.get("budget"), unit=entry.get("unit", "s"))
            # Time the real Chapter undo (force), then verify ALL n restored.
            t0 = time.monotonic()
            daemon.call("undo", {"chapter": "benchmark-before-edit", "force": True})
            elapsed = time.monotonic() - t0
            restored = self._wait_content_complete(daemon, expected_base, timeout=10)
            if not restored:
                return H.CheckResult(name=name, status=H.Status.FAIL,
                                     detail=f"chapter undo did not restore all {n} original projections (partial/noop)",
                                     measured=elapsed, budget=entry.get("budget"),
                                     unit=entry.get("unit", "s"))
            return H.CheckResult(
                name=name,
                status=H.Status.OK,
                detail=f"chapter undo of {n} files took {elapsed:.2f}s; all {n} original projections verified",
                measured=elapsed,
                extra={"n_files": n, "restored_verified": True},
            )
        except H.HarnessError as exc:
            return self._status_for_exc(name, exc, entry)
        except (OSError, subprocess.TimeoutExpired) as exc:
            return H.CheckResult(name=name, status=H.Status.FAIL,
                                 detail=f"undo error: {exc}", budget=entry.get("budget"),
                                 unit=entry.get("unit", "s"))
        finally:
            if daemon is not None:
                daemon.stop()
            repo.cleanup()

    # -- measurement: daemon RSS idle ------------------------------------
    def measure_rss(self) -> H.CheckResult:
        name = "daemon_rss_idle"
        n = self.scale["rss_files"]
        entry = self.budget_entry(name) or {}
        try:
            sheafd = self.binaries.require("sheafd")["sheafd"]
            cli = H.Cli(self.binaries.require("sheaf")["sheaf"])
        except H.ToolUnavailable as exc:
            return self._status_for_exc(name, exc, entry)
        repo = H.TempRepo(prefix="sheaf-perf-rss-")
        daemon: H.Daemon | None = None
        try:
            # Populate BEFORE init so the import really tracks all n files.
            H.populate_repo(repo.root, n, subdir="src", lines_per_file=5)
            cli.run("init", root=repo.root)
            daemon = H.Daemon(Path(sheafd), repo.root, log_path=repo.log_path("rss-daemon.log"))
            daemon.start()
            if not self._wait_settled(daemon, n, timeout=60):
                return H.CheckResult(name=name, status=H.Status.FAIL,
                                     detail=f"daemon did not settle tracking {n} files before RSS measurement",
                                     budget=entry.get("budget"), unit=entry.get("unit", "MB"))
            time.sleep(0.5)  # let it idle; the settle gate above is the real proof
            rss_kb = H.read_rss_kb(daemon.pid) if daemon.pid else None
            if rss_kb is None:
                return H.CheckResult(name=name, status=H.Status.FAIL,
                                     detail="could not read daemon RSS from /proc")
            rss_mb = rss_kb / 1024.0
            return H.CheckResult(
                name=name,
                status=H.Status.OK,
                detail=f"daemon RSS {rss_mb:.1f} MB idle with {n} tracked files (settled: watching, no pending/uncertain)",
                measured=rss_mb,
                extra={"n_files": n, "rss_kb": rss_kb},
            )
        except H.HarnessError as exc:
            return self._status_for_exc(name, exc, entry)
        except (OSError, subprocess.TimeoutExpired) as exc:
            return H.CheckResult(name=name, status=H.Status.FAIL,
                                 detail=f"rss error: {exc}", budget=entry.get("budget"),
                                 unit=entry.get("unit", "MB"))
        finally:
            if daemon is not None:
                daemon.stop()
            repo.cleanup()

    # -- measurement: store growth snapshot (report only) ----------------
    def measure_store_growth(self) -> H.CheckResult:
        name = "store_growth_8h"
        entry = self.budget_entry(name) or {}
        try:
            cli = H.Cli(self.binaries.require("sheaf")["sheaf"])
        except H.ToolUnavailable as exc:
            return self._status_for_exc(name, exc, entry)
        repo = H.TempRepo(prefix="sheaf-perf-growth-")
        try:
            n = min(self.scale["undo_files"], 300)
            # Populate BEFORE init so the snapshot reflects a real import, not
            # an empty store written after init.
            H.populate_repo(repo.root, n, subdir="src")
            cli.run("init", root=repo.root)
            size = _dir_size_bytes(repo.sheaf_dir)
            return H.CheckResult(
                name=name,
                status=H.Status.OK,
                detail=(
                    f".sheaf snapshot {size/1024/1024:.2f} MB after importing {n} files; "
                    f"small import snapshot, NOT an 8 h measurement (report-only, no budget)"
                ),
                measured=size / 1024 / 1024,
                budget=entry.get("budget"),
                extra={"report_only": True, "n_files": n, "note": entry.get("note", "")},
            )
        except H.HarnessError as exc:
            return self._status_for_exc(name, exc, entry)
        except (OSError, subprocess.TimeoutExpired) as exc:
            return H.CheckResult(name=name, status=H.Status.FAIL, detail=f"store growth error: {exc}")
        finally:
            repo.cleanup()

    # -- measurement: micro (criterion) ----------------------------------
    def measure_micro(self, metric_id: str) -> H.CheckResult:
        entry = self.budget_entry(metric_id) or {}
        criterion = entry.get("criterion")
        if not criterion or ":" not in str(criterion):
            return H.CheckResult(
                name=metric_id,
                status=H.Status.UNAVAILABLE,
                detail="no criterion benchmark exists for this metric yet (aspirational)",
                budget=entry.get("budget"),
                unit=entry.get("unit", "ms"),
            )
        bench, target = str(criterion).split(":", 1)
        function_name = target.split("/")[-1]
        try:
            cargo = H.find_tool("cargo")
        except H.ToolUnavailable as exc:
            return self._status_for_exc(metric_id, exc, entry)
        quick = _criterion_scale_args(self.opts.scale)
        # Exact criterion target filter: run ONLY this benchmark function, never
        # the whole bench suite once per metric.
        cmd = [cargo, "bench", "-p", "sheaf-core", "--bench", bench, "--", function_name, *quick]
        try:
            proc = subprocess.run(cmd, capture_output=True, text=True, timeout=1800)
        except subprocess.TimeoutExpired:
            return H.CheckResult(name=metric_id, status=H.Status.FAIL,
                                 detail="criterion bench timed out", budget=entry.get("budget"),
                                 unit=entry.get("unit", "ms"))
        if proc.returncode != 0:
            return H.CheckResult(name=metric_id, status=H.Status.FAIL,
                                 detail=f"criterion bench exited {proc.returncode}: {proc.stderr.strip()[:200]}",
                                 budget=entry.get("budget"), unit=entry.get("unit", "ms"))
        ms, raw = _parse_criterion_ms(proc.stdout + proc.stderr, function_name)
        if ms is None:
            return H.CheckResult(name=metric_id, status=H.Status.FAIL,
                                 detail=f"could not parse criterion time for {function_name!r}",
                                 budget=entry.get("budget"), unit=entry.get("unit", "ms"))
        return H.CheckResult(
            name=metric_id,
            status=H.Status.OK,
            detail=f"criterion {function_name}: {ms:.3f} ms",
            measured=ms,
            extra={"criterion": criterion, "raw_interval_ms": raw},
        )

    # -- measurement: build ratios (opt-in, need workspace) --------------
    def measure_build_ratio(self, metric_id: str) -> H.CheckResult:
        entry = self.budget_entry(metric_id) or {}
        if metric_id == "rust_analyzer_index_ratio":
            return self._rust_analyzer_ratio(metric_id, entry)
        workspace = os.environ.get("SHEAF_BENCH_WORKSPACE")
        if not workspace or not Path(workspace).is_dir():
            return H.CheckResult(
                name=metric_id,
                status=H.Status.UNAVAILABLE,
                detail=(
                    "cargo-build ratio needs a mid-size workspace; set SHEAF_BENCH_WORKSPACE. "
                    "Refusing to compile an ad-hoc fixture (noisy) or the dev tree (U1)."
                ),
                budget=entry.get("budget"),
                unit=entry.get("unit", "ratio"),
            )
        if not self.fuse.available:
            return H.CheckResult(
                name=metric_id,
                status=H.Status.ENVIRONMENT_UNAVAILABLE,
                detail=f"Tier F build ratio requires a FUSE mount: {self.fuse.reason}",
                budget=entry.get("budget"),
                unit=entry.get("unit", "ratio"),
            )
        return self._cargo_build_ratio(metric_id, Path(workspace), entry)

    def _rust_analyzer_ratio(self, metric_id: str, entry: dict[str, Any]) -> H.CheckResult:
        # rust-analyzer HAS a real indexing entrypoint: `analysis-stats`. Default
        # to it against a valid Cargo workspace; keep an operator override only
        # as a real command on a valid workspace. Never claim the tool lacks one.
        ra_cmd_env = entry.get("criterion_env", "SHEAF_RA_INDEX_CMD")
        operator_cmd = os.environ.get(ra_cmd_env)
        workspace = os.environ.get("SHEAF_BENCH_WORKSPACE")
        ws_path = Path(workspace) if workspace else None
        valid_ws = ws_path is not None and ws_path.is_dir() and (ws_path / "Cargo.toml").is_file()
        if operator_cmd:
            if not valid_ws:
                return H.CheckResult(
                    name=metric_id, status=H.Status.UNAVAILABLE,
                    detail=(f"operator rust-analyzer command ({ra_cmd_env}) requires "
                            f"SHEAF_BENCH_WORKSPACE pointing at a valid Cargo workspace"),
                    budget=entry.get("budget"), unit=entry.get("unit", "ratio"))
            cmd = shlex.split(operator_cmd)
        else:
            ra = shutil.which("rust-analyzer")
            if not ra:
                return H.CheckResult(
                    name=metric_id, status=H.Status.UNAVAILABLE,
                    detail=("rust-analyzer not on PATH; it provides a real `analysis-stats` "
                            "indexing CLI — install it or set the operator command env (never fabricated)"),
                    budget=entry.get("budget"), unit=entry.get("unit", "ratio"))
            if not valid_ws:
                return H.CheckResult(
                    name=metric_id, status=H.Status.UNAVAILABLE,
                    detail="rust-analyzer index ratio needs SHEAF_BENCH_WORKSPACE at a valid Cargo workspace",
                    budget=entry.get("budget"), unit=entry.get("unit", "ratio"))
            cmd = [ra, "analysis-stats", "."]
        if not self.fuse.available:
            return H.CheckResult(
                name=metric_id, status=H.Status.ENVIRONMENT_UNAVAILABLE,
                detail=f"Tier F index ratio requires a FUSE mount: {self.fuse.reason}",
                budget=entry.get("budget"), unit=entry.get("unit", "ratio"))
        try:
            sheaf_path = self.binaries.require("sheaf")["sheaf"]
            sheafd_path = self.binaries.require("sheafd")["sheafd"]
        except H.ToolUnavailable as exc:
            return self._status_for_exc(metric_id, exc, entry)

        assert ws_path is not None
        control = H.TempRepo(prefix="sheaf-perf-ra-control-")
        sheaf = H.TempRepo(prefix="sheaf-perf-ra-sheaf-")
        cli: H.Cli | None = None
        daemon: H.Daemon | None = None
        mounted = False
        try:
            _copy_workspace(ws_path, control.root / "ws")
            _copy_workspace(ws_path, sheaf.root / "ws")
            cli = H.Cli(sheaf_path)
            cli.run("init", root=sheaf.root)
            daemon = H.Daemon(Path(sheafd_path), sheaf.root, log_path=sheaf.log_path("ra-daemon.log"))
            daemon.start()
            cli.run("up", root=sheaf.root)
            mounted = True
            _, t_control = H.timed(lambda: subprocess.run(
                cmd, cwd=str(control.root / "ws"), check=True, capture_output=True, timeout=1800))
            _, t_sheaf = H.timed(lambda: subprocess.run(
                cmd, cwd=str(sheaf.root / "ws"), check=True, capture_output=True, timeout=1800))
            ratio = t_sheaf / t_control if t_control > 0 else float("inf")
            return H.CheckResult(
                name=metric_id, status=H.Status.OK,
                detail=f"rust-analyzer index sheaf {t_sheaf:.2f}s vs control {t_control:.2f}s",
                measured=ratio,
                extra={"t_sheaf_s": t_sheaf, "t_control_s": t_control},
            )
        except H.HarnessError as exc:
            return self._status_for_exc(metric_id, exc, entry)
        except (OSError, subprocess.TimeoutExpired, subprocess.CalledProcessError) as exc:
            return H.CheckResult(name=metric_id, status=H.Status.FAIL,
                                 detail=f"rust-analyzer error: {exc}", budget=entry.get("budget"),
                                 unit=entry.get("unit", "ratio"))
        finally:
            if mounted and cli is not None:
                try:
                    cli.run("down", root=sheaf.root, check=False)
                except (H.HarnessError, OSError, subprocess.TimeoutExpired):
                    pass
            if daemon is not None:
                daemon.stop()
            control.cleanup()
            sheaf.cleanup()

    def _cargo_build_ratio(self, metric_id: str, workspace: Path, entry: dict[str, Any]) -> H.CheckResult:
        incremental = "incremental" in metric_id
        clean = "clean" in metric_id
        try:
            cargo = H.find_tool("cargo")
            sheaf_path = self.binaries.require("sheaf")["sheaf"]
            sheafd_path = self.binaries.require("sheafd")["sheafd"]
        except H.ToolUnavailable as exc:
            return self._status_for_exc(metric_id, exc, entry)
        if not (workspace / "Cargo.toml").is_file():
            return H.CheckResult(
                name=metric_id, status=H.Status.UNAVAILABLE,
                detail=f"SHEAF_BENCH_WORKSPACE has no Cargo.toml (not a valid workspace): {workspace}",
                budget=entry.get("budget"), unit=entry.get("unit", "ratio"))

        # TWO independent temp copies (control + sheaf); the supplied workspace
        # is never modified. Explicit CARGO_TARGET_DIR inside each copy so cargo
        # clean/build never touch the host's (or the input's) binaries.
        control = H.TempRepo(prefix="sheaf-perf-build-control-")
        sheaf = H.TempRepo(prefix="sheaf-perf-build-sheaf-")
        cli: H.Cli | None = None
        daemon: H.Daemon | None = None
        mounted = False
        try:
            _copy_workspace(workspace, control.root / "ws")
            _copy_workspace(workspace, sheaf.root / "ws")
            env_control = {**os.environ, "CARGO_TARGET_DIR": str(control.root / "ws" / "target")}
            env_sheaf = {**os.environ, "CARGO_TARGET_DIR": str(sheaf.root / "ws" / "target")}

            change_rel: str | None = None
            if incremental:
                # Identify the default-member source ONCE (cargo metadata, outside
                # timing) so the SAME single change lands on the SAME target in
                # both copies. Refuse an empty no-change build if it is unknown.
                change_rel = _default_member_source(cargo, control.root / "ws")
                if change_rel is None:
                    return H.CheckResult(
                        name=metric_id, status=H.Status.UNAVAILABLE,
                        detail=("could not identify a default-member source file via cargo metadata; "
                                "refusing an empty no-change incremental build"),
                        budget=entry.get("budget"), unit=entry.get("unit", "ratio"))

            # Stage/fetch dependencies outside the timing, fairly for both copies.
            self._bounded_run(cargo, ["fetch"], control.root / "ws", env_control)
            self._bounded_run(cargo, ["fetch"], sheaf.root / "ws", env_sheaf)

            cli = H.Cli(sheaf_path)
            cli.run("init", root=sheaf.root)
            daemon = H.Daemon(Path(sheafd_path), sheaf.root, log_path=sheaf.log_path("build-daemon.log"))
            daemon.start()
            cli.run("up", root=sheaf.root)
            mounted = True

            if clean:
                self._bounded_run(cargo, ["clean"], control.root / "ws", env_control)
                self._bounded_run(cargo, ["clean"], sheaf.root / "ws", env_sheaf)
                _, t_control = H.timed(lambda: self._bounded_run(cargo, ["build"], control.root / "ws", env_control))
                _, t_sheaf = H.timed(lambda: self._bounded_run(cargo, ["build"], sheaf.root / "ws", env_sheaf))
            else:
                # Warm both equivalently first (untimed), then apply the SAME
                # single source change to the SAME target, then time the real
                # incremental builds (no empty no-change builds).
                self._bounded_run(cargo, ["build"], control.root / "ws", env_control)
                self._bounded_run(cargo, ["build"], sheaf.root / "ws", env_sheaf)
                assert change_rel is not None
                _apply_source_change(control.root / "ws" / change_rel)
                _apply_source_change(sheaf.root / "ws" / change_rel)
                _, t_control = H.timed(lambda: self._bounded_run(cargo, ["build"], control.root / "ws", env_control))
                _, t_sheaf = H.timed(lambda: self._bounded_run(cargo, ["build"], sheaf.root / "ws", env_sheaf))

            ratio = t_sheaf / t_control if t_control > 0 else float("inf")
            kind = "clean" if clean else "incremental"
            return H.CheckResult(
                name=metric_id, status=H.Status.OK,
                detail=f"cargo build ({kind}) sheaf {t_sheaf:.2f}s vs control {t_control:.2f}s",
                measured=ratio,
                extra={"t_sheaf_s": t_sheaf, "t_control_s": t_control, "kind": kind},
            )
        except H.HarnessError as exc:
            return self._status_for_exc(metric_id, exc, entry)
        except (OSError, subprocess.TimeoutExpired, subprocess.CalledProcessError) as exc:
            return H.CheckResult(name=metric_id, status=H.Status.FAIL,
                                 detail=f"cargo error: {exc}", budget=entry.get("budget"),
                                 unit=entry.get("unit", "ratio"))
        finally:
            if mounted and cli is not None:
                try:
                    cli.run("down", root=sheaf.root, check=False)
                except (H.HarnessError, OSError, subprocess.TimeoutExpired):
                    pass
            if daemon is not None:
                daemon.stop()
            control.cleanup()
            sheaf.cleanup()

    def _bounded_run(self, cmd: list[str], cwd: Path, env: dict[str, str], timeout: float = 1800):
        return subprocess.run(cmd, cwd=str(cwd), env=env, check=True, capture_output=True, timeout=timeout)

    # -- run selection ---------------------------------------------------
    def run(self) -> int:
        groups = self._selected_groups()
        no_compile = bool(os.environ.get("SHEAF_NO_COMPILE"))
        if no_compile and ("micro" in groups or "build" in groups):
            self.add(
                H.CheckResult(
                    name="compile_guard",
                    status=H.Status.UNAVAILABLE,
                    detail="SHEAF_NO_COMPILE is set; the compiling micro/build tiers are skipped",
                )
            )
        for metric_id, (_section, entry) in sorted(self.budgets.items()):
            if not self._metric_selected(metric_id, _section, groups):
                continue
            # Actually skip the compiling tiers, not just annotate them.
            if no_compile and (_section == "micro" or metric_id in _COMPILE_METRICS):
                continue
            try:
                result = self._dispatch(metric_id, _section)
            except H.HarnessError as exc:
                # A missing tool/environment is unavailable; anything that ran
                # and failed is FAIL. Never an uncaught traceback.
                result = self._status_for_exc(metric_id, exc, entry)
            self.add(self.finalize(result))
        return _exit_code(self.results)

    def _selected_groups(self) -> set[str]:
        if self.opts.group == "all":
            base = {"smoke", "fuse", "micro", "build"}
        elif self.opts.group == "smoke":
            base = {"smoke"}
        else:
            base = {self.opts.group}
        groups = set(base)
        if self.opts.micro:
            groups.add("micro")
        if self.opts.build:
            groups.add("build")
        return groups

    def _metric_selected(self, metric_id: str, section: str, groups: set[str]) -> bool:
        if section == "micro":
            return "micro" in groups
        if metric_id in ("git_status_ratio", "rg_ratio"):
            return "fuse" in groups
        if metric_id in _COMPILE_METRICS:
            return "build" in groups
        return "smoke" in groups

    def _dispatch(self, metric_id: str, section: str) -> H.CheckResult:
        if section == "micro":
            return self.measure_micro(metric_id)
        if metric_id == "git_status_ratio":
            git = H.find_tool("git")
            return self.measure_tool_ratio(
                metric_id,
                lambda repo: [git, "-C", str(repo), "status", "--porcelain"],
                self.scale["git_status_files"],
                requires_fuse=True,
                sheaf_mount=True,
            )
        if metric_id == "rg_ratio":
            rg = H.find_tool("rg")
            return self.measure_tool_ratio(
                metric_id,
                lambda repo: [rg, "--count", "--fixed-strings", "fn item_", str(repo / "src")],
                self.scale["rg_files"],
                requires_fuse=True,
                sheaf_mount=True,
            )
        if metric_id in _COMPILE_METRICS:
            return self.measure_build_ratio(metric_id)
        if metric_id == "checkout_capture_latency":
            return self.measure_checkout_latency()
        if metric_id == "undo_300_files":
            return self.measure_undo()
        if metric_id == "daemon_rss_idle":
            return self.measure_rss()
        if metric_id == "store_growth_8h":
            return self.measure_store_growth()
        return H.CheckResult(
            name=metric_id,
            status=H.Status.FAIL,
            detail=f"no measurement runner registered for {metric_id} (programming error)",
        )

    # -- --update --------------------------------------------------------
    def apply_update(self) -> None:
        """Tighten budgets from this run's measurements. Widen only with --allow-widen.

        Writes atomically to the caller-selected ``--budgets`` path (default: the
        repository file), so a test or operator can redirect it at a temp file and
        the repository fixture is never rewritten implicitly.
        """
        measurements: dict[str, float | None] = {}
        for result in self.results:
            if result.name not in self.budgets:
                continue
            if result.status == H.Status.OK and result.measured is not None:
                measurements[result.name] = result.measured
            else:
                measurements[result.name] = None  # failed/unavailable: never tighten
        now = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        _data, tightened, widened, refused = update_budgets(
            self.budget_data, measurements, self.margin, self.opts.allow_widen
        )
        flat = flat_budgets(self.budget_data)
        for mid, value in measurements.items():
            found = flat.get(mid)
            if found is not None:
                found[1]["last_measurement"] = {
                    "value": value,
                    "scale": self.opts.scale,
                    "timestamp_utc": now,
                }
        self.budget_data.setdefault("policy", {})["last_updated"] = now
        write_budgets_atomic(self.budget_data, Path(self.opts.budgets))
        print(
            f"--update ({self.opts.budgets}): tightened {len(tightened)}: "
            f"{', '.join(tightened) or 'none'}"
        )
        if widened:
            print(f"--update: widened (--allow-widen): {', '.join(widened)}")
        else:
            print("--update: no widening (--allow-widen not set)")
        if refused:
            print(
                f"--update: skipped (unavailable/failed/widen-blocked/unknown): "
                f"{', '.join(refused)}"
            )


# --------------------------------------------------------------------------
# Helpers.
# --------------------------------------------------------------------------


def _dir_size_bytes(path: Path) -> int:
    total = 0
    for p in path.rglob("*"):
        try:
            if p.is_file():
                total += p.stat().st_size
        except OSError:
            continue
    return total


def _copy_workspace(src: Path, dst: Path) -> None:
    """Copy a benchmark workspace to *dst*, excluding build/credential state.

    Keeps all source metadata (Cargo.toml, Cargo.lock, src/, ...). The supplied
    workspace is only ever read, so it is preserved byte-for-byte.
    """
    shutil.copytree(src, dst, ignore=shutil.ignore_patterns(*_WORKSPACE_EXCLUDE), symlinks=True)


def _default_member_source(cargo: str, workspace: Path) -> str | None:
    """Relative path of the default member's first source file (cargo metadata).

    Returns ``None`` when it cannot be identified, so the caller refuses an
    empty no-change incremental build instead of inventing a workload.
    """
    try:
        proc = subprocess.run(
            [cargo, "metadata", "--no-deps", "--format-version", "1",
             "--manifest-path", str(workspace / "Cargo.toml")],
            capture_output=True, text=True, timeout=300, check=True,
        )
        meta = json.loads(proc.stdout)
    except (OSError, subprocess.SubprocessError, json.JSONDecodeError):
        return None
    default_ids = meta.get("workspace_default_members") or meta.get("workspace_members") or []
    if not default_ids:
        return None
    default_id = default_ids[0]
    for pkg in meta.get("packages", []):
        if pkg.get("id") != default_id:
            continue
        for target in pkg.get("targets", []):
            src = target.get("src_path")
            if src:
                try:
                    return str(Path(src).relative_to(workspace))
                except ValueError:
                    return src
        return None
    return None


def _apply_source_change(path: Path) -> None:
    """Append one comment line: a real (non-empty) change that forces a rebuild."""
    with open(path, "a", encoding="utf-8") as fh:
        fh.write("\n// sheaf-perf incremental probe\n")


def _criterion_scale_args(scale: str) -> list[str]:
    if scale == "quick":
        return ["--measurement-time", "2", "--warm-up-time", "1", "--sample-size", "10"]
    if scale == "standard":
        return ["--measurement-time", "5", "--warm-up-time", "2", "--sample-size", "30"]
    return []  # full: criterion defaults


_TIME_RE = re.compile(
    r"time:\s*\[\s*([\d.]+)\s*(ns|µs|us|ms|s)\s+([\d.]+)\s*(ns|µs|us|ms|s)\s+([\d.]+)\s*(ns|µs|us|ms|s)"
)


def _parse_criterion_ms(text: str, function_name: str) -> tuple[float | None, list[float] | None]:
    """Parse a criterion ``time: [a u b v c u]`` line for *function_name*.

    Returns the middle value (criterion's point estimate) converted to ms, plus
    the raw interval in ms. Returns ``(None, None)`` when not found.
    """
    lines = text.splitlines()
    for i, line in enumerate(lines):
        if function_name not in line:
            continue
        for j in range(i, min(i + 20, len(lines))):
            m = _TIME_RE.search(lines[j])
            if m:
                vals = []
                for k in range(3):
                    value = float(m.group(1 + k * 2))
                    unit = m.group(2 + k * 2)
                    vals.append(value * UNIT_TO_MS[unit])
                return vals[1], vals
    return None, None


def _exit_code(results: list[H.CheckResult]) -> int:
    if any(r.status == H.Status.FAIL for r in results):
        return H.EXIT_FAIL
    if any(r.status in (H.Status.UNAVAILABLE, H.Status.ENVIRONMENT_UNAVAILABLE) for r in results):
        return H.EXIT_UNAVAILABLE
    return H.EXIT_OK


# --------------------------------------------------------------------------
# CLI.
# --------------------------------------------------------------------------


def build_parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(
        prog="perf_gate",
        description="Measure Sheaf v2 §10.3 budgets against the real backend; ratchet budgets.",
    )
    ap.add_argument("--sheaf", help="explicit path to the sheaf binary")
    ap.add_argument("--sheafd", help="explicit path to the sheafd binary")
    ap.add_argument("--prefix", help="staged install prefix (contains bin/)")
    ap.add_argument("--profile", default="release", choices=["release", "debug"])
    ap.add_argument(
        "--scale",
        default="quick",
        choices=["quick", "standard", "full"],
        help="fixture scale; 'full' is the §10.3 CI scale (explicit, not for the host)",
    )
    ap.add_argument(
        "--acknowledge-full-scale",
        action="store_true",
        help="required to run --scale full (intended for CI runners, not the control-plane host)",
    )
    ap.add_argument(
        "--group",
        default="smoke",
        choices=["smoke", "fuse", "micro", "build", "all"],
        help="metric tier to run (default smoke: fast, no compilation)",
    )
    ap.add_argument("--micro", action="store_true", help="also run the micro (criterion) tier")
    ap.add_argument("--build", action="store_true", help="also run the build-ratio tier")
    ap.add_argument("--settle-ms", type=int, default=75)
    ap.add_argument("--margin", type=float, default=0.05, help="headroom applied by --update")
    ap.add_argument("--summary-only", action="store_true", help="print the summary table only")
    ap.add_argument("--json-out", help="write full JSON results to this path")
    ap.add_argument("--strict", action="store_true", help="fail on aspirational overruns too")
    ap.add_argument(
        "--update", action="store_true", help="tighten budgets from this run (widen only with --allow-widen)"
    )
    ap.add_argument("--allow-widen", action="store_true", help="permit --update to raise a budget")
    ap.add_argument(
        "--budgets",
        default=str(BUDGETS_FILE),
        help="budget file to read and (with --update) write; point tests at a temp "
        "file so repository fixtures are never rewritten implicitly",
    )
    return ap


def main(argv: list[str] | None = None) -> int:
    opts = build_parser().parse_args(argv)
    if opts.scale == "full" and not opts.acknowledge_full_scale:
        print(
            "error: --scale full is the §10.3 CI scale and must be explicit; "
            "pass --acknowledge-full-scale (intended for CI runners, not the control-plane host)",
            file=sys.stderr,
        )
        return H.EXIT_USAGE

    gate = PerfGate(opts)
    code = gate.run()

    if opts.update:
        gate.apply_update()

    if opts.strict:
        # promote aspirational overruns to failures
        for r in gate.results:
            if r.extra.get("exceeded") and r.status == H.Status.OK:
                r.status = H.Status.FAIL
        code = _exit_code(gate.results)

    meta = {
        "scale": opts.scale,
        "group": opts.group,
        "binaries": gate.binaries.identity(),
        "fuse": {"available": gate.fuse.available, "reason": gate.fuse.reason},
        "host": H.kernel_and_arch(),
        "timestamp_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
    }
    if opts.json_out:
        H.report_json(gate.results, meta, Path(opts.json_out))
    if opts.summary_only or not opts.json_out:
        print(H.report_summary(gate.results))
    print(f"\nperf gate -> exit {code}")
    return code


if __name__ == "__main__":
    raise SystemExit(main())