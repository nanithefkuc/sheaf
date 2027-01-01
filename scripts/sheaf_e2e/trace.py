"""End-to-end trace driver for Sheaf v2 Phase 1.5 / Phase 2.

Drives the staged ``sheaf`` / ``sheafd`` binaries over isolated temp repos,
exercising the §4.5 save-pattern corpus, crash recovery, the watchdog, and the
optional FUSE mount. Every check is a real observation against the real backend:

* Save patterns let the setup settle/capture BEFORE the ops, record a baseline
  Lsn, and then verify only post-baseline outcomes — the consumer's final bytes
  on disk plus the daemon's projected diff — not loose "path/kind exists
  somewhere in history" matching. Litter (probes, lock/autosave, temp/backup
  files) must produce NO FileId/Sheet.
* With ``--fuse`` the FULL corpus runs through a real ``fuse.sheaf`` mount
  (verified via mountinfo + daemon backend status), not watcher patterns plus a
  trivial mount probe.
* The crash phase requires a healthy ``doctor`` (clean boolean AND no problems)
  AND exact history containing the captured pre-crash bytes.
* The watchdog phase kills the ACTUAL daemon once and measures the real
  lazy-unmount (<= 1 s, polled from mountinfo only — no dead-root IO), then
  verifies the restarted watcher daemon is healthy and the bytes survived.
  Cleanup stops only processes matched by exact ``--root`` + start identity.

A missing binary/tool is reported *unavailable*; a scenario that runs and fails
is a FAIL. Nothing here fabricates success.
"""

from __future__ import annotations

import argparse
import json
import os
import signal
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import Any

if __package__ in (None, ""):  # allow `python3 scripts/sheaf_e2e/trace.py`
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from sheaf_e2e import harness as H  # type: ignore
    from sheaf_e2e import synthetic as S  # type: ignore
else:
    from . import harness as H
    from . import synthetic as S

RECORDED_DIR = Path(__file__).resolve().parents[1] / "fixtures" / "recorded"


# --------------------------------------------------------------------------
# Filesystem op executors (the deterministic synthetic ops, made real).
# --------------------------------------------------------------------------


def _write(path: Path, content: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content)


def exec_op(root: Path, op: dict[str, Any]) -> None:
    """Perform one synthetic op against *root* (paths are repo-relative)."""
    kind = op["op"]
    p = root / op["path"] if "path" in op else None

    if kind == "write_file":
        _write(p, op["content"])  # type: ignore[arg-type]
    elif kind == "truncate_write":
        # open(O_TRUNC) -> write -> close, the §4.5 #1 in-place pattern.
        p.parent.mkdir(parents=True, exist_ok=True)
        with open(p, "w", encoding="utf-8") as fh:  # 'w' == O_TRUNC|O_CREAT|O_WRONLY
            fh.write(op["content"])
    elif kind == "temp_rename":
        tmp = root / op["tmp"]
        _write(tmp, op["content"])
        os.replace(tmp, p)  # atomic rename(tmp, dst)
    elif kind == "backup_rename":
        backup = root / op["backup"]
        if p.exists():
            os.replace(p, backup)  # rename(dst, dst~)
        _write(p, op["content"])   # create dst
    elif kind == "probe":
        _write(p, "")
        p.unlink()                 # create/unlink a probe file
    elif kind == "lock_file":
        _write(p, "")              # emacs .#lock side file
    elif kind == "autosave":
        _write(p, op["content"])   # emacs #f# autosave
    elif kind == "delete_recreate":
        if p.exists():
            p.unlink()
        _write(p, op["content"])
    elif kind == "rename_new":
        src = root / op["from"]
        dst = root / op["to"]
        dst.parent.mkdir(parents=True, exist_ok=True)
        os.replace(src, dst)
    elif kind == "rename_overwrite":
        src = root / op["from"]
        dst = root / op["to"]
        os.replace(src, dst)       # rename onto a tracked dst
    elif kind == "long_lived_open":
        import mmap

        p.parent.mkdir(parents=True, exist_ok=True)
        data = op["content"].encode()
        with open(p, "w+b") as fh:
            fh.write(data)
            fh.flush()
            if op.get("mmap"):
                mm = mmap.mmap(fh.fileno(), 0)
                mm[0 : len(data)] = data  # touch through the mapping
                mm.close()
            time.sleep(float(op.get("hold_s", 0.1)))  # keep the handle alive
    elif kind == "symlink":
        target = root / op["target"]
        link = root / op["linkpath"]
        if link.exists() or link.is_symlink():
            link.unlink()
        os.symlink(op["target"], link)
    elif kind == "chmod":
        os.chmod(p, int(op["mode"], 8))
    elif kind == "mkdir":
        (root / op["path"]).mkdir(parents=True, exist_ok=True)
    elif kind == "sleep":
        time.sleep(float(op.get("seconds", 0.1)))
    elif kind == "unlink":
        p.unlink()                 # remove a file the pattern created
    else:  # pragma: no cover - validated at load time
        raise S.FixtureError(f"unhandled op {kind!r}")


def run_ops(root: Path, ops: list[dict[str, Any]]) -> None:
    for op in ops:
        exec_op(root, op)


# --------------------------------------------------------------------------
# Observation helpers: post-baseline, content-verified (not loose history).
# --------------------------------------------------------------------------


def _projection_text(cli: H.Cli, root: Path, path: str) -> str | None:
    """The daemon's current projected inline text for *path* (None if untracked)."""
    try:
        data = cli.json("diff", "--path", path, root=root)
    except H.HarnessError:
        return None
    for f in data.get("files", []):
        if f.get("path") == path:
            after = f.get("after")
            if isinstance(after, dict):
                return after.get("text")
    return None


def _litter_paths(pattern: S.Pattern) -> list[str]:
    """Paths the ops create that are litter (must never get a FileId/Sheet)."""
    litter: list[str] = []
    for op in pattern.setup + pattern.ops:
        kind = op["op"]
        if kind in ("probe", "lock_file", "autosave"):
            litter.append(op.get("path"))
        elif kind == "temp_rename":
            litter.append(op.get("tmp"))
        elif kind == "backup_rename":
            litter.append(op.get("backup"))
    return [p for p in litter if isinstance(p, str) and p]


# --------------------------------------------------------------------------
# The runner.
# --------------------------------------------------------------------------


class TraceRunner:
    def __init__(self, opts: argparse.Namespace) -> None:
        self.opts = opts
        self.results: list[H.CheckResult] = []
        self.binaries = H.discover_binaries(
            sheaf=opts.sheaf, sheafd=opts.sheafd, prefix=opts.prefix, profile=opts.profile
        )
        self.recorder = H.StraceRecorder()
        self.fuse = H.FuseProbe.check()

    # -- reporting ------------------------------------------------------
    def add(self, result: H.CheckResult) -> None:
        self.results.append(result)

    def _status_for_exc(self, name: str, exc: BaseException) -> H.CheckResult:
        """Missing tool/environment -> unavailable; a scenario that ran and
        failed (any other HarnessError) -> FAIL. Never dress a failure as
        'unavailable'."""
        if isinstance(exc, H.ToolUnavailable):
            return H.CheckResult(name=name, status=H.Status.UNAVAILABLE, detail=str(exc))
        if isinstance(exc, H.EnvironmentUnavailable):
            return H.CheckResult(name=name, status=H.Status.ENVIRONMENT_UNAVAILABLE, detail=str(exc))
        return H.CheckResult(name=name, status=H.Status.FAIL, detail=str(exc))

    # -- phase: binary availability ------------------------------------
    def phase_binaries(self) -> bool:
        try:
            self.binaries.require("sheaf", "sheafd")
        except H.ToolUnavailable as exc:
            self.add(self._status_for_exc("binaries", exc))
            return False
        self.add(
            H.CheckResult(
                name="binaries",
                status=H.Status.OK,
                detail=f"resolved from {self.binaries.source}",
                extra=self.binaries.identity(),
            )
        )
        return True

    # -- phase: init + FORMAT ------------------------------------------
    def phase_init(self, repo: H.TempRepo, cli: H.Cli) -> None:
        name = "init_creates_v2_store"
        try:
            cli.run("init", root=repo.root)
        except H.HarnessError as exc:
            self.add(self._status_for_exc(name, exc))
            return
        probe = H.store_probe(repo.root)
        fmt = repo.sheaf_dir / H.FORMAT_FILE
        magic_ok = fmt.is_file() and fmt.read_text().splitlines()[0].strip() == H.FORMAT_MAGIC
        if probe == "v2" and magic_ok:
            self.add(H.CheckResult(name=name, status=H.Status.OK, detail="FORMAT magic sheaf-v2-store"))
        else:
            self.add(
                H.CheckResult(
                    name=name,
                    status=H.Status.FAIL,
                    detail=f"probe={probe}, FORMAT present={fmt.is_file()}, magic_ok={magic_ok}",
                )
            )

    # -- phase: v1 refusal ---------------------------------------------
    def phase_v1_refusal(self, cli: H.Cli) -> None:
        """A v1 store must be refused by ``sheaf init`` (design §11)."""
        name = "v1_store_refused"
        with tempfile.TemporaryDirectory(prefix="sheaf-v1-refusal-") as td:
            legacy = Path(td) / ".sheaf"
            legacy.mkdir(parents=True)
            (legacy / "config.toml").write_text("format_version = 2\n")
            (legacy / "store").mkdir()
            try:
                proc = cli.run("init", root=Path(td), check=False)
            except H.HarnessError as exc:
                self.add(self._status_for_exc(name, exc))
                return
            refused = proc.returncode != 0 and "archive-legacy" in (proc.stderr + proc.stdout).lower()
            if refused:
                self.add(H.CheckResult(name=name, status=H.Status.OK, detail="init refused v1 store"))
            else:
                self.add(
                    H.CheckResult(
                        name=name,
                        status=H.Status.FAIL,
                        detail=(
                            f"init did not refuse v1 store (rc={proc.returncode}); "
                            f"stderr={proc.stderr.strip()!r}"
                        ),
                    )
                )

    # -- capture settling ----------------------------------------------
    def _wait_capture_settled(self, cli: H.Cli, repo: H.TempRepo, timeout: float = 15.0) -> int | None:
        """Let the settle window trigger capture, then wait for the pending queue
        to drain and ``last_lsn`` to stabilise. Returns the baseline Lsn (or the
        last observed one on timeout)."""
        time.sleep(max(0.05, self.opts.settle_ms / 1000.0) + 0.15)
        deadline = time.monotonic() + timeout
        last_lsn: int | None = None
        stable = 0
        while time.monotonic() < deadline:
            try:
                st = cli.json("status", root=repo.root)
            except H.HarnessError:
                return last_lsn
            pending = (st.get("pending") or {}).get("events", 0)
            lsn = st.get("last_lsn")
            if pending == 0 and isinstance(lsn, int):
                if lsn == last_lsn:
                    stable += 1
                    if stable >= 2:
                        return lsn
                else:
                    stable = 0
            else:
                stable = 0
            last_lsn = lsn if isinstance(lsn, int) else last_lsn
            time.sleep(0.1)
        return last_lsn

    # -- phase: save-pattern corpus ------------------------------------
    def phase_patterns(self, repo: H.TempRepo, cli: H.Cli) -> None:
        patterns = S.load_patterns()
        if self.opts.only:
            wanted = {p.strip() for p in self.opts.only.split(",") if p.strip()}
            patterns = [p for p in patterns if p.id in wanted]
            missing = wanted - {p.id for p in patterns}
            if missing:
                self.add(
                    H.CheckResult(
                        name="patterns_filter",
                        status=H.Status.FAIL,
                        detail=f"unknown pattern ids: {sorted(missing)}",
                    )
                )
                return

        for pattern in patterns:
            name = f"pattern:{pattern.id}"
            try:
                S.assert_internal_consistency(pattern)
            except S.FixtureError as exc:
                self.add(H.CheckResult(name=name, status=H.Status.FAIL, detail=f"fixture: {exc}"))
                continue
            try:
                # Setup settles/captures BEFORE the ops; record the baseline so
                # only post-baseline observations are attributable to the ops.
                run_ops(repo.root, pattern.setup)
                baseline = self._wait_capture_settled(cli, repo)
                run_ops(repo.root, pattern.ops)
                self._wait_capture_settled(cli, repo)
                # Verify consumer final bytes + projected diff + litter rules.
                errors = self._verify_pattern(cli, repo, pattern, baseline)
                if errors:
                    self.add(
                        H.CheckResult(
                            name=name,
                            status=H.Status.FAIL,
                            detail="; ".join(errors),
                            extra={"synthetic": True, "design_ref": pattern.design_ref},
                        )
                    )
                else:
                    self.add(
                        H.CheckResult(
                            name=name,
                            status=H.Status.OK,
                            detail=f"{len(pattern.expected)} expected outcome(s) verified "
                            f"(final bytes + projection, post-baseline)",
                            extra={"synthetic": True, "design_ref": pattern.design_ref},
                        )
                    )
            except H.HarnessError as exc:
                self.add(self._status_for_exc(name, exc))
            except (OSError, S.FixtureError) as exc:
                self.add(
                    H.CheckResult(name=name, status=H.Status.FAIL, detail=f"op/scenario error: {exc}")
                )

            # Record a real strace trace when requested and possible.
            if self.opts.record_traces:
                self._record_pattern(pattern)

    def _verify_pattern(
        self, cli: H.Cli, repo: H.TempRepo, pattern: S.Pattern, baseline: int | None
    ) -> list[str]:
        """Post-baseline verification: consumer final bytes + projected diff +
        litter (no FileId/Sheet). Returns a list of failure descriptions."""
        errors: list[str] = []

        # Rename sources must be gone after the ops.
        for op in pattern.ops:
            if op["op"] in ("rename_new", "rename_overwrite"):
                frm = op.get("from")
                if isinstance(frm, str) and (repo.root / frm).exists():
                    errors.append(f"{frm}: rename source still present")

        for exp in pattern.expected:
            kind = exp.get("kind")
            if kind == "Upsert":
                self._verify_upsert(cli, repo, exp, baseline, errors)
            elif kind == "Rename":
                self._verify_rename(cli, repo, exp, baseline, errors)
            elif kind == "Remove":
                p = exp.get("path")
                if isinstance(p, str) and (repo.root / p).exists():
                    errors.append(f"{p}: expected removed but present on disk")
            elif kind == "Mkdir":
                p = exp.get("path")
                if isinstance(p, str) and not (repo.root / p).is_dir():
                    errors.append(f"{p}: expected mkdir but dir absent")
            # kind None => litter; handled by the litter sweep below.

        # Litter must produce NO FileId/Sheet (e.g. p4 probes).
        for p in _litter_paths(pattern):
            self._verify_untracked(cli, repo, p, errors)
        return errors

    def _verify_upsert(
        self, cli: H.Cli, repo: H.TempRepo, exp: dict[str, Any], baseline: int | None, errors: list[str]
    ) -> None:
        path = exp.get("path")
        if not isinstance(path, str):
            return
        fp = repo.root / path
        if not fp.exists():
            errors.append(f"{path}: absent on disk (expected tracked)")
            return
        # Projected diff must match the consumer's on-disk bytes (text files).
        if fp.is_file() and not fp.is_symlink():
            proj = _projection_text(cli, repo.root, path)
            try:
                disk = fp.read_text()
            except (OSError, UnicodeDecodeError):
                disk = None
            if disk is not None and proj is not None and proj != disk:
                errors.append(f"{path}: store projection != on-disk bytes")
        mode = exp.get("mode")
        if mode:
            try:
                if (fp.stat().st_mode & 0o777) != int(mode, 8):
                    errors.append(f"{path}: mode {oct(fp.stat().st_mode & 0o777)} != {mode}")
            except (OSError, ValueError):
                errors.append(f"{path}: mode unreadable")
        if not self._has_post_baseline_entry(cli, repo, path, baseline):
            errors.append(f"{path}: no post-baseline store entry (ops not captured)")

    def _verify_rename(
        self, cli: H.Cli, repo: H.TempRepo, exp: dict[str, Any], baseline: int | None, errors: list[str]
    ) -> None:
        frm, to = exp.get("from"), exp.get("to")
        if isinstance(frm, str) and (repo.root / frm).exists():
            errors.append(f"rename {frm}->{to}: source still present")
        if not isinstance(to, str) or not (repo.root / to).exists():
            errors.append(f"rename {frm}->{to}: dest absent on disk")
            return
        if not self._has_post_baseline_entry(cli, repo, to, baseline):
            errors.append(f"rename {frm}->{to}: dest not captured post-baseline")

    def _has_post_baseline_entry(
        self, cli: H.Cli, repo: H.TempRepo, path: str, baseline: int | None
    ) -> bool:
        try:
            data = cli.json("log", path, "--limit", "100", root=repo.root)
        except H.HarnessError:
            return False
        entries = data.get("entries", [])
        if baseline is None:
            return bool(entries)
        return any(
            isinstance(e.get("lsn"), int) and e["lsn"] > baseline for e in entries if isinstance(e, dict)
        )

    def _verify_untracked(self, cli: H.Cli, repo: H.TempRepo, path: str, errors: list[str]) -> None:
        """Litter must never get a FileId/Sheet: no log entries, no projection."""
        try:
            log = cli.json("log", path, "--limit", "100", root=repo.root)
        except H.HarnessError:
            log = {"entries": []}
        entries = [
            e for e in log.get("entries", [])
            if isinstance(e, dict) and e.get("path") == path
        ]
        if entries:
            errors.append(f"{path}: litter tracked by store ({len(entries)} log entries)")
            return
        try:
            diff = cli.json("diff", "--path", path, root=repo.root)
        except H.HarnessError:
            diff = {"files": []}
        files = [f for f in diff.get("files", []) if isinstance(f, dict) and f.get("path") == path]
        if files:
            errors.append(f"{path}: litter has a store projection (FileId/Sheet)")

    def _record_pattern(self, pattern: S.Pattern) -> None:
        name = f"record:{pattern.id}"
        try:
            # Re-enact the pattern's SETUP AND ops as a real subprocess command
            # tree so strace sees genuine syscalls. Including setup matters: a
            # rename/open of a setup-created file would otherwise fail.
            scripts_dir = str(Path(__file__).resolve().parents[1])
            script = _op_driver_source()
            with tempfile.TemporaryDirectory(prefix="sheaf-record-") as work:
                cmd = [
                    sys.executable,
                    "-c",
                    script,
                    scripts_dir,
                    json.dumps(pattern.setup + pattern.ops),
                    work,
                ]
                path = self.recorder.record(
                    pattern.id,
                    cmd,
                    RECORDED_DIR,
                    {
                        "design_ref": pattern.design_ref,
                        "example_tools": pattern.example_tools,
                    },
                )
            self.add(
                H.CheckResult(
                    name=name,
                    status=H.Status.OK,
                    detail=f"recorded {path.name}",
                    extra={"recorded": True},
                )
            )
        except H.ToolUnavailable as exc:
            self.add(self._status_for_exc(name, exc))
        except H.HarnessError as exc:
            self.add(H.CheckResult(name=name, status=H.Status.FAIL, detail=str(exc)))

    # -- phase: FUSE mount (full corpus through the mount) -------------
    def _mount_main(self, repo: H.TempRepo, cli: H.Cli, daemon: H.Daemon) -> bool:
        """Mount the main repo and verify a real fuse.sheaf surface. Returns
        True when mounted (the caller then runs the corpus through it)."""
        name = "fuse_mount_surface"
        if not self.fuse.available:
            exc = H.EnvironmentUnavailable("FUSE", self.fuse.reason)
            self.add(self._status_for_exc(name, exc))
            if self.opts.require_fuse:
                raise exc
            return False
        try:
            cli.run("up", root=repo.root)
            # Verify the ACTUAL mount: mountinfo fstype + daemon backend status.
            fstype = H.mountinfo_fstype(repo.root)
            try:
                status = daemon.call("status")
            except H.HarnessError:
                status = {}
            backend = status.get("backend")
            mount = status.get("mount") or {}
            # Real mount surface: write + read back through the mount.
            probe = repo.root / "fuse_readback.txt"
            probe.write_text("via-mount\n")
            read_back = probe.read_text()
            probe.unlink()
            surface_ok = read_back == "via-mount\n"
            mounted_ok = fstype == "fuse.sheaf" and backend == "fuse" and bool(mount.get("mounted"))
            if mounted_ok and surface_ok:
                self.add(
                    H.CheckResult(
                        name=name,
                        status=H.Status.OK,
                        detail=f"fuse.sheaf mounted (backend={backend}), surface readback verified",
                    )
                )
                return True
            self.add(
                H.CheckResult(
                    name=name,
                    status=H.Status.FAIL,
                    detail=(
                        f"fstype={fstype}, backend={backend}, mount.mounted={mount.get('mounted')}, "
                        f"readback={read_back!r}"
                    ),
                )
            )
            return False
        except H.HarnessError as exc:
            self.add(self._status_for_exc(name, exc))
            return False
        except OSError as exc:
            self.add(
                H.CheckResult(name=name, status=H.Status.FAIL, detail=f"mount surface error: {exc}")
            )
            return False

    # -- phase: crash recovery -----------------------------------------
    def phase_crash(self) -> None:
        name = "crash_recovery"
        if self.opts.skip_crash:
            self.add(H.CheckResult(name=name, status=H.Status.SKIP, detail="--skip-crash"))
            return
        try:
            sheafd = self.binaries.require("sheafd")["sheafd"]
            cli_sheaf = self.binaries.require("sheaf")["sheaf"]
        except H.ToolUnavailable as exc:
            self.add(self._status_for_exc(name, exc))
            return

        repo = H.TempRepo(prefix="sheaf-crash-")
        daemon: H.Daemon | None = None
        daemon2: H.Daemon | None = None
        try:
            cli = H.Cli(Path(cli_sheaf))
            cli.run("init", root=repo.root)
            daemon = H.Daemon(Path(sheafd), repo.root, log_path=repo.log_path("crash-daemon.log"))
            daemon.start()

            # Write durable data, let it capture, then SIGKILL the daemon.
            (repo.root / "durable.txt").write_text("pre-crash\n")
            self._wait_capture_settled(cli, repo)
            pid = daemon.pid
            start_id = H.proc_start_identity(pid) if pid else None
            daemon.kill()  # SIGKILL; leaves the store as-is
            daemon = None

            # Restart and verify recovery: doctor healthy AND exact history.
            daemon2 = H.Daemon(Path(sheafd), repo.root, log_path=repo.log_path("crash-daemon2.log"))
            daemon2.start()
            doctor = daemon2.call("doctor")
            clean = doctor.get("clean") is True
            problems = doctor.get("problems") or []
            # Exact history: the pre-crash bytes are still the projection.
            proj = _projection_text(cli, repo.root, "durable.txt")
            history_ok = proj == "pre-crash\n"
            try:
                disk_ok = (repo.root / "durable.txt").read_text() == "pre-crash\n"
            except OSError:
                disk_ok = False
            ok = clean and not problems and history_ok and disk_ok
            self.add(
                H.CheckResult(
                    name=name,
                    status=H.Status.OK if ok else H.Status.FAIL,
                    detail=(
                        f"doctor.clean={clean}, problems={len(problems)}, history={proj!r}, "
                        f"disk_ok={disk_ok}, killed_pid={pid}, start_identity={start_id}"
                    ),
                    extra={"doctor_clean": clean, "n_problems": len(problems)},
                )
            )
        except H.HarnessError as exc:
            self.add(self._status_for_exc(name, exc))
        except (OSError, subprocess.TimeoutExpired) as exc:
            self.add(H.CheckResult(name=name, status=H.Status.FAIL, detail=f"crash phase error: {exc}"))
        finally:
            # Stop daemon2 even if the checks failed; never leave it running.
            if daemon2 is not None:
                daemon2.stop()
            if daemon is not None and daemon.alive():
                daemon.kill()
            repo.cleanup()

    # -- phase: watchdog (actual daemon, separate temp mount) ----------
    def phase_watchdog(self) -> None:
        name = "watchdog_restart"
        if self.opts.skip_watchdog:
            self.add(H.CheckResult(name=name, status=H.Status.SKIP, detail="--skip-watchdog"))
            return
        try:
            sheafd = self.binaries.require("sheafd")["sheafd"]
            cli_sheaf = self.binaries.require("sheaf")["sheaf"]
        except H.ToolUnavailable as exc:
            self.add(self._status_for_exc(name, exc))
            return

        if not self.fuse.available:
            # The watchdog's lazy-unmount half needs a real mount. Report the
            # environment honestly rather than passing a mountless watchdog.
            self.add(
                H.CheckResult(
                    name=name,
                    status=H.Status.ENVIRONMENT_UNAVAILABLE,
                    detail=f"FUSE unusable, cannot exercise watchdog unmount: {self.fuse.reason}",
                )
            )
            if self.opts.require_fuse:
                raise H.EnvironmentUnavailable("watchdog", self.fuse.reason)
            return

        repo = H.TempRepo(prefix="sheaf-watchdog-")
        daemon: H.Daemon | None = None
        restarted_pid: int | None = None
        restarted_start: str | None = None
        try:
            cli = H.Cli(Path(cli_sheaf))
            cli.run("init", root=repo.root)
            daemon = H.Daemon(Path(sheafd), repo.root, log_path=repo.log_path("wd-daemon.log"))
            daemon.start()
            # Pre-crash bytes, captured by the watcher before the mount.
            (repo.root / "watchdog.txt").write_text("before-crash\n")
            self._wait_capture_settled(cli, repo)
            # Mount: the daemon spawns its OWN watchdog after a successful mount.
            cli.run("up", root=repo.root)
            if not H.is_sheaf_mount(repo.root):
                self.add(
                    H.CheckResult(
                        name=name,
                        status=H.Status.FAIL,
                        detail=f"up did not create a fuse.sheaf mount (fstype={H.mountinfo_fstype(repo.root)})",
                    )
                )
                return

            # Record the daemon's PID + start identity, then kill THAT daemon once.
            daemon_pid = daemon.pid
            t_kill = time.monotonic()
            daemon.kill()
            daemon = None

            # Measure the actual lazy-unmount from mountinfo only (lexical; no
            # dead-root IO before detach). The watchdog's budget is 1 s.
            unmount_elapsed: float | None = None
            deadline = time.monotonic() + 3
            while time.monotonic() < deadline:
                if not H.is_sheaf_mount(repo.root):
                    unmount_elapsed = time.monotonic() - t_kill
                    break
                time.sleep(0.05)
            within_1s = unmount_elapsed is not None and unmount_elapsed <= 1.0

            # The watchdog restarts `sheafd run --root ROOT --backend watcher`.
            # Find it by exact cmdline root + identity (never a broad kill).
            deadline = time.monotonic() + 5
            while time.monotonic() < deadline and restarted_pid is None:
                for pid, start in H.find_sheafd_for_root(repo.root):
                    if pid != daemon_pid:
                        restarted_pid, restarted_start = pid, start
                        break
                if restarted_pid is None:
                    time.sleep(0.1)

            # Verify the fallback daemon is healthy and the bytes survived.
            healthy = False
            bytes_ok = False
            if restarted_pid is not None:
                try:
                    client = H.ProtocolClient(repo.root / H.SOCKET_REL)
                    st = client.call("status")
                    healthy = st.get("backend") == "watcher" and isinstance(st.get("watching"), int)
                    if healthy:
                        diff = client.call("diff", {"path": "watchdog.txt"})
                        bytes_ok = any(
                            f.get("path") == "watchdog.txt"
                            and (f.get("after") or {}).get("text") == "before-crash\n"
                            for f in diff.get("files", [])
                        )
                except (H.HarnessError, OSError):
                    healthy = False

            ok = within_1s and healthy and bytes_ok
            self.add(
                H.CheckResult(
                    name=name,
                    status=H.Status.OK if ok else H.Status.FAIL,
                    detail=(
                        f"unmount<=1s={within_1s} ({'%.3f' % unmount_elapsed if unmount_elapsed is not None else 'timeout'}s), "
                        f"fallback_healthy={healthy}, bytes_survived={bytes_ok}, "
                        f"killed_pid={daemon_pid}, restarted_pid={restarted_pid}"
                    ),
                    extra={"unmount_s": unmount_elapsed, "restarted_pid": restarted_pid},
                )
            )
        except H.HarnessError as exc:
            self.add(self._status_for_exc(name, exc))
        except (OSError, subprocess.TimeoutExpired) as exc:
            self.add(H.CheckResult(name=name, status=H.Status.FAIL, detail=f"watchdog error: {exc}"))
        finally:
            # Clean ONLY the owned restarted process, by exact root + identity.
            if restarted_pid is not None:
                H.stop_pid_identity(restarted_pid, restarted_start)
            if daemon is not None and daemon.alive():
                daemon.kill()
            repo.cleanup()

    # -- top-level run ---------------------------------------------------
    def run(self) -> int:
        if not self.phase_binaries():
            return _exit_code(self.results)

        sheaf_path = self.binaries.require("sheaf")["sheaf"]
        sheafd = self.binaries.require("sheafd")["sheafd"]
        cli = H.Cli(sheaf_path)
        main_repo = H.TempRepo(prefix="sheaf-e2e-main-")
        daemon: H.Daemon | None = None
        mounted = False
        try:
            self.phase_init(main_repo, cli)
            self.phase_v1_refusal(cli)

            daemon = H.Daemon(Path(sheafd), main_repo.root, log_path=main_repo.log_path("daemon.log"))
            try:
                daemon.start()
            except H.HarnessError as exc:
                self.add(H.CheckResult(name="daemon_start", status=H.Status.FAIL, detail=str(exc)))
                daemon = None
            if daemon is not None:
                self.add(
                    H.CheckResult(name="daemon_start", status=H.Status.OK, detail="watcher backend up")
                )
                # Mount BEFORE the patterns when --fuse: the FULL corpus then
                # runs THROUGH the fuse.sheaf surface.
                if self.opts.fuse:
                    mounted = self._mount_main(main_repo, cli, daemon)
                if not self.opts.skip_patterns:
                    self.phase_patterns(main_repo, cli)
        finally:
            if mounted:
                try:
                    cli.run("down", root=main_repo.root, check=False)
                except (H.HarnessError, OSError, subprocess.TimeoutExpired):
                    pass
            if daemon is not None:
                daemon.stop()
            main_repo.cleanup()

        # Crash + watchdog use their own isolated temp repos/mounts.
        self.phase_crash()
        self.phase_watchdog()

        return _exit_code(self.results)


def _exit_code(results: list[H.CheckResult]) -> int:
    if any(r.status == H.Status.FAIL for r in results):
        return H.EXIT_FAIL
    if any(
        r.status in (H.Status.UNAVAILABLE, H.Status.ENVIRONMENT_UNAVAILABLE) for r in results
    ):
        return H.EXIT_UNAVAILABLE
    return H.EXIT_OK


# --------------------------------------------------------------------------
# Small OS helpers.
# --------------------------------------------------------------------------


def _op_driver_source() -> str:
    """Inline driver that re-performs setup+ops so strace observes real syscalls.

    argv: ``[scripts_dir, ops_json, work_root]``. Deliberately avoids ``__file__``
    and cwd, both meaningless under ``python -c``.
    """
    return (
        "import json, sys\n"
        "from pathlib import Path\n"
        "scripts_dir, ops_json, work_root = sys.argv[1], sys.argv[2], sys.argv[3]\n"
        "sys.path.insert(0, scripts_dir)\n"
        "import sheaf_e2e.trace as t\n"
        "root = Path(work_root)\n"
        "root.mkdir(parents=True, exist_ok=True)\n"
        "for op in json.loads(ops_json):\n"
        "    t.exec_op(root, op)\n"
    )


# --------------------------------------------------------------------------
# CLI entry point.
# --------------------------------------------------------------------------


def build_parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(
        prog="e2e_trace",
        description=(
            "Drive staged sheaf/sheafd over an isolated temp repo, exercising the "
            "§4.5 save-pattern corpus, crash recovery, watchdog, and optional FUSE."
        ),
    )
    ap.add_argument("--sheaf", help="explicit path to the sheaf binary")
    ap.add_argument("--sheafd", help="explicit path to the sheafd binary")
    ap.add_argument("--prefix", help="staged install prefix (contains bin/)")
    ap.add_argument("--profile", default="release", choices=["release", "debug"])
    ap.add_argument("--only", help="comma-separated pattern ids to run")
    ap.add_argument("--settle-ms", type=int, default=75, help="capture settle window (default 75)")
    ap.add_argument("--fuse", action="store_true", help="run the corpus through the optional FUSE mount")
    ap.add_argument(
        "--require-fuse",
        action="store_true",
        help="hard-fail (exit 2) when FUSE is required but unavailable",
    )
    ap.add_argument(
        "--record-traces",
        action="store_true",
        help="record real strace traces (no-op with an explicit unavailable status if absent)",
    )
    ap.add_argument("--skip-patterns", action="store_true", help="run only the non-pattern phases")
    ap.add_argument("--skip-crash", action="store_true")
    ap.add_argument("--skip-watchdog", action="store_true")
    ap.add_argument("--summary-only", action="store_true", help="print summary table only")
    ap.add_argument("--json-out", help="write full JSON results to this path")
    return ap


def main(argv: list[str] | None = None) -> int:
    opts = build_parser().parse_args(argv)
    runner = TraceRunner(opts)
    try:
        code = runner.run()
    except H.ToolUnavailable as exc:
        runner.add(runner._status_for_exc("fatal", exc))
        code = H.EXIT_UNAVAILABLE
    except H.EnvironmentUnavailable as exc:
        runner.add(runner._status_for_exc("fatal", exc))
        code = H.EXIT_UNAVAILABLE

    meta = {
        "binaries": runner.binaries.identity(),
        "fuse": {"available": runner.fuse.available, "reason": runner.fuse.reason},
        "strace": runner.recorder.available,
        "host": H.kernel_and_arch(),
        "timestamp_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
    }
    if opts.json_out:
        H.report_json(runner.results, meta, Path(opts.json_out))
    if opts.summary_only or not opts.json_out:
        print(H.report_summary(runner.results))
    n_fail = sum(1 for r in runner.results if r.status == H.Status.FAIL)
    n_unav = sum(
        1 for r in runner.results if r.status in (H.Status.UNAVAILABLE, H.Status.ENVIRONMENT_UNAVAILABLE)
    )
    print(
        f"\n{len(runner.results)} checks: {len(runner.results) - n_fail - n_unav} ok, "
        f"{n_fail} fail, {n_unav} unavailable -> exit {code}"
    )
    return code


if __name__ == "__main__":
    raise SystemExit(main())