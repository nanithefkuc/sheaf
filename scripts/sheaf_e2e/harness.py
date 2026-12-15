"""Shared harness for the Sheaf v2 Phase 1.5/2 tooling.

Everything in here is infrastructure: discovering the staged v2 binaries,
running them against isolated temp repos, speaking the frozen control-socket
protocol, recording real ``strace`` traces when (and only when) strace is
installed, and probing FUSE availability honestly.

Design rules (contract §"Mandatory worker restrictions", §"Verification"):

* Isolation: every repo is a fresh ``tempfile.mkdtemp``. ``refuse_live_store``
  refuses any root inside this repository's own ``.sheaf/`` so a driver can
  never point the tooling at the live dev tree or the installed v1 store.
* Honesty: absence of a binary/tool/environment is an explicit
  ``ToolUnavailable`` / ``EnvironmentUnavailable`` with a reason string, surfaced
  as a distinct status and exit code. There is no code path that turns an
  unrun check into a pass.
* No fabrication: recorded traces are only produced by running ``strace``;
  synthetic fixtures stay labeled ``synthetic``.
"""

from __future__ import annotations

import json
import os
import re
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
from dataclasses import dataclass, field
from enum import Enum
from pathlib import Path
from typing import Any, Callable, Iterable

# --------------------------------------------------------------------------
# Frozen protocol / layout constants (contract.md, design §6.1/§6.3/§11).
# --------------------------------------------------------------------------

PROTOCOL_VERSION = 2
MAX_FRAME_BYTES = 16 * 1024 * 1024
RPC_TIMEOUT_S = 10.0

SHEAF_DIR = ".sheaf"
FORMAT_FILE = "FORMAT"
FORMAT_MAGIC = "sheaf-v2-store"
LEGACY_DIR = ".sheaf-v1"
SOCKET_REL = os.path.join(SHEAF_DIR, "run", "control-v2.sock")

#: The v2 binary set that must be published/staged together (design §11).
V2_BINARIES = ("sheaf", "sheafd", "sheaf-mcp")

# --------------------------------------------------------------------------
# Statuses, results, and errors.
# --------------------------------------------------------------------------


class Status(str, Enum):
    OK = "ok"
    FAIL = "fail"
    UNAVAILABLE = "unavailable"                      # binary/tool missing
    ENVIRONMENT_UNAVAILABLE = "environment_unavailable"  # e.g. FUSE unusable
    SKIP = "skip"                                    # deliberately not run


class HarnessError(Exception):
    """Base class for harness failures."""


class ToolUnavailable(HarnessError):
    """A required binary or external tool is not present/executable."""

    def __init__(self, tool: str, reason: str) -> None:
        self.tool = tool
        self.reason = reason
        super().__init__(f"{tool} unavailable: {reason}")


class EnvironmentUnavailable(HarnessError):
    """An environment capability (FUSE, /dev/fuse, watches) is unusable."""

    def __init__(self, what: str, reason: str) -> None:
        self.what = what
        self.reason = reason
        super().__init__(f"{what} environmentally unavailable: {reason}")


@dataclass
class CheckResult:
    """Outcome of one trace phase or performance metric."""

    name: str
    status: Status
    detail: str = ""
    measured: float | None = None
    budget: float | None = None
    unit: str = ""
    extra: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "status": self.status.value,
            "detail": self.detail,
            "measured": self.measured,
            "budget": self.budget,
            "unit": self.unit,
            "extra": self.extra,
        }


# Exit codes shared by the drivers.
EXIT_OK = 0
EXIT_FAIL = 1
EXIT_UNAVAILABLE = 2
EXIT_USAGE = 3


# --------------------------------------------------------------------------
# External-tool discovery.
# --------------------------------------------------------------------------


def find_tool(name: str) -> str:
    """Return the absolute path of *name* on PATH, or raise ToolUnavailable."""
    path = shutil.which(name)
    if not path:
        raise ToolUnavailable(name, "not found on PATH")
    if not os.access(path, os.X_OK):
        raise ToolUnavailable(name, f"{path} is not executable")
    return path


def tool_has(name: str) -> bool:
    return shutil.which(name) is not None


def tool_version(args: list[str]) -> str:
    """Best-effort ``--version`` capture; empty string when not reported."""
    try:
        proc = subprocess.run(args, capture_output=True, text=True, timeout=10)
    except (OSError, subprocess.TimeoutExpired):
        return ""
    out = (proc.stdout or proc.stderr or "").strip()
    return out.splitlines()[0] if out else ""


def kernel_and_arch() -> dict[str, str]:
    info = {"kernel": "", "arch": "", "os": sys.platform}
    try:
        info["kernel"] = os.uname().release
        info["arch"] = os.uname().machine
    except AttributeError:  # non-POSIX; leave blank
        pass
    return info


# --------------------------------------------------------------------------
# Staged-binary discovery.
# --------------------------------------------------------------------------


@dataclass
class Binary:
    name: str
    path: Path

    @property
    def exists(self) -> bool:
        return self.path.is_file() and os.access(self.path, os.X_OK)

    def probe(self) -> dict[str, str]:
        """Identity metadata for the binary (version line when available)."""
        meta: dict[str, str] = {"path": str(self.path), "version": ""}
        if not self.exists:
            return meta
        try:
            proc = subprocess.run(
                [str(self.path), "--version"], capture_output=True, text=True, timeout=10
            )
            meta["version"] = (proc.stdout or proc.stderr or "").strip().splitlines()[0] if (
                proc.stdout or proc.stderr
            ) else ""
        except (OSError, subprocess.TimeoutExpired):
            meta["version"] = ""
        return meta


@dataclass
class BinarySet:
    """A resolved set of v2 binaries and where they came from."""

    sheaf: Path | None
    sheafd: Path | None
    sheaf_mcp: Path | None
    source: str

    def get(self, name: str) -> Path | None:
        return {"sheaf": self.sheaf, "sheafd": self.sheafd, "sheaf-mcp": self.sheaf_mcp}[name]

    def require(self, *names: str) -> dict[str, Path]:
        """Return {name: path} for each required binary, else raise."""
        resolved: dict[str, Path] = {}
        missing: list[str] = []
        for name in names:
            path = self.get(name)
            if path is None or not (path.is_file() and os.access(path, os.X_OK)):
                missing.append(name)
            else:
                resolved[name] = path
        if missing:
            raise ToolUnavailable(
                "+".join(missing),
                f"not present in staged binary set (source: {self.source}); "
                f"build and stage the v2 binaries first (see install.sh --help)",
            )
        return resolved

    def identity(self) -> dict[str, Any]:
        out: dict[str, Any] = {"source": self.source}
        for name in V2_BINARIES:
            path = self.get(name)
            if path is not None and path.is_file():
                out[name] = Binary(name, path).probe()
        return out


def _scan_target_dir(target: Path, profile: str) -> Path | None:
    return target / profile


def discover_binaries(
    sheaf: str | None = None,
    sheafd: str | None = None,
    prefix: str | None = None,
    repo_root: str | None = None,
    profile: str = "release",
) -> BinarySet:
    """Resolve the v2 binary set.

    Precedence and fail-closed rules (host review):

    * An explicit ``--prefix`` resolves the atomic ``bin/current`` set FIRST
      (using the prefix's flat ``bin/`` only when no ``current`` exists). It
      never mixes in the build tree or a stale flat binary: a binary missing
      from the requested prefix stays unresolved so ``require()`` fails closed
      instead of silently substituting another source.
    * With no prefix, unresolved binaries may fall back to ``target/<profile>``
      under *repo_root* (best-effort; may legitimately come up empty).
    * Explicit ``--sheaf``/``--sheafd`` paths always win and are recorded
      verbatim; no fallback ever overrides a valid explicit path.
    * ``source`` reflects the actual chosen source(s), not a blanket label.
    """
    root = Path(repo_root) if repo_root else Path.cwd()
    found: dict[str, Path | None] = {"sheaf": None, "sheafd": None, "sheaf-mcp": None}
    base_parts: list[str] = []

    if prefix:
        # Explicit staged prefix: resolve the atomic bin/current set first.
        prefix_path = Path(prefix)
        bin_dir = prefix_path / "bin"
        current = bin_dir / "current"
        base, base_label = (current, "bin/current") if current.is_dir() else (bin_dir, "bin")
        base_parts.append(f"staged prefix {prefix_path} ({base_label})")
        for name in found:
            candidate = base / name
            if candidate.is_file() and os.access(candidate, os.X_OK):
                found[name] = candidate
        # No build-tree/flat fallback when a prefix is explicit: anything
        # missing stays None so require() fails closed (no mixed set).
    else:
        # No explicit prefix: a build-tree fallback is allowed.
        used_profiles: list[str] = []
        for prof in (profile, "debug" if profile == "release" else "release"):
            target_bin = _scan_target_dir(root / "target", prof)
            if not target_bin.is_dir():
                continue
            for name in found:
                if found[name] is not None:
                    continue
                candidate = target_bin / name
                if candidate.is_file() and os.access(candidate, os.X_OK):
                    found[name] = candidate
                    if prof not in used_profiles:
                        used_profiles.append(prof)
        if used_profiles:
            base_parts.append("build tree target/" + "+".join(used_profiles))

    # Explicit single-binary overrides win and are recorded verbatim.
    overrides: list[str] = []
    if sheaf:
        found["sheaf"] = Path(sheaf)
        overrides.append("explicit --sheaf")
    if sheafd:
        found["sheafd"] = Path(sheafd)
        overrides.append("explicit --sheafd")

    source = " + ".join(base_parts + overrides) if (base_parts or overrides) else "unresolved"
    return BinarySet(
        sheaf=found["sheaf"], sheafd=found["sheafd"], sheaf_mcp=found["sheaf-mcp"], source=source
    )


# --------------------------------------------------------------------------
# Live-store guard.
# --------------------------------------------------------------------------


def refuse_live_store(root: Path) -> None:
    """Refuse to operate on the development tree or its live ``.sheaf/``.

    The tooling must only ever run against throwaway repos. This is a hard
    guard: if *root* (resolved) is the dev tree, or lives inside its ``.sheaf/``,
    or already contains a v1 store, raise instead of proceeding.
    """
    resolved = root.resolve()
    here = Path(__file__).resolve().parents[2]  # .../scripts/sheaf_e2e -> repo root
    if resolved == here.resolve() or here.resolve() in resolved.parents:
        raise HarnessError(
            f"refusing to run against the development tree itself: {resolved}"
        )
    sheaf = resolved / SHEAF_DIR
    if sheaf.is_dir() and not (sheaf / FORMAT_FILE).is_file():
        # A .sheaf without FORMAT in a repo that is *not* a fresh temp dir is
        # either the live v1 store or an unrecognized store; never touch it.
        if not str(resolved).startswith(tempfile.gettempdir()):
            raise HarnessError(
                f"refusing to operate on non-v2 store at {sheaf} "
                f"(no {FORMAT_FILE}); v2 tooling never mutates v1/unknown stores"
            )


# --------------------------------------------------------------------------
# Isolated temp repo.
# --------------------------------------------------------------------------


class TempRepo:
    """A throwaway repository inside an owned temp container.

    The container owns the project subdir *and* every log file, which live
    OUTSIDE the captured project: a daemon log written inside the source tree
    would feed capture-of-logging and contaminate metrics. ``cleanup`` removes
    the whole container; callers must only clean up after mounts are down.
    """

    def __init__(self, git: bool = False, prefix: str = "sheaf-e2e-") -> None:
        self.container = Path(tempfile.mkdtemp(prefix=prefix))
        self.root = self.container / "project"
        self.root.mkdir(parents=True)
        self.logs_dir = self.container / "logs"
        self.logs_dir.mkdir(parents=True)
        refuse_live_store(self.root)
        self.git = git
        if git:
            self._git_init()

    def _git_init(self) -> None:
        git = find_tool("git")
        for args in (
            ["init", "-q", str(self.root)],
            ["-C", str(self.root), "config", "user.email", "e2e@sheaf.local"],
            ["-C", str(self.root), "config", "user.name", "sheaf-e2e"],
        ):
            subprocess.run([git, *args], check=True, capture_output=True)
        # Keep the live store and build artifacts out of git BEFORE any add, so
        # the WAL is never committed/checked out as files (design §6.1).
        exclude = self.root / ".git" / "info" / "exclude"
        exclude.parent.mkdir(parents=True, exist_ok=True)
        exclude.write_text(f"{SHEAF_DIR}/\ntarget/\n")

    def log_path(self, name: str) -> Path:
        """A log path inside the owned container but OUTSIDE the captured project."""
        return self.logs_dir / name

    @property
    def sheaf_dir(self) -> Path:
        return self.root / SHEAF_DIR

    @property
    def socket_path(self) -> Path:
        return self.root / SOCKET_REL

    def cleanup(self) -> None:
        shutil.rmtree(self.container, ignore_errors=True)

    def __enter__(self) -> "TempRepo":
        return self

    def __exit__(self, *exc: Any) -> None:
        self.cleanup()


def store_probe(root: Path) -> str:
    """Mirror of ``sheaf_store::format::probe`` for the harness's own checks.

    Returns one of ``absent``, ``v2``, ``legacy``, ``unrecognized``.
    """
    sheaf = root / SHEAF_DIR
    if not sheaf.exists():
        return "absent"
    fmt = sheaf / FORMAT_FILE
    if fmt.is_file():
        try:
            first = fmt.read_text().splitlines()[0].strip()
        except (OSError, IndexError):
            return "unrecognized"
        return "v2" if first == FORMAT_MAGIC else "unrecognized"
    # legacy markers: top-level format_version in config.toml, or store/ state/
    config = sheaf / "config.toml"
    if config.is_file():
        try:
            text = config.read_text()
        except OSError:
            text = ""
        if re.search(r"(?m)^\s*format_version\s*=", text):
            return "legacy"
    if (sheaf / "store").is_dir() or (sheaf / "state").is_dir():
        return "legacy"
    return "unrecognized"


# --------------------------------------------------------------------------
# Control-socket protocol client (frozen contract).
# --------------------------------------------------------------------------


class ProtocolClient:
    """Newline-delimited JSON client for ``.sheaf/run/control-v2.sock``."""

    def __init__(self, socket_path: Path, timeout: float = RPC_TIMEOUT_S) -> None:
        self.socket_path = socket_path
        self.timeout = timeout
        self._id = 0

    def call(self, method: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
        self._id += 1
        request = {"version": PROTOCOL_VERSION, "id": self._id, "method": method, "params": params or {}}
        payload = (json.dumps(request) + "\n").encode()
        if len(payload) > MAX_FRAME_BYTES:
            raise HarnessError(f"request frame exceeds {MAX_FRAME_BYTES} bytes")

        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        sock.settimeout(self.timeout)
        try:
            sock.connect(str(self.socket_path))
            sock.sendall(payload)
            sock.shutdown(socket.SHUT_WR)
            buf = b""
            while b"\n" not in buf:
                chunk = sock.recv(65536)
                if not chunk:
                    break
                buf += chunk
                if len(buf) > MAX_FRAME_BYTES:
                    raise HarnessError(f"response frame exceeds {MAX_FRAME_BYTES} bytes")
            line = buf.split(b"\n", 1)[0].decode()
            if not line.strip():
                raise HarnessError("daemon closed the connection without a response")
            response = json.loads(line)
        finally:
            sock.close()

        if response.get("version") != PROTOCOL_VERSION:
            raise HarnessError(
                f"protocol version mismatch: got {response.get('version')}, "
                f"expected {PROTOCOL_VERSION} (no v1/v2 fallback)"
            )
        if response.get("id") != self._id:
            raise HarnessError(f"id mismatch: sent {self._id}, got {response.get('id')}")
        if response.get("error") is not None:
            err = response["error"]
            raise HarnessError(
                f"rpc {method} error {err.get('code')}: {err.get('message')}"
            )
        return response.get("result") or {}


def wait_for_socket(socket_path: Path, timeout: float = 15.0) -> None:
    """Block until a listener accepts on *socket_path*; raise TimeoutError
    otherwise. Existence is not readiness: a killed daemon leaves its socket
    entry behind until the next daemon replaces it under the lock."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as probe:
            try:
                probe.connect(str(socket_path))
                return
            except OSError:
                pass
        time.sleep(0.05)
    raise TimeoutError(f"control socket is not accepting connections: {socket_path}")


# --------------------------------------------------------------------------
# Daemon lifecycle.
# --------------------------------------------------------------------------


class Daemon:
    """Runs ``sheafd run --root ROOT --backend BACKEND`` as a child process."""

    def __init__(
        self,
        sheafd: Path,
        root: Path,
        backend: str = "watcher",
        log_path: Path | None = None,
    ) -> None:
        self.sheafd = sheafd
        self.root = root
        self.backend = backend
        self.log_path = log_path
        self.proc: subprocess.Popen[bytes] | None = None
        self.client: ProtocolClient | None = None

    @property
    def pid(self) -> int | None:
        return self.proc.pid if self.proc else None

    @property
    def socket_path(self) -> Path:
        return self.root / SOCKET_REL

    def start(self, ready_timeout: float = 15.0) -> None:
        refuse_live_store(self.root)
        args = [str(self.sheafd), "run", "--root", str(self.root), "--backend", self.backend]
        # The child keeps its own dup'd fd; close the parent's handle right
        # away so a failed start cannot leak it.
        if self.log_path is not None:
            with open(self.log_path, "wb") as log:
                self.proc = subprocess.Popen(args, stdout=log, stderr=subprocess.STDOUT)
        else:
            self.proc = subprocess.Popen(args, stdout=subprocess.DEVNULL, stderr=subprocess.STDOUT)
        try:
            wait_for_socket(self.socket_path, timeout=ready_timeout)
        except TimeoutError:
            code = self.proc.poll()
            raise HarnessError(
                f"sheafd did not create its control socket (exit {code}); "
                f"log: {self.log_path}"
            )
        self.client = ProtocolClient(self.socket_path)
        # Confirm the daemon actually answers before declaring it ready.
        self.call("status")

    def call(self, method: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
        if self.client is None:
            raise HarnessError("daemon client not initialized; call start() first")
        return self.client.call(method, params)

    def alive(self) -> bool:
        return self.proc is not None and self.proc.poll() is None

    def stop(self, graceful: bool = True, timeout: float = 5.0) -> None:
        if self.proc is None:
            return
        if graceful and self.client is not None and self.alive():
            try:
                self.call("shutdown")
            except (HarnessError, OSError):
                pass
        try:
            self.proc.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            self.proc.kill()
            self.proc.wait(timeout=timeout)

    def kill(self) -> None:
        """SIGKILL the daemon (crash injection); leaves the store as-is."""
        if self.proc is not None and self.proc.poll() is None:
            os.kill(self.proc.pid, signal.SIGKILL)
            self.proc.wait(timeout=5)


# --------------------------------------------------------------------------
# CLI invocation.
# --------------------------------------------------------------------------


class Cli:
    """Thin wrapper over the ``sheaf`` CLI.

    Invocation shape is centralized here (``sheaf <subcommand> --root ROOT
    [--json]``) so the host can adjust flag order in one place if the shipped
    clap layout differs. JSON output is parsed when ``--json`` is used.
    """

    def __init__(self, sheaf: Path) -> None:
        self.sheaf = sheaf

    def run(
        self,
        *args: str,
        root: Path | None = None,
        as_json: bool = False,
        check: bool = True,
        timeout: float = 60.0,
        env: dict[str, str] | None = None,
    ) -> subprocess.CompletedProcess[str]:
        cmd = [str(self.sheaf), *args]
        if root is not None:
            cmd += ["--root", str(root)]
        if as_json:
            cmd += ["--json"]
        run_env = dict(os.environ)
        if env:
            run_env.update(env)
        try:
            proc = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout, env=run_env)
        except subprocess.TimeoutExpired as exc:
            # A hung CLI is a runtime failure (FAIL), never "unavailable" and
            # never an uncaught traceback at the call sites.
            raise HarnessError(f"sheaf {' '.join(args)} timed out after {timeout}s") from exc
        if check and proc.returncode != 0:
            raise HarnessError(
                f"sheaf {' '.join(args)} failed ({proc.returncode}): {proc.stderr.strip()}"
            )
        return proc

    def json(self, *args: str, root: Path | None = None, **kw: Any) -> Any:
        proc = self.run(*args, root=root, as_json=True, **kw)
        try:
            return json.loads(proc.stdout)
        except json.JSONDecodeError as exc:
            raise HarnessError(f"sheaf {' '.join(args)} --json produced no JSON: {exc}")


# --------------------------------------------------------------------------
# strace recording (real traces only when strace exists).
# --------------------------------------------------------------------------


@dataclass
class StraceRecorder:
    """Records real Linux syscall traces by running ``strace``.

    When strace is absent, ``available`` is False and :meth:`record` raises
    ToolUnavailable — the caller then falls back to the labeled synthetic
    fixtures instead of inventing a recording.
    """

    @property
    def strace_path(self) -> str | None:
        return shutil.which("strace")

    @property
    def available(self) -> bool:
        return self.strace_path is not None

    def record(
        self,
        pattern_id: str,
        cmd: list[str],
        out_dir: Path,
        metadata: dict[str, Any],
        trace_expr: str = (
            "openat,?open,write,close,ftruncate,truncate,?rename,renameat2,"
            "?renameat,?unlink,unlinkat,?mkdir,mkdirat,?link,linkat,"
            "?symlink,symlinkat,?chmod,fchmod,fchmodat,?fchmodat2,"
            "read,mmap,munmap,fsync,fdatasync"
        ),
    ) -> Path:
        if not self.available:
            raise ToolUnavailable("strace", "not installed; cannot record real syscall traces")
        out_dir.mkdir(parents=True, exist_ok=True)
        trace_path = out_dir / f"{pattern_id}.strace"
        meta_path = out_dir / f"{pattern_id}.json"
        full = [
            self.strace_path,  # type: ignore[arg-type]
            "-f",
            "-tt",
            "-s",
            "256",
            "-e",
            f"trace={trace_expr}",
            "-o",
            str(trace_path),
            "--",
            *cmd,
        ]
        proc = subprocess.run(full, capture_output=True, text=True, timeout=120)
        if not trace_path.is_file():
            raise HarnessError(f"strace produced no output for {pattern_id}: {proc.stderr.strip()}")
        record = {
            "recorded": True,
            "synthetic": False,
            "pattern_id": pattern_id,
            "cmd": cmd,
            "strace_version": tool_version([self.strace_path, "--version"]),  # type: ignore
            "host": kernel_and_arch(),
            "timestamp_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            "exit_code": proc.returncode,
            **metadata,
        }
        meta_path.write_text(json.dumps(record, indent=2) + "\n")
        return trace_path


# --------------------------------------------------------------------------
# FUSE availability (honest probe; never mounts by itself).
# --------------------------------------------------------------------------


@dataclass
class FuseProbe:
    """Checks whether a FUSE mount could plausibly work, without mounting."""

    dev_fuse: bool
    fusermount: str | None
    reason: str

    @classmethod
    def check(cls) -> "FuseProbe":
        if not os.path.exists("/dev/fuse"):
            return cls(False, None, "/dev/fuse missing (kernel FUSE not exposed)")
        fusermount = shutil.which("fusermount3") or shutil.which("fusermount")
        if not fusermount:
            return cls(True, None, "fusermount3/fusermount not on PATH")
        return cls(True, fusermount, "")

    @property
    def available(self) -> bool:
        return self.dev_fuse and self.fusermount is not None

    def require(self) -> None:
        if not self.available:
            raise EnvironmentUnavailable("FUSE", self.reason or "FUSE environment unusable")


# --------------------------------------------------------------------------
# PID identity (recycling-safe daemon/watchdog checks).
# --------------------------------------------------------------------------


def proc_start_identity(pid: int) -> str | None:
    """Return the ``starttime`` field of /proc/<pid>/stat, or None.

    Used to confirm a monitored PID is still the same process (no recycling)
    before acting on its death.
    """
    try:
        stat = Path(f"/proc/{pid}/stat").read_text()
    except OSError:
        return None
    # field 22 (starttime), 1-indexed; comm may contain spaces/parens.
    rparen = stat.rfind(")")
    fields = stat[rparen + 1 :].split()
    return fields[19] if len(fields) > 19 else None


def pid_alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True

# --------------------------------------------------------------------------
# Mount / process identity helpers (recycling-safe; mountinfo-lexical).
# --------------------------------------------------------------------------


def _unescape_mount_path(escaped: str) -> str:
    """Unescape a /proc/*/mountinfo path field (``\\040`` space, ``\\011`` tab,
    ``\\012`` newline, ``\\134`` backslash; each a backslash + 3 octal digits)."""
    out: list[str] = []
    i, n = 0, len(escaped)
    while i < n:
        if escaped[i] == "\\" and i + 4 <= n and escaped[i + 1 : i + 4].isdigit():
            out.append(chr(int(escaped[i + 1 : i + 4], 8)))
            i += 4
        else:
            out.append(escaped[i])
            i += 1
    return "".join(out)


def mountinfo_fstype(mountpoint: Path) -> str | None:
    """The fstype mounted exactly at *mountpoint* per /proc/self/mountinfo.

    Reads NO filesystem state at the mountpoint: a dead server's overmount
    would answer ENOTCONN/hang, so the mount decision must come from
    mountinfo first (design §4.2). Returns ``None`` when nothing is mounted
    there. The Sheaf FUSE subtype is ``fuse.sheaf``; any other fstype is
    foreign and never detached.
    """
    target = str(mountpoint)
    try:
        with open("/proc/self/mountinfo", encoding="utf-8") as fh:
            for line in fh:
                if " - " not in line:
                    continue
                fields = line.split()
                if len(fields) < 6:
                    continue
                # Field 5 (1-indexed) is the mount point; the fstype is the
                # first token after the " - " separator.
                if _unescape_mount_path(fields[4]) != target:
                    continue
                tail = line.split(" - ", 1)[1].split()
                if tail:
                    return tail[0]
    except OSError:
        pass
    return None


def is_sheaf_mount(mountpoint: Path) -> bool:
    """True only when a Sheaf-owned ``fuse.sheaf`` mount sits at *mountpoint*."""
    return mountinfo_fstype(mountpoint) == "fuse.sheaf"


def find_sheafd_for_root(root: Path) -> list[tuple[int, str | None]]:
    """``(pid, start_identity)`` of every ``sheafd run --root ROOT`` process.

    Matches the exact ``--root`` value from /proc cmdline so a daemon the
    watchdog restarted for this root can be found and stopped by identity,
    never by a broad process kill.
    """
    out: list[tuple[int, str | None]] = []
    root_str = str(root)
    try:
        entries = os.listdir("/proc")
    except OSError:
        return out
    for entry in entries:
        if not entry.isdigit():
            continue
        try:
            cmdline = Path(f"/proc/{entry}/cmdline").read_bytes().decode(errors="replace")
        except OSError:
            continue
        args = [a for a in cmdline.split("\0") if a]
        if len(args) >= 2 and os.path.basename(args[0]) == "sheafd" and "run" in args and "--root" in args:
            idx = args.index("--root")
            if idx + 1 < len(args) and args[idx + 1] == root_str:
                pid = int(entry)
                out.append((pid, proc_start_identity(pid)))
    return out


def stop_pid_identity(pid: int, start_identity: str | None) -> bool:
    """SIGTERM *pid* only while its start identity still matches.

    A recycled PID (identity mismatch) is never signalled, so cleanup can
    only stop the exact process it observed.
    """
    current = proc_start_identity(pid)
    if start_identity is not None and current != start_identity:
        return False
    try:
        os.kill(pid, signal.SIGTERM)
        return True
    except (ProcessLookupError, PermissionError):
        return False


# --------------------------------------------------------------------------
# Repo population for scaled performance fixtures.
# --------------------------------------------------------------------------


def populate_repo(
    root: Path,
    n_files: int,
    subdir: str = "src",
    lines_per_file: int = 20,
    pattern: str = "fn item_{i}: i32 = {i};",
) -> int:
    """Create *n_files* deterministic text files under *root/subdir*."""
    base = root / subdir
    base.mkdir(parents=True, exist_ok=True)
    made = 0
    for i in range(n_files):
        path = base / f"file_{i:06d}.rs"
        body = "\n".join(pattern.format(i=i) for _ in range(lines_per_file)) + "\n"
        path.write_text(body)
        made += 1
    return made


# --------------------------------------------------------------------------
# Timing + reporting helpers.
# --------------------------------------------------------------------------


def timed(fn: Callable[[], Any]) -> tuple[Any, float]:
    """Run *fn*, returning ``(result, elapsed_seconds)`` using monotonic time."""
    start = time.monotonic()
    result = fn()
    return result, time.monotonic() - start


def read_rss_kb(pid: int) -> int | None:
    """Current RSS of *pid* in KiB from /proc/<pid>/status, or None."""
    try:
        text = Path(f"/proc/{pid}/status").read_text()
    except OSError:
        return None
    for line in text.splitlines():
        if line.startswith("VmRSS:"):
            try:
                return int(line.split()[1])
            except (IndexError, ValueError):
                return None
    return None


def report_summary(results: Iterable[CheckResult]) -> str:
    """Human-readable summary table for --summary-only runs."""
    lines = [f"{'name':<34}{'status':<26}{'measured':>12}{'budget':>12}  detail"]
    lines.append("-" * 110)
    for r in results:
        measured = f"{r.measured:g}{r.unit}" if r.measured is not None else "-"
        budget = f"{r.budget:g}{r.unit}" if r.budget is not None else "-"
        lines.append(f"{r.name:<34}{r.status.value:<26}{measured:>12}{budget:>12}  {r.detail}")
    return "\n".join(lines)


def report_json(results: Iterable[CheckResult], meta: dict[str, Any], path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps(
            {"meta": meta, "results": [r.to_dict() for r in results]}, indent=2
        )
        + "\n"
    )
