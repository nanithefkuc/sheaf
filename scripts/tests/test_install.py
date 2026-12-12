"""Publication-safety tests for the v2 staging installer (install.sh).

Every test runs the REAL install.sh against temporary fixture programs in
isolated ``tmp_path`` directories. Nothing here targets the live development
tree, the installed v1 store, or any real service: the fixture binaries only
report a chosen ``--version`` and are a normal test fixture, never a product
mock. PATH shims (``date``, ``python3``, ``mktemp``, ``systemctl``) are
deterministic fixtures confined to each test's temp dir.

Run on the verification host with:

    pytest scripts/tests/test_install.py

(Not executed on the control-plane host; see the phase contract U1.)
"""

from __future__ import annotations

import os
import shutil
import stat
import subprocess
import tempfile
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
INSTALL_SH = REPO_ROOT / "install.sh"

V2_BINARIES = ("sheaf", "sheafd", "sheaf-mcp")
FIXED_DATE = "20260101000000"
FIXED_STAGE_SUFFIX = "QwErTy12"


# ---- helpers -----------------------------------------------------------------

def _sh_quote(s: str) -> str:
    return "'" + s.replace("'", "'\\''") + "'"


def _write_exe(path: Path, body: str) -> None:
    path.write_text(body)
    path.chmod(0o755)


def _version_fixture(dirpath: Path, name: str, version: str) -> Path:
    path = dirpath / name
    _write_exe(path, f'#!/bin/sh\nif [ "$1" = "--version" ]; then echo "{version}"; exit 0; fi\nexit 0\n')
    return path


def _failing_version_fixture(dirpath: Path, name: str) -> Path:
    path = dirpath / name
    _write_exe(path, '#!/bin/sh\nif [ "$1" = "--version" ]; then echo "simulated failure" >&2; exit 3; fi\nexit 0\n')
    return path


def _malformed_version_fixture(dirpath: Path, name: str) -> Path:
    path = dirpath / name
    _write_exe(path, '#!/bin/sh\nif [ "$1" = "--version" ]; then echo "build potato"; exit 0; fi\nexit 0\n')
    return path


def make_set(dirpath: Path, version: str = "0.9.0", *, broken: str | None = None) -> Path:
    """Create a fixture binary set; ``broken`` injects one consumer-visible defect."""
    dirpath.mkdir(parents=True, exist_ok=True)
    for name in V2_BINARIES:
        _version_fixture(dirpath, name, version)
    if broken == "missing":
        (dirpath / "sheaf-mcp").unlink()
    elif broken == "version-fail":
        _failing_version_fixture(dirpath, "sheaf-mcp")
    elif broken == "mismatch":
        _version_fixture(dirpath, "sheaf-mcp", "9.9.9")
    elif broken == "malformed":
        _malformed_version_fixture(dirpath, "sheaf-mcp")
    elif broken is not None:
        raise AssertionError(f"unknown broken kind: {broken}")
    return dirpath


def run_install(args: list[str], *, path_dirs: list[Path] | None = None,
                env_extra: dict[str, str] | None = None) -> subprocess.CompletedProcess[str]:
    env = os.environ.copy()
    env.pop("SHEAF_EXPECTED_VERSION", None)
    env.pop("SHEAF_TEST_FSYNC_FAIL_AT", None)
    if path_dirs:
        env["PATH"] = os.pathsep.join([str(p) for p in path_dirs] + [env.get("PATH", "")])
    if env_extra:
        env.update(env_extra)
    return subprocess.run(
        ["bash", str(INSTALL_SH), *args],
        capture_output=True, text=True, env=env, timeout=120,
    )


def visible_sets(prefix: Path) -> list[Path]:
    sets_dir = prefix / "sets"
    if not sets_dir.is_dir():
        return []
    return sorted(p for p in sets_dir.iterdir() if not p.name.startswith("."))


def assert_complete_set(target: Path, version: str) -> None:
    assert target.is_dir(), f"{target} is not a directory"
    assert sorted(p.name for p in target.iterdir()) == sorted(V2_BINARIES)
    for name in V2_BINARIES:
        binary = target / name
        assert binary.is_file()
        assert binary.stat().st_mode & stat.S_IXUSR, f"{name} is not executable"
        out = subprocess.run([str(binary), "--version"], capture_output=True, text=True, timeout=30)
        assert out.returncode == 0
        assert out.stdout.strip() == version


# ---- PATH shims ---------------------------------------------------------------

@pytest.fixture
def date_shim(tmp_path: Path):
    """A ``date`` that always reports one fixed second, ahead of the real one."""
    shim_dir = tmp_path / "date-shim"
    shim_dir.mkdir()
    real_date = shutil.which("date")
    assert real_date, "date is required for the deterministic date shim"
    body = (
        "#!/bin/sh\n"
        'if [ "$1" = "-u" ]; then\n'
        f"  printf '%s\\n' '{FIXED_DATE}'\n"
        "  exit 0\n"
        "fi\n"
        f"exec {_sh_quote(real_date)} \"$@\"\n"
    )
    _write_exe(shim_dir / "date", body)
    return shim_dir


@pytest.fixture
def fsync_shim(tmp_path: Path):
    """A ``python3`` wrapper that can fail fsync-helper calls after the Nth call.

    install.sh's only python3 users are the fsync helpers, so the wrapper fails
    every call once the counter reaches ``SHEAF_TEST_FSYNC_FAIL_AT`` and
    otherwise delegates to the real interpreter. Returns (shim_dir, counter).
    """
    shim_dir = tmp_path / "fsync-shim"
    shim_dir.mkdir()
    real_py = shutil.which("python3")
    assert real_py, "python3 is required for fsync failure injection"
    counter = tmp_path / "fsync-count"
    counter.write_text("0")
    wrapper = shim_dir / "python3"
    body = (
        "#!/bin/sh\n"
        "n=$(( $(cat __COUNTER__ 2>/dev/null || echo 0) + 1 ))\n"
        "printf '%s\\n' \"$n\" > __COUNTER__\n"
        'if [ "$n" -ge "${SHEAF_TEST_FSYNC_FAIL_AT:-999999}" ]; then\n'
        '  echo "injected fsync failure" >&2\n'
        "  exit 1\n"
        "fi\n"
        'exec __REAL_PY__ "$@"\n'
    )
    body = body.replace("__COUNTER__", _sh_quote(str(counter)))
    body = body.replace("__REAL_PY__", _sh_quote(real_py))
    _write_exe(wrapper, body)
    return shim_dir, counter


# ---- 1. same-timestamp publications never remove the old set ------------------

def test_back_to_back_publications_same_timestamp_preserve_old_set(tmp_path: Path, date_shim: Path) -> None:
    prefix = tmp_path / "prefix"
    src = make_set(tmp_path / "src")

    first = run_install(["--prefix", prefix, "--from", src], path_dirs=[date_shim])
    assert first.returncode == 0, first.stdout + first.stderr
    current = prefix / "bin" / "current"
    assert current.is_symlink()
    old_target = current.resolve()
    assert_complete_set(old_target, "0.9.0")
    old_bytes = {name: (old_target / name).read_bytes() for name in V2_BINARIES}
    assert len(visible_sets(prefix)) == 1

    # second publication in the SAME fixed second: setids collide, but the
    # old live set must survive and both sets must be complete
    second = run_install(["--prefix", prefix, "--from", src], path_dirs=[date_shim])
    assert second.returncode == 0, second.stdout + second.stderr

    assert old_target.is_dir(), "the old set was removed by the second publication"
    for name in V2_BINARIES:
        assert (old_target / name).read_bytes() == old_bytes[name]

    sets = visible_sets(prefix)
    assert len(sets) == 2, f"expected two distinct versioned sets, got {sets}"
    new_target = current.resolve()
    assert new_target != old_target
    assert new_target in sets and old_target in sets
    assert_complete_set(new_target, "0.9.0")
    # no leftover staging dirs from successful runs
    assert all(not p.name.startswith(".sheaf-stage") for p in (prefix / "sets").iterdir())


# ---- 2. fsync failures are fatal, never a fake success ------------------------

def test_fsync_failure_before_pointer_keeps_existing_current(tmp_path: Path, fsync_shim) -> None:
    shim_dir, counter = fsync_shim
    prefix = tmp_path / "prefix"
    src = make_set(tmp_path / "src")

    ok = run_install(["--prefix", prefix, "--from", src])
    assert ok.returncode == 0, ok.stdout + ok.stderr
    current = prefix / "bin" / "current"
    old_target = current.resolve()
    old_bytes = {name: (old_target / name).read_bytes() for name in V2_BINARIES}

    # fail EVERY fsync call: the first one is the staged-set tree fence, which
    # happens before the pointer switch
    counter.write_text("0")
    fail = run_install(
        ["--prefix", prefix, "--from", src],
        path_dirs=[shim_dir],
        env_extra={"SHEAF_TEST_FSYNC_FAIL_AT": "1"},
    )
    assert fail.returncode != 0
    combined = fail.stdout + fail.stderr
    assert "published set" not in fail.stdout
    assert "done." not in fail.stdout

    # the existing current is unchanged, complete and usable
    assert current.resolve() == old_target
    for name in V2_BINARIES:
        assert (old_target / name).read_bytes() == old_bytes[name]
    assert_complete_set(current, "0.9.0")
    # no new visible set was published
    assert len(visible_sets(prefix)) == 1


def test_fsync_failure_after_pointer_reports_uncertain(tmp_path: Path, fsync_shim) -> None:
    shim_dir, counter = fsync_shim
    prefix = tmp_path / "prefix"
    src = make_set(tmp_path / "src")

    ok = run_install(["--prefix", prefix, "--from", src])
    assert ok.returncode == 0, ok.stdout + ok.stderr
    current = prefix / "bin" / "current"
    old_target = current.resolve()

    # helper call order on a warm prefix: 1=fsync_tree(stage),
    # 2=fsync_dir(sets), [pointer switch], 3=fsync_dir(bin).
    # Failing call 3 is AFTER bin/current was switched.
    counter.write_text("0")
    fail = run_install(
        ["--prefix", prefix, "--from", src],
        path_dirs=[shim_dir],
        env_extra={"SHEAF_TEST_FSYNC_FAIL_AT": "3"},
    )
    assert fail.returncode != 0
    combined = fail.stdout + fail.stderr
    assert "UNCERTAIN" in combined, "a post-pointer fence failure must be reported as publication-uncertain"
    assert "published set" not in fail.stdout, "no success may be claimed after an uncertain publication"

    # honest state: the pointer really moved, the new set is on disk complete,
    # and the old set was not deleted
    new_target = current.resolve()
    assert new_target != old_target
    assert_complete_set(new_target, "0.9.0")
    assert old_target.is_dir()
    assert_complete_set(old_target, "0.9.0")


@pytest.mark.parametrize("fail_at", [4, 5])
def test_fsync_failure_ancestor_fence_reports_uncertain(tmp_path: Path, fsync_shim, fail_at: int) -> None:
    """Cold deep prefix: python3 helper calls are 1=fsync_tree(stage),
    2=fsync_dir(sets), [pointer switch], 3=fsync_dir(bin), then the NEW_DIRS
    ancestor fence bottom-up (4=prefix, 5..=ancestors). Failing call 4+ must
    propagate explicitly: non-zero + UNCERTAIN, never a hidden error or a
    fake success, and the switched pointer is described honestly."""
    shim_dir, counter = fsync_shim
    # a/b/c/prefix do not exist, so the whole chain is fenced after the switch
    prefix = tmp_path / "a" / "b" / "c" / "prefix"
    src = make_set(tmp_path / "src", "0.9.0")

    counter.write_text("0")
    fail = run_install(
        ["--prefix", prefix, "--from", src],
        path_dirs=[shim_dir],
        env_extra={"SHEAF_TEST_FSYNC_FAIL_AT": str(fail_at)},
    )
    assert fail.returncode != 0
    combined = fail.stdout + fail.stderr
    assert "UNCERTAIN" in combined, (
        f"an ancestor-fence fsync failure (helper call {fail_at}) after the "
        "pointer switch must be reported as publication-uncertain"
    )
    assert "published set" not in fail.stdout, "no success may be claimed after an uncertain publication"
    assert "done." not in fail.stdout

    # honest state: the pointer really moved to a complete set on disk
    current = prefix / "bin" / "current"
    assert current.is_symlink()
    assert_complete_set(current.resolve(), "0.9.0")


# ---- 3. invalid sets refuse publication ---------------------------------------

@pytest.mark.parametrize("broken", ["missing", "version-fail", "mismatch", "malformed"])
def test_invalid_sets_refuse_publication(tmp_path: Path, broken: str) -> None:
    prefix = tmp_path / "prefix"
    good = make_set(tmp_path / "good", "0.9.0")
    ok = run_install(["--prefix", prefix, "--from", good])
    assert ok.returncode == 0, ok.stdout + ok.stderr
    current = prefix / "bin" / "current"
    old_target = current.resolve()
    old_bytes = {name: (old_target / name).read_bytes() for name in V2_BINARIES}

    bad = make_set(tmp_path / "bad", "0.9.0", broken=broken)
    fail = run_install(["--prefix", prefix, "--from", bad])
    assert fail.returncode != 0
    combined = fail.stdout + fail.stderr
    assert "published set" not in combined
    assert "done." not in fail.stdout

    # existing current untouched, complete, still usable
    assert current.resolve() == old_target
    for name in V2_BINARIES:
        assert (old_target / name).read_bytes() == old_bytes[name]
    assert_complete_set(current, "0.9.0")
    assert len(visible_sets(prefix)) == 1


# ---- 4. foreign artifacts are never removed ------------------------------------

def test_foreign_stage_and_temp_symlinks_never_removed(tmp_path: Path) -> None:
    prefix = tmp_path / "prefix"
    sets_dir = prefix / "sets"
    bin_dir = prefix / "bin"
    sets_dir.mkdir(parents=True)
    bin_dir.mkdir(parents=True)

    # leftovers of a foreign process / an older buggy installer
    foreign_stage = sets_dir / ".staging-4242"
    foreign_stage.mkdir()
    (foreign_stage / "sheaf").write_bytes(b"foreign")
    foreign_tmp = bin_dir / ".current.tmp-4242"
    foreign_tmp.symlink_to("../sets/whatever")
    existing_set = sets_dir / "0.1.0-20200101000000"
    existing_set.mkdir()
    for name in V2_BINARIES:
        (existing_set / name).write_bytes(b"old")
        (existing_set / name).chmod(0o755)

    src = make_set(tmp_path / "src", "0.9.0")
    res = run_install(["--prefix", prefix, "--from", src])
    assert res.returncode == 0, res.stdout + res.stderr

    # foreign artifacts untouched
    assert foreign_stage.is_dir() and (foreign_stage / "sheaf").read_bytes() == b"foreign"
    assert foreign_tmp.is_symlink() and os.readlink(foreign_tmp) == "../sets/whatever"
    assert existing_set.is_dir()
    for name in V2_BINARIES:
        assert (existing_set / name).read_bytes() == b"old"

    # the new set published alongside, pointer moved to it
    assert current_target(prefix) != existing_set
    assert_complete_set(current_target(prefix), "0.9.0")
    assert len(visible_sets(prefix)) == 2


def test_colliding_final_is_refused_not_replaced(tmp_path: Path, date_shim: Path) -> None:
    """A deterministic mktemp forces a final-name collision; it must be refused."""
    shim_dir = tmp_path / "collision-shim"
    shim_dir.mkdir()
    real_mktemp = shutil.which("mktemp")
    assert real_mktemp, "mktemp is required for the deterministic collision shim"
    body = (
        "#!/bin/sh\n"
        'if [ "$1" = "-d" ]; then\n'
        '  tmpl="$2"\n'
        "  out=\"${tmpl%XXXXXXXXXX}__SUFFIX__\"\n"
        '  mkdir "$out" || exit 1\n'
        "  printf '%s\\n' \"$out\"\n"
        "  exit 0\n"
        "fi\n"
        f"exec {_sh_quote(real_mktemp)} \"$@\"\n"
    )
    _write_exe(shim_dir / "mktemp", body.replace("__SUFFIX__", FIXED_STAGE_SUFFIX))
    # date shim lives in its own dir; combine both on PATH
    date_only = tmp_path / "date-shim-dir"
    date_only.mkdir()
    real_date = shutil.which("date")
    assert real_date
    _write_exe(
        date_only / "date",
        "#!/bin/sh\n"
        'if [ "$1" = "-u" ]; then\n'
        f"  printf '%s\\n' '{FIXED_DATE}'\n"
        "  exit 0\n"
        "fi\n"
        f"exec {_sh_quote(real_date)} \"$@\"\n",
    )

    prefix = tmp_path / "prefix"
    colliding_final = prefix / "sets" / f"0.9.0-{FIXED_DATE}-{FIXED_STAGE_SUFFIX}"
    colliding_final.mkdir(parents=True)
    (colliding_final / "KEEP").write_text("do not touch")

    src = make_set(tmp_path / "src", "0.9.0")
    res = run_install(
        ["--prefix", prefix, "--from", src],
        path_dirs=[shim_dir, date_only],
    )
    assert res.returncode != 0
    combined = res.stdout + res.stderr
    assert "already exists" in combined, "the collision must be refused explicitly"
    assert "published set" not in res.stdout

    # the existing set is untouched; no pointer was switched
    assert (colliding_final / "KEEP").read_text() == "do not touch"
    assert sorted(p.name for p in colliding_final.iterdir()) == ["KEEP"]
    assert not (prefix / "bin" / "current").exists()


# ---- 5. normalized protected prefixes refuse before writing --------------------

def test_protected_prefixes_refused_after_normalization(tmp_path: Path) -> None:
    src = make_set(tmp_path / "src", "0.9.0")
    alias = tmp_path / "usr-alias"
    alias.symlink_to("/usr")

    cases = [
        # symlink alias resolving to a protected system dir
        (str(alias), "refusing to stage into system dir"),
        (str(alias / "lib"), "refusing to stage into system dir"),
        # lexical trick: <tmpdir>/../etc normalizes to /etc (a string-based
        # guard would miss it; normalization must catch it)
        (os.path.join(tempfile.gettempdir(), "..", "etc"), "refusing to stage into system dir"),
    ]
    for bad_prefix, expected in cases:
        res = run_install(["--prefix", bad_prefix, "--from", src])
        assert res.returncode != 0, f"prefix {bad_prefix!r} was not refused"
        assert expected in res.stderr, res.stderr
        assert "published set" not in res.stdout

    # same refusal for the cutover install dir
    res = run_install(
        ["--cutover-after-dogfood", "--install-dir", str(alias), "--from", src],
    )
    assert res.returncode != 0
    assert "refusing cutover into system dir" in res.stderr


# ---- 6. service restart is explicit, and failure is fatal ----------------------

def test_restart_service_without_cutover_is_refused(tmp_path: Path) -> None:
    src = make_set(tmp_path / "src", "0.9.0")
    res = run_install(["--from", src, "--restart-service"])
    assert res.returncode != 0
    assert "--restart-service is only valid together with" in res.stderr


def test_restart_failure_is_fatal_not_complete(tmp_path: Path) -> None:
    shim_dir = tmp_path / "systemctl-shim"
    shim_dir.mkdir()
    _write_exe(
        shim_dir / "systemctl",
        '#!/bin/sh\necho "systemctl: simulated failure (test fixture)" >&2\nexit 1\n',
    )
    target = tmp_path / "cutover-target"
    src = make_set(tmp_path / "src", "0.9.0")

    res = run_install(
        ["--cutover-after-dogfood", "--install-dir", str(target), "--from", src, "--restart-service"],
        path_dirs=[shim_dir],
    )
    assert res.returncode != 0
    combined = res.stdout + res.stderr
    assert "NOT complete" in combined
    assert "cutover published" not in res.stdout
    assert "sheafd.service restarted." not in res.stdout


def current_target(prefix: Path) -> Path:
    current = prefix / "bin" / "current"
    assert current.is_symlink()
    return current.resolve()