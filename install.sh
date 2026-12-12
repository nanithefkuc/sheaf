#!/usr/bin/env bash
#
# Sheaf v2 staging installer.
#
# Publishes the v2 binary set (sheaf, sheafd, sheaf-mcp) TOGETHER, atomically,
# under a dedicated staging prefix. By default it NEVER touches the installed
# v1. Replacing an installed v1 inside a shared bin directory is refused until
# a safe whole-set migration exists (see --cutover-after-dogfood below).
#
# Publication is all-or-nothing for a dedicated prefix: the whole set is placed
# in a versioned set directory (sets/<id>) and a SINGLE atomic symlink switch
# (bin/current -> sets/<id>) makes it visible; every file and directory is
# fsynced and EVERY copy/fsync/rename failure aborts non-zero -- there is no
# best-effort fallback. Per-binary moves are never claimed atomic, and a
# shared bin directory is never mutated in place.
#
# This script is a deliverable; it is not run by any worker.
#
#   ./install.sh                       # stage into target/sheaf-v2 (default)
#   ./install.sh --prefix /path        # stage into a chosen dedicated prefix
#   ./install.sh --cutover-after-dogfood [--install-dir DIR] [--restart-service]
#
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
V2_BINARIES=(sheaf sheafd sheaf-mcp)

PREFIX=""
FROM_DIR=""
PROFILE="release"
DO_BUILD=0
CUTOVER=0
INSTALL_DIR=""
RESTART_SERVICE=0
SET_VERSION=""

log()  { printf '%s\n' "$*"; }
die()  { printf 'error: %s\n' "$*" >&2; exit 1; }

usage() {
  cat <<'USAGE'
Usage: install.sh [options]

Publish the v2 binary set (sheaf, sheafd, sheaf-mcp) together and atomically
under a dedicated prefix. Never overwrites the installed v1 by default.

Options:
  --prefix DIR            Dedicated staging destination (default: <repo>/target/sheaf-v2).
  --from DIR              Directory holding pre-built v2 binaries
                          (default: scan <repo>/target/<profile>, then target/debug).
  --profile NAME          Build profile to scan: release|debug (default: release).
  --build                 Run `cargo build --release` first (opt-in; compiles).
  --cutover-after-dogfood Acknowledge the TWO-WEEK dogfood gate (design §9 Phase 1.5)
                          and publish the set to --install-dir. Refuses to mutate an
                          existing shared bin directory: a safe whole-set migration is
                          not implemented and per-binary moves are not atomic.
  --install-dir DIR       Cutover destination prefix (default: ~/.local/share/sheaf-staged,
                          matching deploy/sheafd.service SHEAF_PREFIX). Must be dedicated/empty.
  --restart-service       With --cutover-after-dogfood: `systemctl --user restart sheafd.service`.
                          A failed restart is fatal (cutover is not reported complete).
  -h, --help              This message.

The set is published as sets/<id>/ plus a single bin/current symlink switch;
all files and directories are fsynced and every copy/fsync/rename failure
exits non-zero (a durability failure after the symlink switch is reported as
publication-uncertain, never as success). Exit is non-zero if the safe binary
set is incomplete or versions are missing/mismatched; a partial or mixed set
is never published. SHEAF_EXPECTED_VERSION, if set, must match the set
version. Prefix/install-dir paths are canonicalized (realpath) before the
system-directory guards.
USAGE
}

# ---- parse args ------------------------------------------------------------
while [ "$#" -gt 0 ]; do
  case "$1" in
    --prefix)                 PREFIX="${2:-}"; [ -n "$PREFIX" ] || die "--prefix needs a value"; shift 2 ;;
    --from)                   FROM_DIR="${2:-}"; [ -n "$FROM_DIR" ] || die "--from needs a value"; shift 2 ;;
    --profile)                PROFILE="${2:-}"; [ -n "$PROFILE" ] || die "--profile needs a value"; shift 2 ;;
    --build)                  DO_BUILD=1; shift ;;
    --cutover-after-dogfood)  CUTOVER=1; shift ;;
    --install-dir)            INSTALL_DIR="${2:-}"; [ -n "$INSTALL_DIR" ] || die "--install-dir needs a value"; shift 2 ;;
    --restart-service)        RESTART_SERVICE=1; shift ;;
    -h|--help)                usage; exit 0 ;;
    *)                        usage >&2; die "unknown argument: $1" ;;
  esac
done

[ "$PROFILE" = "release" ] || [ "$PROFILE" = "debug" ] || die "--profile must be release or debug"
if [ "$RESTART_SERVICE" = 1 ] && [ "$CUTOVER" != 1 ]; then
  die "--restart-service is only valid together with --cutover-after-dogfood"
fi

# ---- optional build (opt-in; compiles) ------------------------------------
if [ "$DO_BUILD" = 1 ]; then
  command -v cargo >/dev/null 2>&1 || die "--build requested but cargo is not on PATH"
  log "building v2 release binaries (cargo build --release)..."
  ( cd "$REPO_ROOT" && cargo build --release )
fi

# ---- resolve source binaries ----------------------------------------------
SRC_DIR=""
resolve_source() {
  if [ -n "$FROM_DIR" ]; then SRC_DIR="$FROM_DIR"; return; fi
  local candidates=("$REPO_ROOT/target/$PROFILE")
  [ "$PROFILE" = "release" ] && candidates+=("$REPO_ROOT/target/debug")
  for c in "${candidates[@]}"; do
    if [ -x "$c/sheaf" ] || [ -x "$c/sheafd" ] || [ -x "$c/sheaf-mcp" ]; then SRC_DIR="$c"; return; fi
  done
  SRC_DIR=""
}
resolve_source

verify_source_set() {
  local dir="$1" missing=() b
  for b in "${V2_BINARIES[@]}"; do
    [ -x "$dir/$b" ] || missing+=("$b")
  done
  if [ "${#missing[@]}" -gt 0 ]; then
    die "incomplete v2 binary set in $dir: missing ${missing[*]}. A partial set is never published."
  fi
}

# ---- version validation (fail on missing/mismatched --version) ------------
check_versions() {
  local dir="$1" b out ver ref=""
  for b in "${V2_BINARIES[@]}"; do
    if ! out="$("$dir/$b" --version 2>/dev/null)"; then
      die "$dir/$b --version failed (non-zero exit); cannot validate the safe binary set"
    fi
    out="$(printf '%s' "$out" | head -n1 | tr -d '\r' || true)"
    [ -n "$out" ] || die "$dir/$b --version produced no output; cannot validate the safe binary set"
    ver="$(printf '%s' "$out" | grep -oE '[0-9]+\.[0-9]+\.[0-9]+[A-Za-z0-9.+-]*' | head -n1 || true)"
    [ -n "$ver" ] || die "$dir/$b --version output has no semantic version ('$out'); refusing to publish an unversioned set"
    if [ -z "$ref" ]; then
      ref="$ver"
    elif [ "$ver" != "$ref" ]; then
      die "version mismatch in the v2 binary set: $b reports '$ver' but the set reference is '$ref'; refusing to publish a mixed set"
    fi
  done
  if [ -n "${SHEAF_EXPECTED_VERSION:-}" ] && [ "$ref" != "$SHEAF_EXPECTED_VERSION" ]; then
    die "v2 binary set reports version '$ref' but SHEAF_EXPECTED_VERSION='$SHEAF_EXPECTED_VERSION' was required"
  fi
  SET_VERSION="$ref"
  log "  binary set version: $ref"
}

# ---- fsync helpers (durability of the published set) ----------------------
# Every fsync error propagates and aborts the run non-zero: there is no
# best-effort fallback, so the fsynced claim is real.
fsync_dir() {
  python3 - "$1" <<'PY'
import os, sys
fd = os.open(sys.argv[1], os.O_RDONLY)
try:
    os.fsync(fd)
finally:
    os.close(fd)
PY
}
fsync_tree() {
  python3 - "$@" <<'PY'
import os, sys
for root in sys.argv[1:]:
    for dirpath, _dirs, files in os.walk(root):
        for f in files:
            fd = os.open(os.path.join(dirpath, f), os.O_RDONLY)
            try:
                os.fsync(fd)
            finally:
                os.close(fd)
        fd = os.open(dirpath, os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
PY
}

# ---- tracked directory creation --------------------------------------------
# Directories created for the prefix chain / sets / bin need their entries
# fenced before publication can be claimed durable. NEW_DIRS records them in
# creation order (shallowest first); fencing walks the list bottom-up.
NEW_DIRS=()
mkdir_tracked() {
  local d="$1" chain=() i
  while [ ! -d "$d" ]; do
    chain+=("$d")
    d="$(dirname "$d")"
  done
  for (( i=${#chain[@]}-1; i>=0; i-- )); do
    mkdir "${chain[$i]}" || die "cannot create directory ${chain[$i]}"
    NEW_DIRS+=("${chain[$i]}")
  done
}

# ---- atomic whole-set publication (dedicated prefix only) -----------------
# Publishes sets/<setid>-<unique-suffix> and switches bin/current to it with
# a single mv -T. An existing set, a foreign staging dir and a foreign temp
# symlink are NEVER removed or replaced; a collision is refused. Every
# copy/fsync/rename error aborts non-zero. Before the pointer switch the old
# current stays fully usable; after it, a fence failure is reported as
# publication-uncertain, never as success.
publish_set_atomic() {
  local src_dir="$1" prefix="$2" setid="$3"
  mkdir_tracked "$prefix"
  local sets_dir="$prefix/sets" bin_dir="$prefix/bin"
  mkdir_tracked "$sets_dir"
  mkdir_tracked "$bin_dir"

  # unique, exclusive stage; a foreign stage name is never touched
  local stage b
  stage="$(mktemp -d "$sets_dir/.sheaf-stage.XXXXXXXXXX")" \
    || die "cannot create staging directory under $sets_dir"
  chmod 0755 "$stage"

  for b in "${V2_BINARIES[@]}"; do
    install -m 0755 "$src_dir/$b" "$stage/$b" \
      || { rm -rf "$stage"; die "copy failed for $b"; }
  done

  # validate the STAGED set too: a rebuild during copying cannot slip past
  verify_source_set "$stage"
  local src_version="$SET_VERSION"
  check_versions "$stage"
  if [ "$SET_VERSION" != "$src_version" ]; then
    rm -rf "$stage"
    die "staged set reports version '$SET_VERSION' but the source set reports '$src_version'; refusing to publish a mixed set"
  fi

  # fence the set data BEFORE the pointer switch; every error is fatal
  fsync_tree "$stage"

  # collision-resistant final name derived from the unique stage suffix;
  # finalize no-clobber: an existing final is never replaced or deleted
  local suffix="${stage##*.sheaf-stage.}"
  local final="$sets_dir/$setid-$suffix"
  mv -T -n "$stage" "$final" || die "cannot finalize staged set $stage -> $final"
  if [ -e "$stage" ]; then
    rm -rf "$stage"
    die "publication refused: $final already exists; the existing set is untouched (no-clobber)"
  fi
  fsync_dir "$sets_dir"                        # fence the finalized set entry

  # single atomic symlink switch: reserve a unique temp name with mktemp
  # (never an unknown .current.tmp-PID); mv -T replaces bin/current without
  # following a symlink destination
  local tmp_link
  tmp_link="$(mktemp "$bin_dir/.current.tmp.XXXXXXXXXX")" \
    || die "cannot reserve a temp symlink name in $bin_dir"
  ln -sf "../sets/$(basename "$final")" "$tmp_link" \
    || { rm -f "$tmp_link"; die "cannot create the publication symlink"; }
  if ! mv -T "$tmp_link" "$bin_dir/current"; then
    rm -f "$tmp_link"
    die "atomic publication switch failed; the existing bin/current is unchanged"
  fi

  # the pointer is replaced from here on: any fence failure below is a
  # publication-UNCERTAIN failure, never a success
  if ! fsync_dir "$bin_dir"; then
    die "publication UNCERTAIN: bin/current was switched to $final but the bin directory fsync failed; durability is NOT confirmed (set files remain on disk; re-run to republish)"
  fi
  # fence newly created ancestors (prefix chain), bottom-up, skipping the
  # directories already fenced above
  local i d
  for (( i=${#NEW_DIRS[@]}-1; i>=0; i-- )); do
    d="${NEW_DIRS[$i]}"
    if [ "$d" != "$sets_dir" ] && [ "$d" != "$bin_dir" ]; then
      if ! fsync_dir "$d"; then
        die "publication UNCERTAIN: bin/current was switched to $final but fencing directory $d failed; durability is NOT confirmed"
      fi
    fi
  done
  log "published set '$setid' atomically: $bin_dir/current -> $final"
}

# refuse to mutate an existing shared/foreign bin directory in place
assert_cutover_target_safe() {
  local d="$1"
  [ ! -e "$d" ] && return 0
  if [ -d "$d/sets" ] || [ -L "$d/bin/current" ] || [ -L "$d/current" ]; then return 0; fi
  if [ -n "$(ls -A "$d" 2>/dev/null)" ]; then
    die "refusing cutover into existing directory '$d': a safe atomic whole-set migration is not implemented, and per-binary replacement in a shared bin directory is NOT all-or-nothing. Use a dedicated prefix (--prefix / --install-dir), or implement the safe migration first."
  fi
}

make_setid() {
  local v
  v="$(printf '%s' "$SET_VERSION" | tr -c 'A-Za-z0-9._-' '-')"
  printf '%s-%s' "$v" "$(date -u +%Y%m%d%H%M%S)"
}

# canonicalize a path BEFORE any protected-path guard: lexical tricks
# (/tmp/../usr) and symlink aliases must not bypass the system-prefix
# refusals. realpath -m (coreutils) normalizes missing components too.
normalize_path() {
  local p="$1"
  command -v realpath >/dev/null 2>&1 || die "realpath is required to normalize prefix/install-dir paths"
  p="$(realpath -m -- "$p")"
  if [ -e "$p" ]; then
    p="$(readlink -f -- "$p")" || die "cannot fully resolve $1"
  fi
  printf '%s' "$p"
}

# ---- mode selection --------------------------------------------------------
if [ "$CUTOVER" = 1 ]; then
  log "CUTOVER: --cutover-after-dogfood acknowledged (TWO-WEEK dogfood gate, design §9 Phase 1.5)."
  [ -n "$SRC_DIR" ] || die "no v2 binaries found; build them first (--build or --from)"
  verify_source_set "$SRC_DIR"
  check_versions "$SRC_DIR"
  target_dir="$(normalize_path "${INSTALL_DIR:-$HOME/.local/share/sheaf-staged}")"
  case "$target_dir" in
    /|/usr|/usr/*|/bin|/sbin|/etc) die "refusing cutover into system dir $target_dir" ;;
  esac
  assert_cutover_target_safe "$target_dir"
  setid="$(make_setid)"
  publish_set_atomic "$SRC_DIR" "$target_dir" "$setid"
  if [ "$RESTART_SERVICE" = 1 ]; then
    command -v systemctl >/dev/null 2>&1 || die "--restart-service requested but systemctl is not available"
    log "restarting sheafd.service (systemctl --user)..."
    systemctl --user restart sheafd.service || die "systemctl --user restart sheafd.service failed; cutover is NOT complete"
    log "sheafd.service restarted."
  else
    log "service NOT restarted (no --restart-service; none is done implicitly)."
  fi
  log "cutover published the v2 set to $target_dir."
  log "NOTE: replacing an installed v1 inside a shared PATH bin directory still requires"
  log "  a safe whole-set migration (not implemented); the installed v1 is untouched."
else
  if [ -z "$PREFIX" ]; then PREFIX="$REPO_ROOT/target/sheaf-v2"; fi
  PREFIX="$(normalize_path "$PREFIX")"
  case "$PREFIX" in
    /|/usr|/usr/*|/bin|/sbin|/etc) die "refusing to stage into system dir $PREFIX; staging is project-local." ;;
  esac
  [ -n "$SRC_DIR" ] || die "no v2 binaries found under $REPO_ROOT/target/$PROFILE (or target/debug); build them first (--build or --from)"
  verify_source_set "$SRC_DIR"
  check_versions "$SRC_DIR"
  setid="$(make_setid)"
  log "staging v2 set from $SRC_DIR into $PREFIX (installed v1 untouched)..."
  publish_set_atomic "$SRC_DIR" "$PREFIX" "$setid"
  log "staged. Run the staged v2 binaries, e.g.:"
  log "  $PREFIX/bin/current/sheaf   --root <repo> init"
  log "  $PREFIX/bin/current/sheafd  run --root <repo> --backend watcher"
  log "  $PREFIX/bin/current/sheaf   --root <repo> status --json"
  log "Or point the tooling at it: --prefix $PREFIX (resolves bin/current/<name>)."
  log "The watcher backend needs no CAP_SYS_ADMIN. FUSE/Tier F is opt-in."
fi

log "done."
