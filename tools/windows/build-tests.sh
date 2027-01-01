#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$ROOT"

TARGET="${CARGO_XWIN_TARGET:-x86_64-pc-windows-msvc}"
# Microsoft's VS 17 manifest broke xwin 0.23's lookup on Win11SDK_10.0.26100;
# default to Win11SDK_10.0.22621 unless overridden by caller.
export XWIN_SDK_VERSION="${XWIN_SDK_VERSION:-10.0.22621}"
# Base Windows 11 does not ship VCRUNTIME140.dll; match .cargo/config.toml so
# cargo-xwin links the MSVC CRT statically for whichever Windows target is active.
TARGET_ENV_KEY="$(printf '%s' "$TARGET" | tr '[:lower:]-' '[:upper:]_')"
RUSTFLAGS_VAR="CARGO_TARGET_${TARGET_ENV_KEY}_RUSTFLAGS"
if [[ -z "${!RUSTFLAGS_VAR:-}" ]]; then
  export "${RUSTFLAGS_VAR}=-C target-feature=+crt-static"
fi
BUNDLE_ID="${SHEAF_WIN_BUNDLE_ID:-$(date -u +%Y%m%dT%H%M%SZ)-${TARGET}}"
BUNDLE_ROOT="$ROOT/target/windows-test-bundle"
OUT_DIR="$BUNDLE_ROOT/$BUNDLE_ID"
BINS_DIR="$OUT_DIR/bins"
FIXTURES_DIR="$OUT_DIR/fixtures"
GOLDEN_SRC="$ROOT/crates/sheaf-store/tests/golden"
MESSAGES_FILE="$OUT_DIR/cargo-messages.jsonl"

mkdir -p "$BINS_DIR" "$FIXTURES_DIR"
if [[ ! -d "$GOLDEN_SRC" ]]; then
  echo "missing golden fixtures directory: $GOLDEN_SRC" >&2
  exit 1
fi
cp -R "$GOLDEN_SRC" "$FIXTURES_DIR/sheaf-store-golden"

echo "Cross-compiling Windows test binaries ($TARGET)..."
cargo xwin test \
  --target "$TARGET" \
  --no-run \
  --message-format=json-render-diagnostics \
  -p sheaf-core \
  -p sheaf-oracle \
  -p sheaf-conformance \
  -p sheaf-store \
  -p sheaf-protocol \
  -p sheaf-capture \
  -p sheafd \
  -p sheaf-mcp \
  -p sheaf-cli \
  >"$MESSAGES_FILE"

python3 - "$MESSAGES_FILE" "$BINS_DIR" "$OUT_DIR/manifest.json" "$BUNDLE_ID" "$TARGET" <<'PY'
import datetime
import hashlib
import json
import pathlib
import shutil
import sys

messages_path = pathlib.Path(sys.argv[1])
bins_dir = pathlib.Path(sys.argv[2])
manifest_path = pathlib.Path(sys.argv[3])
bundle_id = sys.argv[4]
target_triple = sys.argv[5]

seen_exes = set()
binaries = []

for line in messages_path.read_text(encoding="utf-8").splitlines():
    if not line.strip():
        continue
    msg = json.loads(line)
    if msg.get("reason") != "compiler-artifact":
        continue
    exe = msg.get("executable")
    profile = msg.get("profile") or {}
    if not exe or not profile.get("test") or not exe.endswith(".exe"):
        continue
    src = pathlib.Path(exe)
    if not src.is_file():
        raise SystemExit(f"missing test executable reported by cargo: {src}")
    if exe in seen_exes:
        continue
    seen_exes.add(exe)

    pkg_id = msg.get("package_id", "")
    pkg_name = (msg.get("target") or {}).get("name") or pkg_id
    # Extract crate name when package_id contains path+file://.../sheaf-foo#version
    crate_name = msg.get("package_id", "").split("/")[-1].split("#")[0] or pkg_name
    dst = bins_dir / src.name
    if dst.exists():
        raise SystemExit(f"duplicate test executable filename: {dst.name}")
    shutil.copy2(src, dst)

    h = hashlib.sha256()
    with dst.open("rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            h.update(chunk)

    binaries.append(
        {
            "crate": crate_name,
            "target": (msg.get("target") or {}).get("name"),
            "kind": (msg.get("target") or {}).get("kind", []),
            "path": f"bins/{dst.name}",
            "size_bytes": dst.stat().st_size,
            "sha256": h.hexdigest(),
        }
    )

if not binaries:
    raise SystemExit("no Windows test executables were produced")

binaries.sort(key=lambda item: (item["crate"], item["target"] or "", item["path"]))

manifest = {
    "schema": 1,
    "bundle_id": bundle_id,
    "target": target_triple,
    "created_utc": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    "binary_count": len(binaries),
    "fixtures": {
        "sheaf_golden_dir": "fixtures/sheaf-store-golden",
    },
    "binaries": binaries,
}
manifest_path.write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
print(f"Bundled {len(binaries)} Windows test executables -> {manifest_path.parent}")
PY

rm -f "$MESSAGES_FILE"
ln -sfn "$BUNDLE_ID" "$BUNDLE_ROOT/latest"
echo "Latest symlink: $BUNDLE_ROOT/latest -> $BUNDLE_ID"
