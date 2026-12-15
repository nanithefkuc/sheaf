# Sheaf v2 Windows Test Harness

Builds Windows (`x86_64-pc-windows-msvc`, or `aarch64-pc-windows-msvc` via
`CARGO_XWIN_TARGET`) test binaries on Linux via `cargo-xwin`
(with static CRT linking `+crt-static` via `.cargo/config.toml` so binaries
run on clean base Windows 11 without VC++ Redistributable installed) and runs them
on Windows 11 strictly from a local **NTFS** volume.

## Covered Crates (All 9 Workspace Crates)

- `sheaf-core`
- `sheaf-oracle`
- `sheaf-conformance`
- `sheaf-store` (including `tests/windows_ntfs.rs`)
- `sheaf-protocol` (including `pipe_windows` tests)
- `sheaf-capture`
- `sheafd` (including `tests/windows_ipc.rs`)
- `sheaf-mcp` (including Windows pipe stdio roundtrip tests)
- `sheaf-cli` (including Windows NTFS init/offline/pipe tests)

## 1. Cross-compile on Linux

```bash
./tools/windows/build-tests.sh
# Or for Windows on ARM64:
CARGO_XWIN_TARGET=aarch64-pc-windows-msvc ./tools/windows/build-tests.sh
```

The first invocation downloads the Windows MSVC/SDK sysroot into `~/.cache/cargo-xwin`.
Test executables, golden fixtures, and SHA-256 checksums are emitted to:

- `target/windows-test-bundle/<bundle-id>/bins/`
- `target/windows-test-bundle/<bundle-id>/fixtures/sheaf-store-golden/`
- `target/windows-test-bundle/<bundle-id>/manifest.json`
- `target/windows-test-bundle/latest` (symlink to `<bundle-id>`)

## 2. Run on Windows 11 (Local NTFS)

Pass the bundle path (e.g. inside a WinBoat Samba mount `\\host.lan\Data\...` or copied over RDP/OpenSSH):

```powershell
powershell -ExecutionPolicy Bypass -File \\host.lan\Data\Projects\sheaf\tools\windows\run-tests.ps1 `
  -BundleDir \\host.lan\Data\Projects\sheaf\target\windows-test-bundle\<bundle-id> `
  -ResultsOut \\host.lan\Data\Projects\sheaf\target\windows-test-bundle\latest-results.json
```

Options:

- `-WorkRoot <path>` (default: `$env:LOCALAPPDATA\sheaf-win-test`): must reside on a local `NTFS` drive; UNC/network shares and non-NTFS volumes are refused.
- `-TimeoutSeconds <n>` (default: `180`): per-binary hard timeout.
- `-ResultsOut <path>` (optional): copies `results.json` to an external/shared path after completion.

The runner copies the bundle into `$WorkRoot\<run-id>\bundle`, verifies every
`.exe` SHA-256 hash against `manifest.json`, sets `TEMP`, `TMP`, and
`SHEAF_GOLDEN_DIR` to local NTFS, executes each binary sequentially
(`--test-threads=1`), and writes logs plus `results.json` under
`$WorkRoot\<run-id>\`.
