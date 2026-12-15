# Sheaf v2

Sheaf is a persistent, non-linear undo and overlay-view versioning system for
local development workspaces. It records worktree edits between Git commits so
you can selectively undo or redo individual changes without losing later work,
search across historical and undone text, and isolate experiments or subagents
in lightweight overlay Views.

For full architectural details, see [`Sheaf Design.md`](./Sheaf%20Design.md).

## Installation

Build and install the Sheaf v2 binary set (`sheaf`, `sheafd`, `sheaf-mcp`)
atomically into `~/.local/share/sheaf-staged`:

```bash
./install.sh --install --build
export PATH="$HOME/.local/share/sheaf-staged/bin/current:$PATH"
```

Or stage into a project-local or custom prefix:

```bash
./install.sh --build                  # stages into target/sheaf-v2/bin/current
./install.sh --prefix /path/to/prefix # stages into a dedicated prefix
```

`install.sh` publishes the full binary set atomically under a dedicated prefix
(`sets/<id>` plus a single `bin/current` symlink switch, with every file and
directory fsynced). It refuses to publish a partial or version-mismatched set
and never mutates a shared bin directory in place.

## Quick Start

Enroll a repository and start the local daemon:

```bash
sheaf init
sheaf daemon start
sheaf status
```

Key subcommands (all support `--json`; mutating commands support `--dry-run`):

- **Inspect & Search:** `status`, `log`, `diff`, `grep`, `doctor`, `recover`
- **History & Undo:** `chapter`, `undo`, `redo`, `rewind`, `branch`
- **Overlay Views & Verification:** `view` (`spawn`, `exec`, `diff`, `apply`, `drop`), `verify`
- **Git & Maintenance:** `commit`, `compact`, `gc`, `purge`
- **Daemon & FUSE:** `daemon` (`start`, `stop`, `status`), `up`, `down`

`status`, `log`, `diff`, `grep`, `branch list`, `doctor`, and `recover` also
work offline without a running daemon (`doctor --repair` runs offline under the
store lock). Rewind retains the displaced state as `tip-<lsn>`.

The control endpoint is `.sheaf/run/control-v2.sock` on Unix (backed by a
symlink into `$XDG_RUNTIME_DIR/sheaf/`) and `.sheaf/run/control-v2.endpoint`
pointing at a local user-restricted named pipe on Windows (newline-delimited
JSON, protocol version 2). Daemon logs are written to `.sheaf/run/sheafd.log`.

## Capture Backends

### Watcher (default, Tier W)

The default capture backend uses Linux `inotify` (or `ReadDirectoryChangesW` on
Windows) plus periodic stat reconciliation. It runs completely unprivileged —
no root/`CAP_SYS_ADMIN` or driver installation required. On Linux, `sheaf init`
checks `max_user_watches` and reports an actionable message if it needs to be
raised.

```bash
sheafd run --root <repo> --backend watcher
```

### Optional FUSE / WinFsp (Tier F)

Tier F provides an opt-in mounted filesystem view for synchronous save-cycle
capture and per-process actor attribution:

**Linux (FUSE):**

```bash
sheaf up   --root <repo>          # mount in place
sheaf down --root <repo> [--lazy] # unmount
```

On daemon exit or crash, an independent watchdog lazy-unmounts the FUSE layer
so the workspace drops cleanly back to Watcher mode. A systemd user unit is
provided at [`deploy/sheafd.service`](./deploy/sheafd.service) with an
`ExecStopPost` safety-net detach (`sheafd unmount --root ROOT --lazy`).

**Windows (opt-in WinFsp):**

Tier W works on Windows with zero external dependencies. If you install
[WinFsp](https://github.com/winfsp/winfsp) (`winfsp-x64.dll` on x64 or `winfsp-a64.dll` on ARM64 via WinFsp 2.2+),
`sheafd` loads it dynamically at `sheaf up` time:

```powershell
# Default safe topology: sibling mountpoint <repo>.sheaf-mount (or --mount X:)
sheaf up --root C:\path\to\repo [--mount C:\path\to\repo.sheaf-mount | X:]
sheaf down --root C:\path\to\repo

# Explicit opt-in in-place move-aside protected by an external recovery ledger
sheaf up --root C:\path\to\repo --in-place
sheaf doctor --root C:\path\to\repo --mount
sheaf recover --root C:\path\to\repo --mount   # offline recovery after hard crash
```

## MCP Server

`sheaf-mcp` exposes Sheaf v2 over stdio MCP JSON-RPC:

```bash
sheaf-mcp --dynamic              # multi-repo mode (resolves repo per call or cwd)
sheaf-mcp --root /path/to/repo   # single-repo mode
```

By default `sheaf-mcp` exposes read-only tools. Set `SHEAF_MCP_ALLOW_WRITE=1`
to enable mutating tools (enforcing `[agents].may_undo_actors` on every plan).

## Editor Integrations

Both editor integrations talk directly to `sheafd` over
`.sheaf/run/control-v2.sock` with dirty-buffer hazard guards, pre-save draft
capture, side-by-side diffs, and time-travel search:

- **VS Code / Code OSS:** [`editors/vscode/`](./editors/vscode/README.md)
- **Neovim:** [`editors/neovim/`](./editors/neovim/README.md)

## Migrating from Sheaf v1

Sheaf v2 stores are incompatible with v1 `.sheaf/` stores (v2 identifies its
stores via `.sheaf/FORMAT`). `sheaf init` refuses an existing v1 store by
default. To migrate explicitly without losing v1 history:

```bash
sheaf init --archive-legacy
```

This renames the v1 `.sheaf/` directory to `.sheaf-v1/` (untouched and never
clobbered) before initializing a fresh v2 store.

## Configuration Defaults

Defaults in `.sheaf/config.toml`:

| Setting | Default | Meaning |
| :-- | :-- | :-- |
| `capture.settle_ms` | `75` | Watcher settle window before capture |
| `capture.max_open_ms` | `5000` | FUSE periodic capture of long-lived writers |
| `capture.max_text_bytes` | `2097152` (2 MiB) | Max bytes treated as `Text` |
| `capture.litter_grace_ms` | `2000` | Temporary file grace window before assigning a FileId |
| `capture.reconcile_interval_s` | `60` | Periodic stat reconciliation interval (Watcher) |
| `opgroup.min_files` / `window_ms` | `5` / `500` | Bulk-write OpGroup grouping thresholds |
| `volatile.ring_bytes` | `268435456` (256 MiB) | Volatile recovery-ring size bound |
| `volatile.max_file_bytes` | `1048576` (1 MiB) | Max single-file size retained in volatile ring |
| `storage.max_batch_bytes` | `268435456` (256 MiB) | WAL batch write cap |
| `storage.batch_ms` / `zstd_level` / `checkpoint_interval` | `10` / `3` / `256` | Commit batching, compression, checkpoint cadence |
| `conflict.cascade_limit` | `20` | Refuse cascade undo above this without `--force` |
| `identity.reuse_window_ms` | `2000` | Path-identity reuse window |
| `materialize.max_exchanges` | `3` | Bounded swap-back loop per materialization step |
| Format batch limit | 1 GiB encoded/decoded, 2³²−1 records | Immutable reader-side limits |

## Development & Testing

```bash
cargo test --workspace
pytest scripts/tests/
./editors/neovim/tests/run_tests.sh
```

- `scripts/e2e_trace.py` — end-to-end save-pattern, crash-recovery, watchdog,
  and optional FUSE trace suite over isolated temp repos.
- `scripts/perf_gate.py` + `scripts/perf-budgets.json` — performance benchmark
  harness.

## Third-Party Notices

- **WinFsp** (optional Windows Tier F runtime support, dynamically loaded via
  `winfsp-x64.dll` / `winfsp-a64.dll` only when installed):
  `WinFsp - Windows File System Proxy, Copyright (C) Bill Zissimopoulos`
  (<https://github.com/winfsp/winfsp>). Used under the WinFsp GPLv3 FLOSS
  Exception for MIT-licensed open-source software.
