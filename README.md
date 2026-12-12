# Sheaf v2

Sheaf is a persistent, non-linear undo and overlay-view versioning system for
local development workspaces. v2 is a clean rewrite: it shares no code with
Sheaf v1 and its stores are incompatible with v1 `.sheaf/` stores. The
authoritative specification is [`Sheaf Design.md`](./Sheaf%20Design.md).

> **Status:** Phase 1.5 / Phase 2, in progress. The two-week dogfood gate is
> **unmet** and the §10.3 performance budgets are **unmeasured** on CI, so the
> installed v1 is not replaced by this work. FUSE (Tier F) is opt-in. See
> [Gates](#gates).

## Setup

Build and stage the v2 binary set (`sheaf`, `sheafd`, `sheaf-mcp`) together:

```bash
cargo build --release --workspace
./install.sh                 # stage into target/sheaf-v2 (never touches installed v1)
```

`install.sh` publishes the whole set atomically under a dedicated prefix — a
versioned `sets/<id>` directory plus a single `bin/current` symlink switch, with
every file and directory fsynced. It refuses to publish a partial set or one
with missing/mismatched binary versions. Replacing an installed v1 is a separate,
gated act (see [Cutover](#v1-compatibility--cutover)).

### Staged commands

With the set staged at `PREFIX` (default `target/sheaf-v2`):

```bash
PREFIX=target/sheaf-v2

"$PREFIX/bin/current/sheaf"  --root /path/to/repo init
"$PREFIX/bin/current/sheafd" run --root /path/to/repo --backend watcher
"$PREFIX/bin/current/sheaf"  --root /path/to/repo status --json
```

CLI subcommands: `init status log diff grep chapter undo redo rewind compact gc
branch view verify commit purge recover doctor up down daemon`, plus `--json`
and `--dry-run` on mutations. `sheaf-mcp` serves read-only tools by default and
unlocks mutating tools (enforcing `[agents].may_undo_actors` on the final plan)
when `SHEAF_MCP_ALLOW_WRITE=1` is set. The control socket is
`.sheaf/run/control-v2.sock` (newline-delimited JSON, protocol version 2, strict
version check, no v1/v2 fallback). It is a symlink to the listening socket in
the private per-user runtime directory (`$XDG_RUNTIME_DIR/sheaf/`), so it stays
reachable while a FUSE mount covers the repository. `sheaf daemon start` logs to
`.sheaf/run/sheafd.log`.

`status`, `log`, `diff`, `grep`, `branch list`, `doctor`, and `recover` also
work offline without starting a daemon (`doctor --repair` runs offline under the
store lock). Rewind retains the abandoned state as `tip-<lsn>`.

## Running the daemon

The default capture backend is the **watcher** (Tier W): Linux inotify plus
periodic stat reconciliation. It runs per-user with **no capabilities** — it
needs no `CAP_SYS_ADMIN`.

```bash
sheafd run --root <repo> --backend watcher
```

The watcher uses inotify because it needs directory-entry names, close-write
events, and rename pairing, and it runs without capabilities. Unprivileged
fanotify exists on modern Linux, but it lacks the mount/filesystem-wide marks,
permission events, and other-writer PIDs this needs; the stronger fanotify
capabilities require `CAP_SYS_ADMIN`, so fanotify is not used. `init` checks
`max_user_watches` and fails with an actionable message when it is too low.

## Optional FUSE (Tier F)

Tier F (in-place FUSE mount) is opt-in and gated by the §10.3 budgets. The
unprivileged default runs without `FUSE_PASSTHROUGH`, which would need Linux
≥ 6.9 and `CAP_SYS_ADMIN`.

```bash
sheaf up   --root <repo>          # mount
sheaf down --root <repo> [--lazy] # unmount
```

On daemon death a supervisor lazy-unmounts so the project drops back to Tier W.
`deploy/sheafd.service` (provided, **not activated**) carries an `ExecStopPost`
that runs the offline lazy-unmount; it only detaches an actual Sheaf-owned FUSE
mount, never the normal backing directory.
The provided unit sets `SHEAF_SUPERVISOR=systemd`: the watchdog handles
detach, while systemd alone restarts the watcher daemon.

## Limits

Defaults from `.sheaf/config.toml` (design §6.2) and the format limits (§6.1).
The writer-side write cap only constrains writers; readers accept up to the
format limits.

| Setting | Default | Meaning |
| :-- | :-- | :-- |
| `capture.settle_ms` | `75` | Tier W settle window before capture |
| `capture.max_open_ms` | `5000` | Tier F periodic capture of long-lived writers |
| `capture.max_text_bytes` | `2097152` (2 MiB) | max bytes treated as `Text` |
| `capture.litter_grace_ms` | `2000` | litter must survive this long to get a FileId |
| `capture.reconcile_interval_s` | `60` | Tier W periodic stat reconciliation (mmap writers) |
| `opgroup.min_files` / `window_ms` | `5` / `500` | bulk-write OpGroup grouping |
| `volatile.ring_bytes` | `268435456` (256 MiB) | recovery-ring bound |
| `volatile.max_file_bytes` | `1048576` (1 MiB) | volatile files above this are not ringed |
| `storage.max_batch_bytes` | `268435456` (256 MiB) | WAL batch write cap (writers) |
| `storage.batch_ms` / `zstd_level` / `checkpoint_interval` | `10` / `3` / `256` | commit batching, compression, checkpoint cadence |
| `conflict.cascade_limit` | `20` | refuse cascade undo above this without `--force` |
| `identity.reuse_window_ms` | `2000` | path-identity reuse window |
| `materialize.max_exchanges` | `3` | bounded swap-back loop per step |
| format batch limit | 1 GiB encoded/decoded, 2³²−1 records | immutable reader-side limits |

## v1 compatibility & cutover

* **A v1 store is refused.** v2 detects a v1 store as `.sheaf/config.toml`
  **without** `.sheaf/FORMAT`. `sheaf init` refuses it; `sheaf init
  --archive-legacy` renames it to `.sheaf-v1/`, untouched and still readable by
  v1 binaries. This is never applied to the development tree's `.sheaf`.
* **The control socket uses a versioned handshake**, so a mixed v1/v2 install
  fails loudly instead of misbehaving.
* **Cutover** — replacing the installed v1 — requires the two-week dogfood gate
  to be met first. It has **not** been met. `install.sh --cutover-after-dogfood`
  acknowledges the gate and publishes the v2 set atomically to a dedicated
  prefix; it refuses to mutate an existing shared bin directory in place,
  because a safe whole-set migration is not implemented and per-binary moves are
  not atomic. The service is restarted only with `--restart-service`, and a
  failed restart is fatal (the cutover is not reported complete).

## Tooling

* `scripts/e2e_trace.py` — drives the staged binaries over isolated temp repos
  through the save-pattern catalog, crash recovery, the watchdog, and an
  optional FUSE mount. `--fuse --require-fuse` fails loudly when FUSE is
  unusable rather than passing. Real `strace` traces are recorded only when
  `strace` is installed; the hand-authored fixture corpus is labeled synthetic.
* `scripts/perf_gate.py` + `scripts/perf-budgets.json` — measures the §10.3
  budgets against the real backend. Budgets are aspirational until measured on
  CI; `--update` only tightens (widening needs `--allow-widen`), and `--budgets`
  redirects reads/writes so repository fixtures are never rewritten implicitly.
  Missing binaries or tools report an explicit *unavailable* status.
  The `workflow_dispatch` input `full_perf` runs the full-scale end-to-end
  budgets on CI with `--strict`; quick smoke results do not certify them.
* `scripts/tests/` — pytest suite covering fixture validity, the budget ratchet
  semantics, and the guarantee that missing binaries/tools report *unavailable*
  rather than passing.

## Gates

| Gate | Status |
| :-- | :-- |
| Two-week dogfood (Phase 1.5 exit) | **Unmet** — installed v1 is not replaced |
| §10.3 end-to-end budgets on CI (Phase 2 exit) | **Unmeasured** — budgets aspirational |
| FUSE / Tier F as a default | Not a default; opt-in, gated by §10.3 |
