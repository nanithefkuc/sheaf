# Sheaf v2 Harness Interop Wishlist & Nice-to-Haves (for Novelite)

**Status:** Draft requirements for Sheaf v2 prior to freezing the v2 control protocol and daemon architecture.  
**Audience:** Sheaf v2 maintainers and agents implementing Sheaf v2.  
**Baseline inspected:** `v2` at `0b36163` (plus awareness of open PR #30's `Runtime::reconcile_watcher_full` settle barrier).  
**Authors:** Novelite Architecture Council (Gemini 4 Neon & Gemini 4 Carbon).

---

## Context & Why These Additions Matter

**Novelite** is a minimal, native Rust agent harness being designed specifically around Sheaf v2 for both constrained always-on control-plane hosts (such as a `3.8 GiB` RAM, `<1W`-fan ARM board) and full workstations.

Unlike prompt-driven integrations that wrap `sheaf-mcp` and hope the model remembers to stamp Chapters or clean up Views, Novelite talks directly to `sheafd` over the local control protocol and automates turn Chapters, per-tool Sheet attribution, subagent View lifecycles, and preview-gated coordinated message undo.

While designing Novelite against the current `v2` branch and measuring a real 30-repo umbrella workspace (`/home/agent/etale`, all running `backend: "watcher"`), we found four high-leverage improvements that dramatically simplify both Sheaf v2 and any native agent harness—plus four nice-to-have additions and two explicit non-requests where Sheaf should stay exactly as it is.

---

## Priority 1 — Must-Haves Before Freezing Sheaf v2

### 1. Multiplexed User-Level `sheafd` Daemon (Multi-Store Hub)

**Problem observed:**  
Today `sheafd` runs one daemon process per enrolled repository (`crates/sheafd/src/server.rs`), each consuming roughly `10–18 MiB` RSS. In an umbrella workspace with ~30 enrolled repositories (such as `/home/agent/etale`), per-repo daemons consume **`~380–450 MiB` RSS combined**—over 10% of RAM on a `3.8 GiB` board—and force harnesses to pool dozens of Unix sockets and fan out multi-repo operations manually.

**Requested capability:**  
Support a single user-level multiplexed `sheafd` process (`sheafd hub` or default daemon mode) serving all enrolled v2 stores for a user:

- **Hub endpoint:** Bind a single user-scoped control endpoint—`$XDG_RUNTIME_DIR/sheaf/hub-v2.sock` on Unix (with `$TMPDIR/sheaf-<uid>/hub-v2.sock` fallback) and a single user-restricted named pipe on Windows—accepting `root` (or `roots` for batch operations) in request envelopes.
- **Backward-compatible per-repo sockets:** Because `.sheaf/run/control-v2.sock` is already a symlink into `$XDG_RUNTIME_DIR/sheaf/<root-id>/control-v2.sock`, the multiplexed `sheafd` can also bind and service those per-repo sockets inside the same event loop (or route via a shared listener), preserving 100% compatibility with existing CLI and editor clients.
- **Store isolation & locking:** Preserve existing per-store single-writer lock files and store-latch isolation so one degraded or `STORE_COMMIT_UNCERTAIN` store never crashes, stalls, or blocks sibling stores. Watcher-mode stores should multiplex cheaply in one event loop; FUSE/WinFsp mounts can keep dedicated mount worker threads/processes as needed.
- **Multi-repo batch RPCs:** Expose lightweight batched methods on the hub socket:
  - `lsn_snapshot` (`roots: [Path]`) -> per-root `{ last_lsn, backend, pending_events, open_conflicts, dirty_buffers_count }`
  - `reconcile_batch` (`roots: [Path]`, concurrency-bounded) -> per-root reconcile results (see Item 2)
  - Optional idle store unload / cold-store memory trimming (building on existing RSS optimization work) so untouched repos in a large umbrella hold minimal heap while still watching `inotify`.

**Acceptance criteria:**
- Managing 30 Watcher-mode enrolled stores inside one multiplexed `sheafd` uses `< 50 MiB` total RSS (reclaiming `~350+ MiB` versus 30 separate processes).
- Existing `sheaf` CLI commands targeting `.sheaf/run/control-v2.sock` continue working unchanged.

---

### 2. Typed Control Protocol, Persistent Connections & Richer `reconcile` in `sheaf-protocol`

**Current state (`crates/sheaf-protocol/src/lib.rs`, `crates/sheafd/src/methods.rs`):**
- `sheaf-protocol` currently exposes untyped `Request { params: serde_json::Value }` and `Response { result: Option<serde_json::Value> }`, while parameter structs (`ChapterParams`, `ToggleParams`, `RegisterSessionParams`, etc.) are private inside `crates/sheafd/src/methods.rs`.
- `sheaf_protocol::call()` opens a new blocking `UnixStream` per call and explicitly documents *"clients must not rely on [several requests per connection]"*.
- `method_reconcile` returns `{ root, backend, events, commits, pending_events }` without returning the store's resulting `last_lsn` or newly committed `SheetId` / `OpGroupId` lists, forcing extra `status` and `log` round-trips after every tool call.

**Requested additions:**
1. **Shared typed DTOs in `sheaf-protocol` (or a sibling `sheaf-client` crate):** Lift canonical request/response structs and structured error data types for all v2 methods into `sheaf-protocol` so `sheafd`, `sheaf-cli`, `sheaf-mcp`, and external Rust harnesses share compile-time wire lockstep with zero `sheaf-mcp` overhead (`20 MiB` saved).
2. **Guaranteed persistent multi-request connections + optional async client:** Formally guarantee request/response reuse over a persistent NDJSON control connection (still enforcing `MAX_FRAME_BYTES` and per-frame read/write deadlines), and add a feature-gated async client (`features = ["tokio"]`, default off so `sheaf-cli` remains zero-Tokio).
3. **Return commit outputs from `reconcile`:** Extend `method_reconcile` (building on PR #30's `reconcile_watcher_full` settle barrier) to include:
   - `lsn_before` / `last_lsn` (or current tip LSN after settle)
   - `committed_sheets: Vec<SheetId>` and `committed_op_groups: Vec<OpGroupId>` created during the reconcile pass (empty when nothing changed).

**Acceptance criteria:**
- An external Rust crate can depend on `sheaf-protocol` (with `tokio` feature) to execute typed RPCs over a persistent UDS/named-pipe connection without shelling out to `sheaf --json` or running `sheaf-mcp`.
- A single `reconcile` RPC tells the caller the exact LSN and `SheetId`/`OpGroupId` delta produced.

---

### 3. Retroactive LSN-Anchored Chapters (`chapter --at-lsn`) & Watcher Attribution Leases

**Current state (`crates/sheaf-store/src/store.rs`, `crates/sheafd/src/methods.rs`):**
- `Store::stamp_chapter_opts` currently sets `chapter.lsn = lsn` (always the live tip `@`), even though `Chapter` already has separate `id: Lsn` (WAL record LSN) and `lsn: Lsn` (marked timeline point) fields—and `Store::create_branch` right below it already accepts `at_lsn: Option<Lsn>`.
- Because a Chapter can only be stamped at `@`, a harness running a shell command in a multi-repo umbrella must either guess which repos will be touched before running `bash` or spam empty Chapters across untouched repos.
- Under `backend: "watcher"` (the default on Linux without FUSE), `inotify` cannot identify writer PIDs, so every agent edit records `actor: "unknown"` even after `register_session`.

**Requested additions:**

#### 3A. Retroactive LSN-Anchored Chapters
- Add optional `at_lsn: Option<Lsn>` to `ChapterParams` and `Store::stamp_chapter_opts`:
  - `chapter.id` remains the newly published WAL record's LSN; `chapter.lsn` becomes `at_lsn.unwrap_or(chapter.id)`.
  - Validate `at_lsn <= current_lsn` and not expired by compaction/re-genesis (returning `codes::EXPIRED_REFERENCE` or `codes::INVALID_PARAMS` otherwise).
  - Add optional `external_ref: Option<String>` (e.g., `"novelite:<session>:<turn>"`) and optional `metadata: BTreeMap<String, String>` on `Chapter` records so `sheaf log` and harness recovery can correlate turns bidirectionally.
- **Payoff:** Harnesses never guess command targets before running shell tools. They take an `lsn_snapshot` fence before `run_command`, reconcile after it exits, and stamp a clean Turn Chapter at `pre_cmd_lsn` **only** on repos whose LSN actually advanced—zero empty Chapters, 100% capture of surprise cross-repo edits.

#### 3B. Scoped Watcher Attribution Leases
- Add a lightweight Watcher-mode attribution bracket RPC (either `attribution_lease` `begin` / `end` returning a `lease_id`, or `reconcile_and_attribute` for single-shot tool calls) accepting `{ actor, session, external_ref, paths_hint? }`:
  - On `begin`: triggers a settle `reconcile` first so any prior uncaptured human edits settle cleanly before the lease opens.
  - On `end` (or connection drop): triggers a settle `reconcile` and attributes Sheets/DirOps captured inside the lease window to `(actor, session)` with `external_ref` recorded in metadata.
  - **Safety rule against misattribution:** If a mutated path inside the lease window is currently registered in a foreign editor's `dirty_buffers` (or modified by a concurrent active editor draft session), conservatively leave that path's actor as `"unknown"` and report `ambiguous_paths` in the lease-end response so human edits are never misattributed to an agent!
  - Under FUSE/WinFsp (Tier F), real kernel PID provenance continues to take precedence.

**Acceptance criteria:**
- `sheaf chapter "turn-5" --at-lsn 1042` marks LSN `1042`, and `sheaf undo --chapter turn-5 --dry-run` selects exactly the Sheets committed after LSN `1042` (respecting `scope`).
- Watcher-mode tool calls bracketed by an attribution lease record authentic `actor` + `session` + `external_ref`, allowing `agents.may_undo_actors = ["self"]` and actor-scoped Chapters to work cleanly on Watcher mode too.

---

### 4. Socket-Lease View Ownership (`owner_lease`) & Drift-Checked `plan_token` on `undo` / `redo` / `rewind`

**Current state (`crates/sheafd/src/view_mgr.rs`, `crates/sheafd/src/methods.rs`):**
- `ViewMetaRecord` currently tracks `owner_pid: Option<u32>` for crash/orphan detection. When a single multiplexed daemon (`novelited`) manages many sessions and subagents, every session shares the exact same OS PID—so a crashed or cancelled subagent/session cannot be distinguished by PID while `novelited` remains alive.
- `view apply` already issues a drift-checked `plan_token` on `dry_run: true` and rejects stale commits with `codes::DRIFT`, whereas `method_toggle` (`undo` / `redo`) and `method_rewind` do **not** emit or verify a `plan_token`. When a harness renders an interactive Undo Preview card (possibly on a mobile client minutes later), a human or background tool might modify the repo between preview and confirm.

**Requested additions:**
1. **Lease-backed View ownership (`owner_lease`):**
   - Allow `view spawn` and `attach_worker` to bind to a persistent control-socket connection lease (or an explicit renewable `lease_id` + `lease_ttl_s`), alongside optional `external_ref: Option<String>` on `ViewMetaRecord`.
   - When the owning persistent connection closes (`EPOLLHUP`) or the lease TTL expires without `finish`/`abandon`, `sheafd` marks the View/worker as lease-expired for `orphans` / `session_summary` immediately—even when the harness daemon PID is still running.
2. **Drift-checked `plan_token` for `undo`, `redo`, and `rewind`:**
   - Return `plan_token` in the `dry_run: true` JSON response of `undo`, `redo`, and `rewind` (binding the store's tip LSN / affected file digests and `dirty_buffers` snapshot, mirroring `view_mgr.rs`'s `PreparedViewApply` pattern).
   - Accept optional `plan_token` on non-dry-run `undo`, `redo`, and `rewind` (optional so existing CLI scripts keep working; when supplied, verify before committing and fail cleanly with `codes::DRIFT` and zero partial writes on any drift).

**Acceptance criteria:**
- Disconnecting a harness session's control socket immediately marks its unfinalized `temporary` View as an orphan candidate without killing the daemon PID.
- Supplying a stale `plan_token` to `undo`, `redo`, or `rewind` after any intervening edit fails with `codes::DRIFT` and leaves disk and WAL untouched.

---

## Priority 2 — Nice-to-Haves (High-Value v2 Follow-Ups)

### 5. In-Place Delta `view sync <name>` (Avoiding Full Copies on `ext4`)

**Problem:**  
As noted in `crates/sheafd/src/view_mgr.rs`, Linux `FICLONE` reflinks are unavailable on `ext4` filesystems (including `/home/agent` on our DietPi board). Multi-round subagent steering currently requires `view drop` + `view spawn <name>-r2`, which re-copies the entire repository on disk for every round.

**Proposal:**  
Add `view sync <name>` (with `dry_run: true` preview and optional `reset_paths: [Path]` / `keep_diverged: bool`):
- Advances the View's base LSN to `main`'s current tip, updating only files that changed on `main` (and resetting explicitly discarded paths back to `main`) while leaving untouched files in `<view.root>` in place.
- Surfaces any three-way conflict where both `main` and the View edited the same path without silently overwriting View edits.

### 6. Server-Push Event Subscriptions (`subscribe`) Over Persistent Control Socket

**Problem:**  
Without push notifications, harnesses must poll `status` / `dirty_buffers` to know when a human opens an unsaved editor buffer, triggers a conflict, or edits a file concurrently.

**Proposal:**  
Add a `subscribe` RPC over persistent hub/store connections streaming bounded NDJSON notification frames:
- Event filter: `SheetCommitted`, `DirtyBufferChanged`, `ConflictOpened`, `ViewChanged`, `StoreHealthChanged` (scoped to specific `roots` or all watched stores).
- **Strict memory guardrail:** Maintain a tiny bounded per-subscriber queue (e.g., 64 events) in `sheafd`; if a client stalls, drop queued live frames and emit a single `{ event: "lagged", root, current_lsn }` marker rather than buffering unbounded memory.

### 7. Bidirectional `external_ref` Indexing & `sheaf log --external-ref`

Store optional `external_ref: Option<String>` across `Chapter`, `OpGroup` / Watcher lease captures, and `ViewMetaRecord`, and allow filtering via `sheaf log --external-ref <prefix>` (e.g., `sheaf log --external-ref novelite:sess_01:turn_4`). This lets both humans and harnesses jump directly between a Sheaf history entry and the exact agent turn/tool call that produced it.

### 8. Coordinated Multi-Repo Undo Preflight (`undo_batch` on Hub Socket)

Once the multiplexed `sheafd` hub exists (Item 1), expose a `undo_batch` RPC taking `[{ root, selector, plan_token, force? }]` that:
1. Runs authorization, `plan_token` verification, and `dirty_buffer_hazards` checks across **all** listed repositories first;
2. Aborts with zero mutations across all repos if *any* repo fails preflight;
3. Commits each repo's undo transaction cleanly once all preflights pass (reporting per-repo results).

---

## Explicit Non-Requests (Handled in Novelite — No Sheaf Changes Needed)

To keep Sheaf v2's scope tight, we explicitly **do not** need:

1. **Moving Views outside `<store_root>/.sheaf/views/`:** Keeping Views inside `.sheaf/views/<name>` is completely fine. Moving them outside breaks relative cross-repo paths (e.g., `path = "../archmage"` in `/home/agent/etale`). Instead, Novelite's subagent mount-namespace sandbox (`__sandbox-exec`) bind-mounts `<view.root>` directly over `<store_root>` and masks `<store_root>/.sheaf/` with a `4 KiB` read-only `tmpfs`—giving subagents clean canonical repo paths and hiding `control-v2.sock` / WAL files with zero Sheaf layout changes.
2. **Any `sheaf-mcp` changes for Novelite:** Novelite will link `sheaf-protocol` directly and talk to `sheafd` without spawning `sheaf-mcp`.

---

## Suggested Implementation Order

1. **Typed DTOs + persistent connections + richer `reconcile` (`sheaf-protocol` & `sheafd`)** — immediately unblocks `novelite-sheaf` integration with zero protocol duplication.
2. **Retroactive `chapter --at-lsn` + drift-checked `plan_token` on `undo`/`redo`/`rewind`** — small, localized changes in `sheaf-store` and `sheafd/src/methods.rs` with immediate correctness payoffs.
3. **Watcher attribution leases + socket-lease `owner_lease` on Views** — unlocks full Watcher-mode actor provenance and multiplexed-harness orphan detection.
4. **Multiplexed user-level `sheafd` hub** — biggest host RAM win (`~380+ MiB` reclaimed) and foundation for batch multi-repo operations.
5. **Nice-to-haves (`view sync`, `subscribe`, `external_ref` log filter, `undo_batch`)** — land incrementally as `v0.2` harness features come online.
