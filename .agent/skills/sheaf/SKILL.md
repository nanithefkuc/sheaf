---
name: sheaf
description: Use in any Sheaf v2-enrolled project (a worktree with `.sheaf/FORMAT`). Covers health checks, stamping Chapters, non-linear undo/redo, dry-run mutation previews, timeline references, history search, Views, Git interop, and MCP vs CLI usage.
---

# Sheaf v2 — Agent Operating Guide

Sheaf records every edit on an append-only timeline beneath Git and supports non-linear, selective undo/redo, overlay Views, and time-travel search.

## 1. Start Every Turn Safely

Before modifying files in an enrolled project:

1. Check `sheaf status --json` (or `sheaf_v2_status`) — verify the project is enrolled and the daemon is running.
2. Check `sheaf doctor --json` (or `sheaf_v2_doctor`) — verify `clean: true`. Stop and report if integrity fails.
3. **Stamp a Chapter** before starting a unit of work:
   ```sh
   sheaf chapter "before-<intent>" --scope actor:<your-actor>
   ```
   (Or call `sheaf_v2_chapter` when `SHEAF_MCP_ALLOW_WRITE=1` is enabled.)

## 2. Dry-Run Every Mutation First

Always preview a mutation with `--dry-run` (or `dry_run: true` in MCP) before applying it:

```sh
sheaf undo --chapter "before-<intent>" --dry-run --json
sheaf undo --chapter "before-<intent>" --json
```

Inspect the returned `files`, `writes`, `actors_involved`, and any `hazards` (`{ path, line_range, kind, sheets, actors }`).

## 3. Prefer Chapter- and OpGroup-Level Non-Linear Undo

* Prefer **`sheaf undo --chapter <label>`** or **`sheaf undo --op-group <id>`** over `sheaf rewind`. Non-linear undo turns only your target Sheets OFF while preserving later edits made by humans or other actors.
* Use **`sheaf rewind <ref>`** only when you explicitly want to restore the exact historical state at `<ref>` (which retains the abandoned state as a `tip-<lsn>` branch).
* Timeline references accepted by `diff`, `rewind`, `compact`, and `branch create --at`:
  * Numeric Lsn / SheetId (`42`)
  * `@` (live state) and `@~N` (`N` transactions back)
  * `chapter:<label>` and `branch:<name>`
  * Timestamps (`"2 hours ago"`, `"10:30"`, `"2026-12-12T10:30:00Z"`)

## 4. Permissions & Attribution

* Set `SHEAF_ACTOR` and `SHEAF_SESSION` (or use `sheaf-mcp` with `SHEAF_MCP_ALLOW_WRITE=1`, which registers a session automatically).
* By default `[agents].may_undo_actors = ["self"]`: agents may only toggle their own Sheets. `--force` **never** bypasses actor authorization.

## 5. Views, Verification & Git Interop

* Use isolated overlay Views (`sheaf view spawn <name>`, `view exec`, `view diff`, `view apply --dry-run`, `view drop`, or `sheaf_v2_view`) to experiment safely without disturbing the main worktree.
* Configure `[verify]` in `.sheaf/config.toml` (e.g. `command = "cargo check --workspace"`, `on_fail = "revert"`) and run `sheaf verify --scratch` (or `sheaf_v2_verify`) against frozen inputs before applying changes.
* Use `sheaf commit [--dry-run] -- <git args>` (or `sheaf_v2_commit`) to record commit frames alongside Git commits.

## 6. Inspecting History, Search, Recovery & Privacy

```sh
sheaf log [path] [--follow] [--git-branch <branch>] [--limit N] [--json]
sheaf diff <from> [to] [--path <path>] [--json]
sheaf grep [--undone|--history] [--all-views] [--chapter <label>] <pattern> [--json]
sheaf branch list|create|rename|delete
sheaf compact <range> [--merge-chapters] [--dry-run]
sheaf gc [--dry-run] [--horizon-days N]
sheaf doctor [--repair] [--json]
sheaf recover --path <volatile-path> [--json]
sheaf recover --txn <id> [--json]
sheaf purge <pattern|--sheet ID> [--regex] [--live] [--dry-run] [--json]
```

Never commit `.sheaf/` to Git. Use `git` for sharing/publishing and Sheaf for fine-grained undo, recovery, Views, and experimentation between commits.
