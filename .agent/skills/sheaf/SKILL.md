---
name: sheaf
description: >
  Use before editing or delegating work in any Sheaf v2 worktree (.sheaf/FORMAT),
  even if the user never mentions Sheaf. Use for questions about uncommitted
  history, recovering lost text, undoing one agent’s edits without losing later
  work, isolating subagents in overlay Views to cherry-pick clean edits, trying
  an alternative approach, or preparing a Git commit in that tree. Also use for
  explicit Sheaf v2 requests involving Chapters, Views, drafts, undo, redo,
  rewind, or timeline search.
---

# Sheaf v2

Sheaf records worktree edits between Git commits. Use it to answer two different
questions: **what did the tree look like then?** and **what would it look like
now without this change?** Most requests to undo your work mean the second.

Git is still how work is shared. Keep `.sheaf/` local and out of commits. Don't
use `git stash`, `git checkout .`, or `git restore .` to protect or revert edits
in a Sheaf tree — use a Chapter, `sheaf undo`, or a View instead.

Prefer the `sheaf_v2_*` MCP tools when available: they talk directly to `sheafd`,
register your actor/session automatically, and accept an optional `root` path in
`--dynamic` mode. If the host exposes only the read-only MCP tool set
(`SHEAF_MCP_ALLOW_WRITE` unset), treat the session as read-only for Sheaf
mutations rather than bypassing it with mutating CLI commands unless asked.

## Start a unit of work

1. Run `sheaf_v2_status` and `sheaf_v2_doctor` (or `sheaf status --json` and
   `sheaf doctor --json`). Verify `enrolled: true`, an active `backend`
   (`watcher` or `fuse`), `capture.commit_uncertain: false`, `open_conflicts: 0`,
   and `clean: true`. Note any `dirty_buffers` (unsaved editor files) before
   touching those paths. If integrity or daemon health fails, pause writes and
   report the specific problem — don't initialize, repair, or substitute an
   older CLI to get past a check.
2. For read-only questions, go straight to history. For edits, use the actor and
   session assigned by the host (`SHEAF_ACTOR` and `SHEAF_SESSION` for the CLI)
   and keep that identity across the work unit. Don't borrow a human's identity.
3. Before the first write, stamp a Chapter describing your intent. Start another
   when the intent changes so the user can keep one change and undo the other:
   - **Under FUSE (`backend: "fuse"`) with `SHEAF_ACTOR` set:** scope the
     Chapter so later undo targets only your Sheets:
     ```sh
     sheaf chapter "before-parser-fix" --scope "actor:$SHEAF_ACTOR"
     ```
   - **Under Watcher (`backend: "watcher"`) or when `SHEAF_ACTOR` is unset:**
     inotify cannot attribute writer PIDs, so watcher-captured edits record
     `actor: "unknown"`. Stamp an unscoped Chapter (`sheaf chapter "before-parser-fix"`)
     rather than an actor-scoped one (which would match zero watcher-captured
     Sheets), then narrow with `--path`, `--sheets`, or `--op-group` during
     preview if other edits intervened.

Include writes by formatters, generators, tests, and delegated tools in the
plan. In Watcher mode, run `sheaf_v2_reconcile` if you need recent disk edits
guaranteed captured before stamping a Chapter or diffing.

A **Sheet** is a change Sheaf can turn off and back on. An **OpGroup** groups
related multi-file changes together. A **Chapter** gives a span of work a human
name. Use history and preview to verify what a selection contains.

## Find the change before changing anything

```sh
sheaf log src/parser.rs --follow --limit 30 --json
sheaf diff chapter:before-parser-fix @ --path src/parser.rs --json
sheaf grep --history 'parse_header' --json
sheaf grep --undone 'parse_header' --json
```

- Start with a path and follow renames. If the path is unknown, search for a
  distinctive piece of text. Search `--undone` if it disappeared after an undo.
- With MCP, `sheaf_v2_diff` with `sheet: <id>` projects the exact before/after
  of one Sheet (even when `[OFF]` or part of a multi-file transaction), and
  `sheaf_v2_drafts` (`action: "list" | "get"`) inspects unsaved editor buffers
  read-only.
- If you missed a Chapter, narrow by time, then compare nearby points: `@` for
  live state, `@~3` for three transactions back, `"2 hours ago"` for relative
  time, `chapter:<label>`, `branch:<name>`, or a numeric LSN. Prefer a fixed ID
  over a moving reference for any write.
- A diff between two times can include other actors' work. For a history
  question, report the path, point, and evidence; leave the tree alone.

## Choose the smallest change that answers the request

| User intent | Action |
|---|---|
| “Get that helper back.” | Locate the text in history and reintroduce just the missing part if the surrounding file has moved on. |
| “Undo that one edit.” | Select the Sheet with `sheaf undo --sheets <id>` (or `--op-group <id>` when `op_group` is non-null). |
| “Back out your parser fix.” | Select the Chapter with `sheaf undo --chapter before-parser-fix` (narrow with `--path` if unscoped). |
| “Put the undone work back.” | Use `sheaf redo` with the matching selector (`--sheets`, `--op-group`, or `--chapter`). |
| “Make the whole tree exactly as it was then.” | Use `sheaf rewind <ref>`. The displaced state remains reachable as `tip-<lsn>`, but later work leaves the live tree. |
| “Try another approach without touching my files.” | Spawn a View and run the experiment inside it. |

### Preview, decide, apply

Preview undo, redo, rewind, and View apply before writing using `--dry-run --json`
(or `dry_run: true` on the matching `sheaf_v2_*` tool):

```sh
sheaf undo --chapter before-parser-fix --dry-run --json
```

Inspect `files`, `writes`, `actors_involved`, `hazards`, and
`dirty_buffer_hazards`. Compare planned writes with the user's request; if the
selection is too broad, narrow it and preview again.

- **Overlapping edits:** if another actor's work is at risk, show the path,
  affected lines, and actors involved, and ask which result to preserve.
  `--force` never bypasses `[agents].may_undo_actors`.
- **Unsaved editor buffers (`dirty_buffer_hazards`):** don't pass `--force` to
  clobber a human's unsaved buffer. Ask them to save (or inspect the unsaved
  state with `sheaf_v2_drafts`) before retrying.

Only after the preview matches the request, apply the same selection without
`--dry-run`. If the tree changed in the meantime, preview again first.

```sh
sheaf undo --chapter before-parser-fix --json
```

For example, if a human added a test after your parser fix, confirm the preview
removes the fix and keeps the test. A rewind to the start of the fix would drop
both. If the test depends on the fix, report that dependency rather than
silently deleting the test.

## Delegate subagents through Views

When delegating implementation or exploratory work to subagents, isolate each
subagent in its own Sheaf View so the main worktree stays clean, you can
cherry-pick only clean paths, and you can present the accepted state back to
subagents to steer the next round.

1. **Avoid double-isolation (harness routing):**
   - **Antigravity:** spawn a View (`sheaf view spawn <name>`) to get
     `<view.root>` (under `.sheaf/views/<name>`), then launch the subagent with
     `Workspace: "inherit"` — **not** `"branch"` or `"share"`, which clone
     outside `.sheaf/` where `sheafd` cannot see the View. Instruct the
     subagent to read and edit strictly inside `<view.root>`.
   - **`omp`:** use non-isolated `task` delegation (`task.isolation.enabled: false`,
     the default) and scope the subagent to `<view.root>`. Don't stack
     `task.isolation.enabled: true` (git worktree / overlayfs) on top of a
     Sheaf View.
   - Keep build outputs (`CARGO_TARGET_DIR`, caches) outside `<view.root>` when
     running builds inside a View so generated artifacts don't pollute `view diff`.
2. **Review and cherry-pick:**
   - `sheaf view diff <name> --json` (or `sheaf_v2_view` `action: "diff"`)
     automatically syncs direct edits from `<view.root>` into the View timeline
     and returns unified diffs against `main`.
   - Optionally validate the View before merging with `sheaf verify --view <name>`
     or `sheaf view exec <name> -- <cmd...>`.
   - Preview and apply only the clean paths:
     ```sh
     sheaf view apply <name> --dry-run src/parser.rs src/lexer.rs --json
     sheaf view apply <name> src/parser.rs src/lexer.rs --json
     ```
3. **Steer the next round from the accepted state:**
   - After accepting clean paths into `main`, drop the old View
     (`sheaf view drop <name>`) and spawn a fresh one (`sheaf view spawn <name>-r2`)
     from the updated `main`. Reflink spawning is fast and gives the subagent
     the exact accepted baseline — discarding rejected detours while pulling in
     changes accepted from peer subagents.
   - Continue the subagent (`send_message` in Antigravity, follow-up `task` in
     `omp`) with the new `<view.root>` and a concise note on which paths were
     accepted, which were left out, and the direction to take next.

## Experiment and finish

- **View lifecycle:** `sheaf view spawn <name>`, `sheaf view exec <name> -- <cmd...>`,
  `sheaf view diff <name>`, and `sheaf view apply <name> --dry-run [paths...]`.
  `sheaf view drop <name>` removes the overlay directory from disk while
  retaining its recorded Sheets in the WAL as `[OFF]` (still searchable via
  `grep --history`).
- **Verify:** Inspect the resulting diff and run relevant checks. When `[verify]`
  is configured, `sheaf verify --scratch` runs in a fresh frozen View so
  concurrent edits cannot taint results. Report what changed, what was
  preserved, what passed or failed, and the Chapter or Sheet/OpGroup IDs so the
  user can address the work again.
- **Commit:** Only commit when asked. Review the Git selection separately from
  the timeline. Preview with `sheaf commit --dry-run -- <git args>` where
  permitted, and don't include unrelated staged changes.
- **Retention:** Undo changes what is live; it doesn't erase recorded content.
  Treat `purge`, `gc`, and `doctor --repair` as separate administrative tasks,
  not routine cleanup. If a secret was captured, avoid printing it and recommend
  revocation or rotation before discussing history removal.
