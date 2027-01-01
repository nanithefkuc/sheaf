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

## Multi-repo discovery & routing

- When starting from an unenrolled workspace root or working across multiple
  repositories, call `sheaf_v2_discover` (or CLI fallback `sheaf discover --json`)
  first to find enrolled Sheaf v2 stores, legacy v1 stores, and unenrolled Git repos,
  along with per-repo readiness (`healthy`, `degraded`, `offline`, `error`).
- Always pass the discovered `store_root` explicitly via `root` in `--dynamic`
  MCP calls (`--root` / `-C` on CLI). Never guess which repo a write should target,
  and never confuse a View directory (`view_root`) with a standalone repository
  (managed Views are excluded from repo enumeration and resolve back to `store_root`).
- Use `sheaf_v2_status` with `compact: true` (or `sheaf status --compact`) for a
  fast bounded readiness summary. It does **not** accept `run_doctor` — for a
  single repository's integrity check, call `sheaf_v2_doctor` (or `sheaf doctor --json`).
- For multi-repo integrity sweeps during discovery, pass `run_doctor: true` to
  `sheaf_v2_discover` (or run `sheaf discover --doctor`).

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

1. **Avoid double-isolation (harness routing) & Git boundary policy:**
   - **MCP vs CLI default:** `sheaf_v2_view` (`action: "spawn"`) defaults to `no_git_worktree: true` (`git_mode: "stub_boundary"`): it places a stub `.git` boundary file inside `<view.root>` so `git` commands run inside the View cannot climb up and alter the parent repository, without adding entries to `git worktree list`. Pass `no_git_worktree: false` only when tools running inside the View explicitly require a real Git checkout (e.g. `git diff`, `git grep`, or build scripts reading Git metadata). Interactive `sheaf view spawn` on the CLI keeps its own default (linked worktree unless `--no-git-worktree` is passed).
   - **Antigravity:** spawn a View (`sheaf_v2_view` `action: "spawn"`, or `sheaf view spawn <name> --no-git-worktree`) to get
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
   - Preview and apply clean paths, or cherry-pick selectively by hunk ID / Sheet / OpGroup:
     ```sh
     sheaf view apply <name> --dry-run src/parser.rs src/lexer.rs --json
     sheaf view apply <name> src/parser.rs src/lexer.rs --json

     # Cherry-pick individual diff hunks (requires plan_token from dry-run preview)
     sheaf view diff <name> --json
     sheaf view apply <name> --dry-run --hunks "src/lib.rs#h0:abcd1234" --json
     sheaf view apply <name> --hunks "src/lib.rs#h0:abcd1234" --plan-token "vplan-..." --json
     ```
   - Sub-path apply verifies `[verify].command` against the **proposed integrated result**
     (never the unfiltered View) and rejects stale `plan_token` values on either View
     or `main` drift with zero partial writes.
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
- **Parent-agent View ownership & safe finalization:**
  - `sheaf_v2_view` (`action: "spawn"`) creates `temporary` Views owned by your
    MCP session/actor by default (`policy: "persistent"` protects a View from
    orphan cleanup). Register delegated subagents with `action: "attach_worker"`
    (and `detach_worker` when done) so cleanup never kills an active child.
  - Never `rm -rf` a View directory manually — that risks losing uncaptured edits.
  - Use `sheaf_v2_session_summary` (read-only) to review owned Views,
    unintegrated work, pending captures, active workers, open conflicts, and
    verification status before ending a session.
  - Finalize integrated Views with `action: "finish"` (refuses if any remainder
    from a partial apply or uncaptured work remains), or discard speculative work
    safely with `action: "abandon"` (durably captures unobserved edits before
    removing the directory, keeping all Sheets in WAL history).
  - Inspect crash leftovers with `action: "orphans"` and preview removal with
    `action: "cleanup", dry_run: true`.
- **Verify:** Inspect the resulting diff and run relevant checks. When `[verify]`
  is configured, `sheaf verify --scratch` runs in a fresh frozen View so
  concurrent edits cannot taint results. Report what changed, what was
  preserved, what passed or failed, and the Chapter or Sheet/OpGroup IDs so the
  user can address the work again.
- **Commit:** Only commit when asked. Review the Git selection separately from
  the timeline, and prefer Chapter-based synthesis so uncommitted WIP stays
  untouched:
  1. List open/uncommitted Chapters without dumping the full WAL using
     `sheaf_v2_chapter(action: "list", uncommitted_only: true)` (CLI:
     `sheaf chapter --list --uncommitted`) or
     `sheaf_v2_log(kinds: ["chapter", "commit_frame"])` (CLI:
     `sheaf log --kind chapter --kind commit_frame`).
  2. Preview first with `dry_run: true`:
     - Use `chapters: ["c1", "c2"]` with `mode: "stack"` (one Git commit per
       Chapter, default) or `mode: "squash"` (one combined commit).
     - When sessions stamped many fine-grained `before-*` checkpoints that do
       not compile individually, group contiguous Chapter spans into buildable
       milestone commits via `chapter_groups: [{ chapters: ["c1", "c2"], message: "feat: ..." }, { chapters: ["c3", "c4"], message: "fix: ..." }]`
       (CLI: `sheaf commit --dry-run --group c1,c2 --group-message "feat: ..." --group c3,c4 --group-message "fix: ..."`).
  3. After inspecting the preview, run the same selection without `dry_run: true`.
     Committed Chapters fold cleanly under their `CommitFrame` in `sheaf log`;
     pass `--expand` (or `expand: true`) to view individual collapsed Chapters.
     Don't include unrelated staged changes unless explicitly asked (`--allow-staged`).
- **Retention:** Undo changes what is live; it doesn't erase recorded content.
  Treat `purge`, `gc`, and `doctor --repair` as separate administrative tasks,
  not routine cleanup. If a secret was captured, avoid printing it and recommend
  revocation or rotation before discussing history removal.
- **Reporting Sheaf bugs (`sheaf_v2_report_issue` / `sheaf report-issue`):**
  - Only use bug reporting for **Sheaf product defects** (daemon panics, store
    corruption, View/CRDT bugs, MCP/CLI errors), not user project build/test
    failures.
  - Always start with `action: "preview"` (works offline, even outside a store
    or when the daemon is unhealthy). Never paste secrets, local paths,
    usernames, hostnames, emails, or raw diffs — the privacy gate blocks them.
  - Review the sanitized `markdown`, `facts`, and `approval_token` before
    saving a private local draft (`save_draft` outside the repo) or submitting
    (`submit`, which requires `SHEAF_ISSUE_TRACKER_ALLOW_PUBLISH=1`).
