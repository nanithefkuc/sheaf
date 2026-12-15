# Sheaf for Neovim

Neovim integration for **Sheaf v2**. Talks directly to
`sheafd` over `.sheaf/run/control-v2.sock` (or Windows named pipe via
`.sheaf/run/control-v2.endpoint`) using Neovim's built-in `vim.uv`
transport — zero external Lua dependencies, no CLI
subprocess spawning on read/mutation hot paths.

## Requirements

- Neovim 0.10+ (tested on 0.12)
- Sheaf v2 (`sheaf`, `sheafd`) enrolled in your workspace (`.sheaf/FORMAT`)

## Features

- **Direct Control Socket Client (`lua/sheaf/client.lua`):** Full v2 NDJSON
  RPC client over `.sheaf/run/control-v2.sock` with both non-blocking async
  callbacks and synchronous wrappers.
- **Dirty-Buffer Hazard Guard:** Registers a `human/neovim` session and
  streams open modified buffer paths to `sheafd`. If an undo, redo, rewind, or
  View apply would clobber an unsaved buffer, `sheafd` rejects it and Neovim
  prompts **Save & Retry**, **Force Overwrite**, or **Cancel**.
- **Pre-Save Draft Capture:** Streams debounced snapshots of unsaved
  buffers to `.sheaf/volatile/drafts/` so you can diff unsaved work or recover
  text after a crash (`:SheafDrafts`).
- **Native Undo Fall-Through:** Optional `undo_fallthrough = true` (or
  `:SheafUndoLast`) falls through from Neovim's native `u` stack to Sheaf's
  previous `[ON]` Sheet for the current file once `undotree().seq_cur == 0`.
- **Native Side-by-Side Diffs (`:SheafDiff`):** Opens read-only vertical
  `diffthis` tabs with syntax highlighting for any Sheet, ref range, or Draft.
- **Interactive Pickers & Quickfix:** Works out of the box with `vim.ui.select`
  (and integrates automatically with Telescope, fzf-lua, or snacks.nvim):
  - `:SheafLog [path]` — workspace timeline (Sheets, Chapters, CommitFrames)
  - `:SheafFileHistory` — rename-aware (`--follow`) history for current buffer
  - `:SheafChapter [label]` (`!` to pin) — stamp a Chapter
  - `:SheafUndo [id|chapter]` / `:SheafRedo [id|chapter]` / `:SheafRewind [ref]`
  - `:SheafGrep [pattern]` (`!` for history) & `:SheafGrepUndone [pattern]` —
    time-travel search into quickfix + read-only historical snapshot buffers
  - `:SheafDrafts` (`!` for current file) — diff or recover unsaved drafts
  - `:SheafViews` / `:SheafBranches` — manage Overlay Views and Branches
  - `:SheafStatus` / `:SheafDoctor` / `:SheafUp` / `:SheafDown`
  - `:SheafDaemonStart` / `:SheafDaemonStop`
- **Statusline Component:** `require("sheaf").statusline()` returns a
  non-blocking indicator (e.g. `Sheaf[W]`, `Sheaf[FUSE] *2`).

## Installation (lazy.nvim / LazyVim)

Local checkout:

```lua
{
  dir = "/path/to/sheaf/editors/neovim",
  name = "sheaf.nvim",
  event = "VeryLazy",
  opts = {
    binary_path = vim.fn.expand("~/.local/share/sheaf-staged/bin/current/sheaf"),
    actor_name = "human/neovim",
    enable_dirty_buffers = true,
    enable_drafts = true,
    draft_debounce_ms = 1500,
    undo_fallthrough = false, -- set true to fall through `u` into Sheaf history
  },
}
```

## Testing

Run the end-to-end headless Neovim test suite against a live v2 `sheafd`:

```sh
./editors/neovim/tests/run_tests.sh
# or point at a specific binary directory:
SHEAF_TEST_BIN_DIR=~/.local/share/sheaf-staged/bin/current ./editors/neovim/tests/run_tests.sh
```

Optional Windows Tier F (`:SheafUp`) dynamically uses
[WinFsp](https://github.com/winfsp/winfsp):
`WinFsp - Windows File System Proxy, Copyright (C) Bill Zissimopoulos`.
