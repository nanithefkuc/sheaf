# Sheaf for VS Code / Code OSS

VS Code integration for **Sheaf v2**. Talks directly to `sheafd` over `.sheaf/run/control-v2.sock` (Unix) or `.sheaf/run/control-v2.endpoint` (Windows local named pipe) using the v2 NDJSON control protocol — zero runtime dependencies, no CLI subprocess spawning on read/mutation hot paths.

## Features

- **Activity Bar & 3 Tree Views:**
  - **Timeline**: live workspace Sheets, Chapters, and Git commit frames with actor icons (`human/vscode`, `agent/*`, `git`), diff stats, and stale/conflict badges.
  - **Active File History**: rename-aware (`--follow`) Sheet history plus pre-save unsaved drafts for the focused editor tab.
  - **Views & Branches**: Daemon & Health summary (with one-click FUSE `up`/`down` toggle), Overlay Views (`spawn`, `apply`, `drop`), Branches, and Unsaved Drafts.
- **Native Side-by-Side Diffs:** Click any Sheet or Draft to open a VS Code Diff Editor backed by `sheaf:` and `sheaf-draft:` virtual documents.
- **Selective Undo / Redo / Rewind:** Right-click or inline-click any Sheet, Chapter, or Branch, or run `Sheaf: Undo Last Change in Current File`.
- **Dirty-Buffer Hazard Guard:** Automatically streams open unsaved buffer paths to `sheafd`. If an undo/redo/rewind would clobber an unsaved editor buffer, `sheafd` rejects it and VS Code prompts **Save & Retry** or **Force Overwrite**.
- **Pre-Save Draft Capture:** Debounced snapshots of unsaved buffers are stored under `.sheaf/volatile/drafts/` (bypassing FUSE and without advancing WAL LSN) so you can inspect diffs or recover text after a crash.
- **Time-Travel Grep:** Search across live, historical, and undone Sheets and jump directly to the matching line in a read-only `sheaf://` snapshot.
- **Status Bar:** Live indicator (`FUSE` / `Watcher`, open conflicts, guarded dirty buffers) with Quick Actions menu.

## Build & Test

```sh
cd editors/vscode
npm install
npm run compile

# End-to-end socket client test against live v2 sheafd
SHEAF_TEST_BIN_DIR=/path/to/target/release npm test
```

## Running in Code OSS or VS Code

Launch directly from source without packaging:

```sh
code-oss --extensionDevelopmentPath=/path/to/sheaf/editors/vscode /path/to/your/repo
```

Or install locally by symlinking into your extensions directory:

```sh
ln -s /path/to/sheaf/editors/vscode ~/.vscode-oss/extensions/sheaf.sheaf-vscode-0.2.0
```

If `sheaf` (v2) is not yet on your `PATH`, set `"sheaf.binaryPath"` in your user or workspace `.vscode/settings.json`.

Optional Windows Tier F (`sheaf up`) dynamically uses [WinFsp](https://github.com/winfsp/winfsp):
`WinFsp - Windows File System Proxy, Copyright (C) Bill Zissimopoulos`.
