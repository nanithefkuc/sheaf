# `sheaf-mcp` — Sheaf v2 MCP Stdio Server

Native Rust MCP (`2025-06-18`) stdio server speaking directly to `sheafd` over `.sheaf/run/control-v2.sock` (design §7).

## Security & Modes

- **Read-only by default:** exposes 7 read-only tools (`sheaf_v2_status`, `sheaf_v2_log`, `sheaf_v2_diff`, `sheaf_v2_doctor`, `sheaf_v2_recover`, `sheaf_v2_grep`, `sheaf_v2_drafts`) with `readOnlyHint: true`. Mutation tools are absent from `tools/list` and rejected by construction.
- **Write-gated (`SHEAF_MCP_ALLOW_WRITE=1`):** enables 12 write tools (`sheaf_v2_chapter`, `sheaf_v2_undo`, `sheaf_v2_redo`, `sheaf_v2_rewind`, `sheaf_v2_compact`, `sheaf_v2_gc`, `sheaf_v2_branch`, `sheaf_v2_reconcile`, `sheaf_v2_view`, `sheaf_v2_verify`, `sheaf_v2_commit`, `sheaf_v2_purge`). Automatically registers the agent session (`SHEAF_ACTOR`, `SHEAF_SESSION`) with `sheafd` and enforces `[agents].may_undo_actors` on the final plan (`force` never bypasses actor authorization).
- **Root modes:**
  - `--root <PATH>` (`-C <PATH>`): pinned to one validated v2 repository at startup (refuses legacy v1 and uninitialized directories).
  - `--dynamic`: multi-repo mode for global agent configs — resolves the nearest Sheaf v2 store upward from each tool call's optional `root` argument (or server CWD), still strictly refusing v1 stores.

## Client Configuration Examples

### Global multi-repo setup (Antigravity / Claude Code / Cursor)

```json
{
  "mcpServers": {
    "sheaf": {
      "command": "/path/to/sheaf-mcp",
      "args": ["--dynamic"],
      "env": {
        "SHEAF_MCP_ALLOW_WRITE": "1",
        "SHEAF_ACTOR": "agent/assistant"
      }
    }
  }
}
```

### Per-project pinned setup (`.mcp.json`)

```json
{
  "mcpServers": {
    "sheaf": {
      "command": "/path/to/sheaf-mcp",
      "args": ["--root", "/path/to/your/repo"],
      "env": {
        "SHEAF_MCP_ALLOW_WRITE": "1",
        "SHEAF_ACTOR": "agent/claude"
      }
    }
  }
}
```

### Claude Code CLI

```sh
# Read-only global registration
claude mcp add sheaf -- /path/to/sheaf-mcp --dynamic

# Write-enabled registration for a project
claude mcp add sheaf -e SHEAF_MCP_ALLOW_WRITE=1 -e SHEAF_ACTOR=agent/claude -- /path/to/sheaf-mcp --root /path/to/repo
```

### Codex (`~/.codex/config.toml`)

```toml
[mcp_servers.sheaf]
command = "/path/to/sheaf-mcp"
args = ["--dynamic"]

[mcp_servers.sheaf.env]
SHEAF_MCP_ALLOW_WRITE = "1"
SHEAF_ACTOR = "agent/codex"
```
