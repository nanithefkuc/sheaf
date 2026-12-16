--- Sheaf v2 Neovim integration (design §4.6–§4.8, §5).
--- Talks directly to `sheafd` over `.sheaf/run/control-v2.sock` using the v2 NDJSON protocol.

local client_mod = require("sheaf.client")
local diff_mod = require("sheaf.diff")
local session_mod = require("sheaf.session")
local ui_mod = require("sheaf.ui")
local undo_mod = require("sheaf.undo")

local uv = vim.uv or vim.loop

local M = {}

---@class SheafConfig
---@field binary_path string Path to Sheaf v2 `sheaf` CLI binary (used for init/daemon start/stop)
---@field actor_name string Actor label registered with `sheafd` (default: "human/neovim")
---@field enable_dirty_buffers boolean Report modified buffers as DirtyBuffer hazards (§4.7)
---@field enable_drafts boolean Stream debounced pre-save buffer snapshots (§4.8)
---@field dirty_debounce_ms number Debounce window for dirty-buffer reports
---@field draft_debounce_ms number Debounce window for pre-save draft capture
---@field auto_reload boolean Automatically run `:checktime` after Sheaf mutations
---@field status_poll_ms number Background statusline refresh interval (0 to disable)
---@field undo_fallthrough boolean Override normal-mode `u` with native-undo -> Sheaf fall-through (§4.8)
---@field timeout_ms number Per-RPC socket timeout in milliseconds

---@type SheafConfig
local default_config = {
  binary_path = "sheaf",
  actor_name = "human/neovim",
  enable_dirty_buffers = true,
  enable_drafts = true,
  dirty_debounce_ms = 150,
  draft_debounce_ms = 1500,
  auto_reload = true,
  status_poll_ms = 5000,
  undo_fallthrough = false,
  timeout_ms = 10000,
}

local config = vim.deepcopy(default_config)
local clients = {}
local session_mgr = nil
local poll_timer = nil
local commands_registered = false
local is_setup = false

local cached_status = {
  state = "none", -- "none" | "offline" | "connected"
  backend = nil,
  conflicts = 0,
  dirty = 0,
  last_lsn = 0,
}

---@return string|nil
local function current_search_dir()
  local buf_name = vim.api.nvim_buf_get_name(0)
  if buf_name and buf_name ~= "" and vim.bo[0].buftype == "" then
    return vim.fn.fnamemodify(buf_name, ":p:h")
  end
  return uv.cwd()
end

---@param root string
---@return SheafClient
function M.get_client_for_root(root)
  local clean = root:gsub("/+$", "")
  local c = clients[clean]
  if not c then
    c = client_mod.new(clean, {
      binary_path = function()
        return config.binary_path
      end,
      timeout_ms = config.timeout_ms,
    })
    clients[clean] = c
  end
  return c
end

---@return SheafClient|nil
function M.get_client()
  local root = client_mod.find_root(current_search_dir())
  if not root then
    return nil
  end
  return M.get_client_for_root(root)
end

---@return SheafSession|nil
function M.get_session()
  return session_mgr
end

---@return SheafConfig
function M.get_config()
  return config
end

---@param root string
---@return string|nil
local function active_rel_path(root)
  if vim.bo[0].buftype ~= "" then
    return nil
  end
  local name = vim.api.nvim_buf_get_name(0)
  if not name or name == "" then
    return nil
  end
  return client_mod.rel_path(name, root)
end

--- Refresh cached statusline state asynchronously (never blocks the UI).
function M.refresh_status()
  local client = M.get_client()
  if not client then
    cached_status.state = "none"
    return
  end
  client:status(function(err, st)
    if err then
      cached_status.state = err.offline and "offline" or "error"
      if err.offline and session_mgr then
        session_mgr:reset_registration()
      end
      return
    end
    cached_status.state = "connected"
    cached_status.backend = st.backend
    cached_status.conflicts = st.open_conflicts or 0
    cached_status.dirty = type(st.dirty_buffers) == "table" and #st.dirty_buffers or 0
    cached_status.last_lsn = st.last_lsn or 0
    if session_mgr then
      session_mgr:ensure_registered()
    end
  end)
end

--- Statusline component (safe for lualine, heirline, or native `&statusline`).
---@return string
function M.statusline()
  if cached_status.state == "none" then
    return ""
  end
  if cached_status.state == "offline" then
    return "Sheaf[offline]"
  end
  if cached_status.state ~= "connected" then
    return "Sheaf[!]"
  end
  local mode = cached_status.backend == "fuse" and "FUSE" or "W"
  local parts = { "Sheaf[" .. mode .. "]" }
  if cached_status.conflicts > 0 then
    table.insert(parts, "!" .. tostring(cached_status.conflicts))
  end
  if cached_status.dirty > 0 then
    table.insert(parts, "*" .. tostring(cached_status.dirty))
  end
  return table.concat(parts, " ")
end

---@return SheafClient|nil
local function require_client()
  local client = M.get_client()
  if not client then
    vim.notify("Sheaf: current buffer/directory is not inside an enrolled Sheaf v2 worktree", vim.log.levels.WARN)
    return nil
  end
  return client
end

--- Native undo fall-through helper (§4.8).
function M.undo_or_fallthrough()
  return undo_mod.undo_or_fallthrough(M.get_client, session_mgr, config, active_rel_path)
end

function M.register_commands()
  if commands_registered then
    return
  end
  commands_registered = true

  vim.api.nvim_create_user_command("SheafStatus", function()
    local client = require_client()
    if client then
      ui_mod.show_status(client)
    end
  end, { desc = "Show Sheaf v2 daemon status" })

  vim.api.nvim_create_user_command("SheafDoctor", function()
    local client = require_client()
    if client then
      ui_mod.show_doctor(client)
    end
  end, { desc = "Run Sheaf v2 integrity check (doctor)" })

  vim.api.nvim_create_user_command("SheafLog", function(opts)
    local client = require_client()
    if not client then
      return
    end
    local path_arg = vim.trim(opts.args or "")
    ui_mod.pick_log(client, session_mgr, config, {
      path = path_arg ~= "" and path_arg or nil,
      follow = path_arg ~= "",
    })
  end, { nargs = "?", complete = "file", desc = "Browse Sheaf v2 workspace timeline" })

  vim.api.nvim_create_user_command("SheafFileHistory", function()
    local client = require_client()
    if not client then
      return
    end
    local rel = active_rel_path(client.root)
    if not rel then
      vim.notify("Sheaf: current buffer is not a tracked file inside " .. client.root, vim.log.levels.WARN)
      return
    end
    ui_mod.pick_log(client, session_mgr, config, { path = rel, follow = true })
  end, { desc = "Browse rename-aware Sheaf v2 history for current file" })

  vim.api.nvim_create_user_command("SheafDiff", function(opts)
    local client = require_client()
    if not client then
      return
    end
    local fargs = opts.fargs or {}
    local rel = active_rel_path(client.root)
    if #fargs == 0 then
      local log_res, err = client:log({ path = rel, follow = rel ~= nil, limit = 10 })
      if err then
        vim.notify("Sheaf log failed: " .. err.message, vim.log.levels.ERROR)
        return
      end
      for _, e in ipairs((log_res and log_res.entries) or {}) do
        if e.kind == "sheet" then
          diff_mod.open_sheet_diff(client, e.lsn, rel)
          return
        end
      end
      vim.notify("Sheaf: no Sheets found to diff", vim.log.levels.INFO)
    elseif #fargs == 1 then
      local num = tonumber(fargs[1])
      if num then
        diff_mod.open_sheet_diff(client, num, rel)
      else
        diff_mod.open_range_diff(client, fargs[1], "@", rel)
      end
    else
      diff_mod.open_range_diff(client, fargs[1], fargs[2], rel)
    end
  end, { nargs = "*", desc = "Side-by-side Sheaf diff ([sheet_lsn] or [from] [to])" })

  vim.api.nvim_create_user_command("SheafChapter", function(opts)
    local client = require_client()
    if not client then
      return
    end
    local label = vim.trim(opts.args or "")
    local function create(lbl)
      local _, err = client:chapter(lbl, { pinned = opts.bang })
      if err then
        vim.notify("Sheaf chapter failed: " .. err.message, vim.log.levels.ERROR)
      else
        vim.notify("Sheaf: stamped Chapter '" .. lbl .. "'", vim.log.levels.INFO)
        M.refresh_status()
      end
    end
    if label ~= "" then
      create(label)
    else
      vim.ui.input({ prompt = "Chapter label: " }, function(input)
        if input and vim.trim(input) ~= "" then
          create(vim.trim(input))
        end
      end)
    end
  end, { nargs = "?", bang = true, desc = "Stamp a Sheaf v2 Chapter (! to pin)" })

  vim.api.nvim_create_user_command("SheafUndo", function(opts)
    local client = require_client()
    if not client then
      return
    end
    local arg = vim.trim(opts.args or "")
    if arg == "" then
      local rel = active_rel_path(client.root)
      if rel then
        undo_mod.undo_last_for_file(client, session_mgr, config, rel)
      else
        ui_mod.pick_log(client, session_mgr, config)
      end
      return
    end
    local num = tonumber(arg)
    if num then
      undo_mod.run_mutation(client, session_mgr, config, "undo Sheet #" .. num, function(force)
        return client:undo({ sheets = { num }, force = force or opts.bang, session = session_mgr and session_mgr.session_id or nil })
      end)
    else
      undo_mod.run_mutation(client, session_mgr, config, "undo Chapter '" .. arg .. "'", function(force)
        return client:undo({ chapter = arg, force = force or opts.bang, session = session_mgr and session_mgr.session_id or nil })
      end)
    end
  end, { nargs = "?", bang = true, desc = "Undo a Sheaf Sheet ID, Chapter label, or latest change in current file" })

  vim.api.nvim_create_user_command("SheafRedo", function(opts)
    local client = require_client()
    if not client then
      return
    end
    local arg = vim.trim(opts.args or "")
    if arg == "" then
      ui_mod.pick_log(client, session_mgr, config)
      return
    end
    local num = tonumber(arg)
    if num then
      undo_mod.run_mutation(client, session_mgr, config, "redo Sheet #" .. num, function(force)
        return client:redo({ sheets = { num }, force = force or opts.bang, session = session_mgr and session_mgr.session_id or nil })
      end)
    else
      undo_mod.run_mutation(client, session_mgr, config, "redo Chapter '" .. arg .. "'", function(force)
        return client:redo({ chapter = arg, force = force or opts.bang, session = session_mgr and session_mgr.session_id or nil })
      end)
    end
  end, { nargs = "?", bang = true, desc = "Redo a Sheaf Sheet ID or Chapter label" })

  vim.api.nvim_create_user_command("SheafRewind", function(opts)
    local client = require_client()
    if not client then
      return
    end
    local arg = vim.trim(opts.args or "")
    local function do_rewind(target)
      local num = tonumber(target)
      undo_mod.run_mutation(client, session_mgr, config, "rewind to " .. target, function(force)
        local params = { force = force or opts.bang, session = session_mgr and session_mgr.session_id or nil }
        if num then
          params.lsn = num
        else
          params.target = target
        end
        return client:rewind(params)
      end)
    end
    if arg ~= "" then
      do_rewind(arg)
    else
      vim.ui.input({ prompt = "Rewind target (LSN, chapter:<name>, branch:<name>, @~N): " }, function(input)
        if input and vim.trim(input) ~= "" then
          do_rewind(vim.trim(input))
        end
      end)
    end
  end, { nargs = "?", bang = true, desc = "Rewind workspace to a Sheaf ref" })

  vim.api.nvim_create_user_command("SheafUndoLast", function()
    local client = require_client()
    if not client then
      return
    end
    local rel = active_rel_path(client.root)
    if not rel then
      vim.notify("Sheaf: current buffer is not a tracked file", vim.log.levels.WARN)
      return
    end
    undo_mod.undo_last_for_file(client, session_mgr, config, rel)
  end, { desc = "Undo the most recent active Sheaf Sheet for the current file" })

  vim.api.nvim_create_user_command("SheafGrep", function(opts)
    local client = require_client()
    if not client then
      return
    end
    local pattern = vim.trim(opts.args or "")
    local function run(pat)
      ui_mod.run_grep(client, pat, { history = opts.bang })
    end
    if pattern ~= "" then
      run(pattern)
    else
      vim.ui.input({ prompt = opts.bang and "Sheaf Grep (history): " or "Sheaf Grep (live): " }, function(input)
        if input and vim.trim(input) ~= "" then
          run(vim.trim(input))
        end
      end)
    end
  end, { nargs = "?", bang = true, desc = "Time-travel grep (! includes historical Sheets)" })

  vim.api.nvim_create_user_command("SheafGrepUndone", function(opts)
    local client = require_client()
    if not client then
      return
    end
    local pattern = vim.trim(opts.args or "")
    if pattern ~= "" then
      ui_mod.run_grep(client, pattern, { undone = true })
    else
      vim.ui.input({ prompt = "Sheaf Grep (undone): " }, function(input)
        if input and vim.trim(input) ~= "" then
          ui_mod.run_grep(client, vim.trim(input), { undone = true })
        end
      end)
    end
  end, { nargs = "?", desc = "Search across undone ([OFF]) Sheaf Sheets" })

  vim.api.nvim_create_user_command("SheafDrafts", function(opts)
    local client = require_client()
    if not client then
      return
    end
    local filter = opts.bang and active_rel_path(client.root) or nil
    ui_mod.pick_drafts(client, filter)
  end, { bang = true, desc = "Inspect or recover unsaved Sheaf drafts (! filters to current file)" })

  vim.api.nvim_create_user_command("SheafViews", function()
    local client = require_client()
    if client then
      ui_mod.pick_views(client, session_mgr, config)
    end
  end, { desc = "Manage Sheaf v2 Overlay Views" })

  vim.api.nvim_create_user_command("SheafBranches", function()
    local client = require_client()
    if client then
      ui_mod.pick_branches(client, session_mgr, config)
    end
  end, { desc = "Manage Sheaf v2 Branches" })

  vim.api.nvim_create_user_command("SheafUp", function(opts)
    local client = require_client()
    if not client then
      return
    end
    local _, err = client:up(opts.bang)
    if err then
      vim.notify("Sheaf up (FUSE) failed: " .. err.message, vim.log.levels.ERROR)
    else
      vim.notify("Sheaf: mounted Tier F (FUSE)", vim.log.levels.INFO)
      M.refresh_status()
    end
  end, { bang = true, desc = "Mount Sheaf Tier F (FUSE)" })

  vim.api.nvim_create_user_command("SheafDown", function(opts)
    local client = require_client()
    if not client then
      return
    end
    local _, err = client:down(opts.bang)
    if err then
      vim.notify("Sheaf down failed: " .. err.message, vim.log.levels.ERROR)
    else
      vim.notify("Sheaf: unmounted Tier F (back to Watcher)", vim.log.levels.INFO)
      M.refresh_status()
    end
  end, { bang = true, desc = "Unmount Sheaf Tier F (! for lazy unmount)" })

  vim.api.nvim_create_user_command("SheafDaemonStart", function()
    local client = require_client()
    if not client then
      return
    end
    client:run_cli({ "daemon", "start" }, function(err)
      if err then
        vim.notify("Sheaf daemon start failed: " .. err.message, vim.log.levels.ERROR)
      else
        vim.notify("Sheaf: daemon started", vim.log.levels.INFO)
        M.refresh_status()
      end
    end)
  end, { desc = "Start Sheaf v2 daemon for current repo" })

  vim.api.nvim_create_user_command("SheafDaemonStop", function()
    local client = require_client()
    if not client then
      return
    end
    client:run_cli({ "daemon", "stop" }, function(err)
      if err then
        vim.notify("Sheaf daemon stop failed: " .. err.message, vim.log.levels.ERROR)
      else
        vim.notify("Sheaf: daemon stopped", vim.log.levels.INFO)
        M.refresh_status()
      end
    end)
  end, { desc = "Stop Sheaf v2 daemon for current repo" })
end

---@param opts? Partial<SheafConfig>
function M.setup(opts)
  config = vim.tbl_deep_extend("force", vim.deepcopy(default_config), opts or {})

  if session_mgr then
    session_mgr:dispose()
  end
  session_mgr = session_mod.new(M.get_client, M.get_config, function()
    M.refresh_status()
  end)
  session_mgr:attach_autocmds()

  M.register_commands()

  if config.undo_fallthrough then
    vim.keymap.set("n", "u", function()
      M.undo_or_fallthrough()
    end, { desc = "Undo (fall through to Sheaf v2 when native undo stack is exhausted)" })
  end

  if poll_timer and not poll_timer:is_closing() then
    poll_timer:stop()
    poll_timer:close()
    poll_timer = nil
  end
  if config.status_poll_ms and config.status_poll_ms > 0 then
    poll_timer = uv.new_timer()
    poll_timer:start(500, config.status_poll_ms, function()
      vim.schedule(function()
        M.refresh_status()
      end)
    end)
  end

  is_setup = true
  M.refresh_status()
end

function M.is_setup()
  return is_setup
end

return M
