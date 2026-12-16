--- Interactive UI pickers, floating summaries, and quickfix integration for Sheaf v2.
--- Uses native `vim.ui.select`, `vim.ui.input`, floating windows, and the quickfix list
--- so it works with zero external plugins and integrates with Telescope / fzf-lua / snacks.nvim.

local diff_mod = require("sheaf.diff")
local undo_mod = require("sheaf.undo")

local M = {}

---@param lines string[]
---@param title string
local function open_float(lines, title)
  local bufnr = vim.api.nvim_create_buf(false, true)
  vim.bo[bufnr].buftype = "nofile"
  vim.bo[bufnr].bufhidden = "wipe"
  vim.bo[bufnr].swapfile = false
  vim.api.nvim_buf_set_lines(bufnr, 0, -1, false, lines)
  vim.bo[bufnr].modifiable = false

  local max_w = #title + 6
  for _, l in ipairs(lines) do
    if #l + 4 > max_w then
      max_w = #l + 4
    end
  end
  local width = math.min(max_w, math.floor(vim.o.columns * 0.85))
  local height = math.min(#lines + 1, math.floor(vim.o.lines * 0.75))
  local row = math.max(1, math.floor((vim.o.lines - height) / 2) - 1)
  local col = math.max(1, math.floor((vim.o.columns - width) / 2))

  local win = vim.api.nvim_open_win(bufnr, true, {
    relative = "editor",
    width = math.max(30, width),
    height = math.max(3, height),
    row = row,
    col = col,
    style = "minimal",
    border = "rounded",
    title = " " .. title .. " ",
    title_pos = "center",
  })

  vim.keymap.set("n", "q", "<cmd>close<cr>", { buffer = bufnr, silent = true })
  vim.keymap.set("n", "<Esc>", "<cmd>close<cr>", { buffer = bufnr, silent = true })
  return bufnr, win
end

---@param entry table
---@return string
local function format_log_entry(entry)
  if entry.kind == "sheet" then
    local badge = entry.on and "[ON] " or "[OFF]"
    local actor = entry.actor or "unknown"
    local path = entry.path or ("file#" .. tostring(entry.file_id))
    local stats = ""
    if type(entry.diff_stats) == "table" then
      local ins = entry.diff_stats.inserted_bytes or 0
      local del = entry.diff_stats.deleted_bytes or 0
      if ins > 0 or del > 0 then
        stats = string.format(" (+%d/-%dB)", ins, del)
      end
    end
    local flags = ""
    if type(entry.flags) == "table" then
      if entry.flags.conflict then
        flags = flags .. " [CONFLICT]"
      end
      if entry.flags.stale_write then
        flags = flags .. " [STALE]"
      end
    end
    return string.format("#%-5d %s %-28s %-14s%s%s", entry.lsn, badge, path, actor, stats, flags)
  elseif entry.kind == "chapter" then
    local pin = entry.pinned and " [pinned]" or ""
    return string.format("#%-5d [CHAPTER] %s%s", entry.lsn, entry.label or "", pin)
  elseif entry.kind == "commit_frame" then
    local sha = (entry.sha or ""):sub(1, 8)
    local msg = (entry.message or ""):gsub("\n.*", "")
    return string.format("#%-5d [COMMIT %s] %s", entry.lsn, sha, msg)
  elseif entry.kind == "branch" then
    return string.format("#%-5d [BRANCH] %s (%d files)", entry.lsn, entry.name or "", entry.files or 0)
  elseif entry.kind == "dirop" then
    return string.format("#%-5d [DIROP %s] %s", entry.lsn, entry.op or "", entry.path or "")
  end
  return string.format("#%-5d [%s]", entry.lsn or 0, tostring(entry.kind))
end

--- Show daemon status in a floating window.
---@param client SheafClient
function M.show_status(client)
  local st, err = client:status()
  if err then
    vim.notify("Sheaf status failed: " .. err.message, vim.log.levels.ERROR)
    return
  end
  local dirty = st.dirty_buffers or {}
  local lines = {
    "Root:            " .. tostring(st.root),
    "Enrolled:        " .. tostring(st.enrolled),
    "Backend:         " .. tostring(st.backend),
    "Watching:        " .. tostring(st.watching) .. " files",
    "Last LSN:        " .. tostring(st.last_lsn),
    "Chapters:        " .. tostring(st.chapters),
    "Branches:        " .. tostring(st.branches),
    "Open Conflicts:  " .. tostring(st.open_conflicts),
    "Dirty Buffers:   " .. tostring(#dirty),
    "Daemon PID:      " .. tostring(st.daemon and st.daemon.pid or "n/a"),
    "Daemon Uptime:   " .. tostring(st.daemon and st.daemon.uptime_s or 0) .. "s",
  }
  if #dirty > 0 then
    table.insert(lines, "")
    table.insert(lines, "Guarded Dirty Buffers:")
    for _, d in ipairs(dirty) do
      table.insert(lines, string.format("  - %s (%s)", tostring(d.path), tostring(d.session)))
    end
  end
  open_float(lines, "Sheaf v2 Status")
end

--- Show `sheaf doctor` health report in a floating window.
---@param client SheafClient
function M.show_doctor(client)
  local doc, err = client:doctor()
  if err then
    vim.notify("Sheaf doctor failed: " .. err.message, vim.log.levels.ERROR)
    return
  end
  local lines = {
    "Root:   " .. tostring(doc.root),
    "Clean:  " .. tostring(doc.clean),
  }
  local problems = doc.problems or {}
  if #problems == 0 then
    table.insert(lines, "No integrity problems detected.")
  else
    table.insert(lines, "")
    table.insert(lines, "Problems:")
    for _, p in ipairs(problems) do
      table.insert(lines, string.format("  - [%s] %s: %s", tostring(p.severity or "warn"), tostring(p.kind or ""), tostring(p.reason or "")))
    end
  end
  open_float(lines, "Sheaf v2 Doctor")
end

--- Interactive Timeline / File History picker.
---@param client SheafClient
---@param session SheafSession|nil
---@param cfg table
---@param opts? { path?: string, follow?: boolean, limit?: number }
function M.pick_log(client, session, cfg, opts)
  opts = opts or {}
  local res, err = client:log({
    path = opts.path,
    follow = opts.follow,
    limit = opts.limit or 80,
  })
  if err then
    vim.notify("Sheaf log failed: " .. err.message, vim.log.levels.ERROR)
    return
  end
  local entries = (res and res.entries) or {}
  if #entries == 0 then
    vim.notify("Sheaf: no history entries found", vim.log.levels.INFO)
    return
  end

  local prompt = opts.path and ("Sheaf File History: " .. opts.path) or "Sheaf Timeline"
  vim.ui.select(entries, {
    prompt = prompt,
    format_item = format_log_entry,
  }, function(choice)
    if not choice then
      return
    end
    if choice.kind == "sheet" then
      local toggle_label = choice.on and "Undo Sheet" or "Redo Sheet"
      vim.ui.select(
        { "Diff Sheet (side-by-side)", toggle_label, "Open Snapshot at LSN", "Rewind Workspace to LSN" },
        { prompt = string.format("Action for Sheet #%d (%s):", choice.lsn, choice.path or "") },
        function(action)
          if action == "Diff Sheet (side-by-side)" then
            diff_mod.open_sheet_diff(client, choice.lsn, choice.path)
          elseif action == "Undo Sheet" then
            undo_mod.run_mutation(client, session, cfg, "undo Sheet #" .. choice.lsn, function(force)
              return client:undo({ sheets = { choice.lsn }, force = force, session = session and session.session_id or nil })
            end)
          elseif action == "Redo Sheet" then
            undo_mod.run_mutation(client, session, cfg, "redo Sheet #" .. choice.lsn, function(force)
              return client:redo({ sheets = { choice.lsn }, force = force, session = session and session.session_id or nil })
            end)
          elseif action == "Open Snapshot at LSN" and choice.path then
            diff_mod.open_snapshot(client, choice.path, choice.lsn)
          elseif action == "Rewind Workspace to LSN" then
            undo_mod.run_mutation(client, session, cfg, "rewind to LSN #" .. choice.lsn, function(force)
              return client:rewind({ lsn = choice.lsn, force = force, session = session and session.session_id or nil })
            end)
          end
        end
      )
    elseif choice.kind == "chapter" then
      vim.ui.select(
        { "Diff Chapter to Live (@)", "Undo Chapter", "Redo Chapter", "Rewind to Chapter" },
        { prompt = string.format("Action for Chapter '%s':", choice.label or "") },
        function(action)
          if action == "Diff Chapter to Live (@)" then
            diff_mod.open_range_diff(client, "chapter:" .. choice.label, "@", opts.path)
          elseif action == "Undo Chapter" then
            undo_mod.run_mutation(client, session, cfg, "undo Chapter '" .. choice.label .. "'", function(force)
              return client:undo({ chapter = choice.label, force = force, session = session and session.session_id or nil })
            end)
          elseif action == "Redo Chapter" then
            undo_mod.run_mutation(client, session, cfg, "redo Chapter '" .. choice.label .. "'", function(force)
              return client:redo({ chapter = choice.label, force = force, session = session and session.session_id or nil })
            end)
          elseif action == "Rewind to Chapter" then
            undo_mod.run_mutation(client, session, cfg, "rewind to Chapter '" .. choice.label .. "'", function(force)
              return client:rewind({ target = "chapter:" .. choice.label, force = force, session = session and session.session_id or nil })
            end)
          end
        end
      )
    end
  end)
end

--- Interactive Drafts picker (inspect diff or recover into buffer).
---@param client SheafClient
---@param filter_path? string
function M.pick_drafts(client, filter_path)
  local res, err = client:list_drafts(filter_path)
  if err then
    vim.notify("Sheaf drafts failed: " .. err.message, vim.log.levels.ERROR)
    return
  end
  local drafts = (res and res.drafts) or {}
  if #drafts == 0 then
    vim.notify("Sheaf: no unsaved drafts captured", vim.log.levels.INFO)
    return
  end

  vim.ui.select(drafts, {
    prompt = "Sheaf Unsaved Drafts",
    format_item = function(d)
      return string.format("%-32s (%d snap, %dB, session %s)", d.path, d.count or 1, d.latest_size or 0, d.session or "")
    end,
  }, function(choice)
    if not choice then
      return
    end
    vim.ui.select(
      { "Diff Draft vs Disk", "Open Draft in New Buffer", "Clear Drafts for File" },
      { prompt = "Action for draft " .. choice.path .. ":" },
      function(action)
        if action == "Diff Draft vs Disk" then
          diff_mod.open_draft_diff(client, choice.path, choice.session, 0)
        elseif action == "Open Draft in New Buffer" then
          local d_res, d_err = client:get_draft(choice.path, choice.session, 0)
          if d_err or not d_res or not d_res.draft or d_res.draft == vim.NIL then
            vim.notify("Sheaf: failed to fetch draft", vim.log.levels.ERROR)
            return
          end
          local text = d_res.draft.text or ""
          local lines = vim.split(text:gsub("\r\n", "\n"), "\n", { plain = true })
          vim.cmd("enew")
          local bufnr = vim.api.nvim_get_current_buf()
          vim.api.nvim_buf_set_lines(bufnr, 0, -1, false, lines)
          local ft = vim.filetype.match({ filename = choice.path, buf = bufnr })
          if ft then
            vim.bo[bufnr].filetype = ft
          end
          vim.notify("Sheaf: recovered draft into new buffer for " .. choice.path, vim.log.levels.INFO)
        elseif action == "Clear Drafts for File" then
          local _, c_err = client:clear_drafts(choice.session, choice.path)
          if c_err then
            vim.notify("Sheaf clear draft failed: " .. c_err.message, vim.log.levels.ERROR)
          else
            vim.notify("Sheaf: cleared drafts for " .. choice.path, vim.log.levels.INFO)
          end
        end
      end
    )
  end)
end

--- Time-travel grep: populates quickfix list and allows jumping to live or historical snapshots.
---@param client SheafClient
---@param pattern string
---@param opts? { history?: boolean, undone?: boolean, ignore_case?: boolean, fixed_strings?: boolean, path?: string }
function M.run_grep(client, pattern, opts)
  opts = opts or {}
  local res, err = client:grep({
    pattern = pattern,
    history = opts.history or false,
    undone = opts.undone or false,
    ignore_case = opts.ignore_case or false,
    fixed_strings = opts.fixed_strings or false,
    path = opts.path,
    limit = 200,
  })
  if err then
    vim.notify("Sheaf grep failed: " .. err.message, vim.log.levels.ERROR)
    return
  end
  local matches = (res and res.matches) or {}
  if #matches == 0 then
    vim.notify("Sheaf grep: no matches for '" .. pattern .. "'", vim.log.levels.INFO)
    return
  end

  -- For live matches, populate quickfix directly; for historical/undone, offer picker + quickfix.
  local qf = {}
  for _, m in ipairs(matches) do
    local rel = m.path or ("file#" .. tostring(m.file_id))
    local tag = m.status and m.status ~= "live" and ("[" .. m.status .. (m.lsn and (" #" .. m.lsn) or "") .. "] ") or ""
    table.insert(qf, {
      filename = client.root .. "/" .. rel,
      lnum = m.line or 1,
      col = m.column or 1,
      text = tag .. (m.text or ""),
    })
  end
  vim.fn.setqflist({}, "r", { title = "Sheaf Grep: " .. pattern, items = qf })

  if opts.history or opts.undone then
    vim.ui.select(matches, {
      prompt = string.format("Sheaf Time-Travel Grep (%d matches for '%s'):", #matches, pattern),
      format_item = function(m)
        local rel = m.path or ("file#" .. tostring(m.file_id))
        local ref = m.lsn and ("#" .. m.lsn) or (m.sheet and ("#" .. m.sheet) or "live")
        return string.format("[%s %s] %s:%d: %s", m.status or "live", ref, rel, m.line or 1, vim.trim(m.text or ""))
      end,
    }, function(choice)
      if not choice or not choice.path then
        return
      end
      if choice.status == "live" then
        vim.cmd("edit " .. vim.fn.fnameescape(client.root .. "/" .. choice.path))
        pcall(vim.api.nvim_win_set_cursor, 0, { choice.line or 1, math.max(0, (choice.column or 1) - 1) })
      else
        local ref = choice.lsn or choice.sheet
        if ref then
          diff_mod.open_snapshot(client, choice.path, ref, choice.line, choice.column)
        end
      end
    end)
  else
    vim.cmd("copen")
  end
end

--- Interactive Overlay Views manager.
---@param client SheafClient
---@param session SheafSession|nil
---@param cfg table
function M.pick_views(client, session, cfg)
  local res, err = client:list_views()
  if err then
    vim.notify("Sheaf views failed: " .. err.message, vim.log.levels.ERROR)
    return
  end
  local views = (res and res.views) or {}
  local items = { { _action = "spawn", name = "+ Spawn New View..." } }
  for _, v in ipairs(views) do
    table.insert(items, v)
  end

  vim.ui.select(items, {
    prompt = "Sheaf Overlay Views",
    format_item = function(v)
      if v._action == "spawn" then
        return v.name
      end
      return string.format("%-20s (at #%d) %s", v.name, v.at_lsn or 0, v.root or "")
    end,
  }, function(choice)
    if not choice then
      return
    end
    if choice._action == "spawn" then
      vim.ui.input({ prompt = "New View name: " }, function(name)
        if name and vim.trim(name) ~= "" then
          local _, s_err = client:spawn_view(vim.trim(name))
          if s_err then
            vim.notify("Sheaf view spawn failed: " .. s_err.message, vim.log.levels.ERROR)
          else
            vim.notify("Sheaf: spawned View '" .. vim.trim(name) .. "'", vim.log.levels.INFO)
          end
        end
      end)
      return
    end

    vim.ui.select(
      { "Apply View to Main", "Drop View", "Copy View Root Path" },
      { prompt = "Action for View '" .. choice.name .. "':" },
      function(action)
        if action == "Apply View to Main" then
          undo_mod.run_mutation(client, session, cfg, "apply View '" .. choice.name .. "'", function(force)
            return client:apply_view(choice.name, { force = force })
          end)
        elseif action == "Drop View" then
          local _, d_err = client:drop_view(choice.name)
          if d_err then
            vim.notify("Sheaf view drop failed: " .. d_err.message, vim.log.levels.ERROR)
          else
            vim.notify("Sheaf: dropped View '" .. choice.name .. "'", vim.log.levels.INFO)
          end
        elseif action == "Copy View Root Path" and choice.root then
          vim.fn.setreg("+", choice.root)
          vim.notify("Copied View root: " .. choice.root, vim.log.levels.INFO)
        end
      end
    )
  end)
end

--- Interactive Branches manager.
---@param client SheafClient
---@param session SheafSession|nil
---@param cfg table
function M.pick_branches(client, session, cfg)
  local res, err = client:list_branches()
  if err then
    vim.notify("Sheaf branches failed: " .. err.message, vim.log.levels.ERROR)
    return
  end
  local branches = (res and res.branches) or {}
  local items = { { _action = "create", name = "+ Create New Branch..." } }
  for _, b in ipairs(branches) do
    table.insert(items, b)
  end

  vim.ui.select(items, {
    prompt = "Sheaf Branches",
    format_item = function(b)
      if b._action == "create" then
        return b.name
      end
      return string.format("%-24s (at #%d, %d files)", b.name, b.at or 0, b.files or 0)
    end,
  }, function(choice)
    if not choice then
      return
    end
    if choice._action == "create" then
      vim.ui.input({ prompt = "New Branch name: " }, function(name)
        if name and vim.trim(name) ~= "" then
          local _, c_err = client:create_branch(vim.trim(name))
          if c_err then
            vim.notify("Sheaf branch create failed: " .. c_err.message, vim.log.levels.ERROR)
          else
            vim.notify("Sheaf: created Branch '" .. vim.trim(name) .. "'", vim.log.levels.INFO)
          end
        end
      end)
      return
    end
    vim.ui.select(
      { "Diff Branch to Live (@)", "Rewind to Branch" },
      { prompt = "Action for Branch '" .. choice.name .. "':" },
      function(action)
        if action == "Diff Branch to Live (@)" then
          diff_mod.open_range_diff(client, "branch:" .. choice.name, "@")
        elseif action == "Rewind to Branch" then
          undo_mod.run_mutation(client, session, cfg, "rewind to Branch '" .. choice.name .. "'", function(force)
            return client:rewind({ target = "branch:" .. choice.name, force = force, session = session and session.session_id or nil })
          end)
        end
      end
    )
  end)
end

return M
