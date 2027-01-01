--- Selective undo / redo / rewind with DirtyBuffer hazard prompts (§4.7)
--- and native Neovim undo fall-through (§4.8).

local M = {}

---@param client SheafClient
---@param auto_reload boolean
local function reload_buffers(client, auto_reload)
  if not auto_reload then
    return
  end
  vim.schedule(function()
    pcall(vim.cmd, "checktime")
  end)
end

--- Save all modified buffers matching the hazard paths (or all modified buffers under root).
---@param client SheafClient
---@param hazard_paths string[]
local function save_hazard_buffers(client, hazard_paths)
  local want = {}
  for _, p in ipairs(hazard_paths) do
    want[client.root .. "/" .. p] = true
  end
  for _, bufnr in ipairs(vim.api.nvim_list_bufs()) do
    if vim.api.nvim_buf_is_loaded(bufnr) and vim.bo[bufnr].modified then
      local name = vim.api.nvim_buf_get_name(bufnr)
      if want[name] then
        vim.api.nvim_buf_call(bufnr, function()
          vim.cmd("silent write")
        end)
      end
    end
  end
end

--- Extract dirty-buffer hazard paths from an RPC error if present.
---@param err SheafError|nil
---@return string[]|nil
local function extract_dirty_hazards(err)
  if not err or not err.rpc then
    return nil
  end
  if err.code ~= "dirty_buffer_hazard" and not (err.message and err.message:find("dirty buffer", 1, true)) then
    return nil
  end
  local paths = {}
  local data = err.data
  if type(data) == "table" then
    local list = data.dirty_buffer_hazards or data.hazards or data
    if type(list) == "table" then
      for _, h in ipairs(list) do
        if type(h) == "table" and type(h.path) == "string" then
          table.insert(paths, h.path)
        elseif type(h) == "string" then
          table.insert(paths, h)
        end
      end
    end
  end
  return paths
end

--- Execute a Sheaf mutation (`undo`, `redo`, `rewind`, or `apply_view`) with
--- interactive DirtyBuffer hazard handling and automatic buffer reload.
---@param client SheafClient
---@param session SheafSession|nil
---@param cfg table
---@param label string
---@param fn fun(force: boolean): any, SheafError|nil
---@param on_done? fun(ok: boolean, res: any)
function M.run_mutation(client, session, cfg, label, fn, on_done)
  local res, err = fn(false)
  if not err then
    reload_buffers(client, cfg.auto_reload ~= false)
    vim.notify("Sheaf: " .. label .. " succeeded", vim.log.levels.INFO)
    if on_done then
      on_done(true, res)
    end
    return
  end

  local hazards = extract_dirty_hazards(err)
  if hazards then
    local summary = #hazards > 0 and table.concat(hazards, ", ") or "unsaved editor buffer(s)"
    vim.ui.select(
      { "Save & Retry", "Force Overwrite", "Cancel" },
      { prompt = string.format("Sheaf: %s would overwrite unsaved buffer(s): %s", label, summary) },
      function(choice)
        if choice == "Save & Retry" then
          save_hazard_buffers(client, hazards)
          if session then
            session:sync_dirty_buffers_now()
          end
          local r2, e2 = fn(false)
          if e2 then
            vim.notify(string.format("Sheaf: %s failed: %s", label, e2.message), vim.log.levels.ERROR)
            if on_done then
              on_done(false, nil)
            end
          else
            reload_buffers(client, cfg.auto_reload ~= false)
            vim.notify("Sheaf: " .. label .. " succeeded", vim.log.levels.INFO)
            if on_done then
              on_done(true, r2)
            end
          end
        elseif choice == "Force Overwrite" then
          local r2, e2 = fn(true)
          if e2 then
            vim.notify(string.format("Sheaf: %s failed: %s", label, e2.message), vim.log.levels.ERROR)
            if on_done then
              on_done(false, nil)
            end
          else
            reload_buffers(client, cfg.auto_reload ~= false)
            vim.notify("Sheaf: " .. label .. " forced", vim.log.levels.WARN)
            if on_done then
              on_done(true, r2)
            end
          end
        else
          if on_done then
            on_done(false, nil)
          end
        end
      end
    )
    return
  end

  vim.notify(string.format("Sheaf: %s failed: %s", label, err.message), vim.log.levels.ERROR)
  if on_done then
    on_done(false, nil)
  end
end

--- Undo the most recent `[ON]` Sheet touching the current buffer's file.
---@param client SheafClient
---@param session SheafSession|nil
---@param cfg table
---@param rel_path string
---@param on_done? fun(ok: boolean, sheet_lsn: number|nil)
function M.undo_last_for_file(client, session, cfg, rel_path, on_done)
  local log_res, err = client:log({ path = rel_path, follow = true, limit = 50 })
  if err then
    vim.notify("Sheaf log failed: " .. err.message, vim.log.levels.ERROR)
    if on_done then
      on_done(false, nil)
    end
    return
  end
  local target = nil
  for _, entry in ipairs((log_res and log_res.entries) or {}) do
    if entry.kind == "sheet" and entry.on then
      target = entry
      break
    end
  end
  if not target then
    vim.notify("Sheaf: no active Sheets to undo for " .. rel_path, vim.log.levels.INFO)
    if on_done then
      on_done(false, nil)
    end
    return
  end

  M.run_mutation(
    client,
    session,
    cfg,
    string.format("undo Sheet #%d (%s)", target.lsn, rel_path),
    function(force)
      return client:undo({
        sheets = { target.lsn },
        force = force,
        session = session and session.session_id or nil,
      })
    end,
    function(ok)
      if on_done then
        on_done(ok, target.lsn)
      end
    end
  )
end

--- Native undo fall-through (§4.8):
--- If Neovim's own undo tree still has undoable states (`undotree().seq_cur > 0`),
--- runs native `u`. Once exhausted, falls through to Sheaf to undo the previous
--- `[ON]` Sheet for the current file.
---@param get_client fun():SheafClient|nil
---@param session SheafSession|nil
---@param cfg table
---@param rel_path_fn fun(root: string):string|nil
---@return boolean fell_through
function M.undo_or_fallthrough(get_client, session, cfg, rel_path_fn)
  local tree = vim.fn.undotree()
  if tree and tree.seq_cur and tree.seq_cur > 0 then
    vim.cmd("normal! u")
    return false
  end

  local client = get_client()
  if not client then
    vim.cmd("normal! u")
    return false
  end
  local rel = rel_path_fn(client.root)
  if not rel then
    vim.cmd("normal! u")
    return false
  end

  M.undo_last_for_file(client, session, cfg, rel)
  return true
end

return M
