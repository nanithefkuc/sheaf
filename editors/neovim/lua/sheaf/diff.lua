--- Native side-by-side diff and read-only snapshot viewer for Sheaf v2.

local M = {}

---@param text string|nil
---@return string[]
local function split_lines(text)
  if not text or text == "" then
    return {}
  end
  local clean = text:gsub("\r\n", "\n")
  if clean:sub(-1) == "\n" then
    clean = clean:sub(1, -2)
  end
  return vim.split(clean, "\n", { plain = true })
end

---@param rel_path string|nil
---@param bufnr number
local function apply_filetype(rel_path, bufnr)
  if not rel_path or rel_path == "" then
    return
  end
  local ft = vim.filetype.match({ filename = rel_path, buf = bufnr })
  if ft and ft ~= "" then
    vim.bo[bufnr].filetype = ft
  end
end

---@param name string
---@param lines string[]
---@param rel_path? string
---@return number bufnr
local function create_scratch_buf(name, lines, rel_path)
  local bufnr = vim.api.nvim_create_buf(false, true)
  vim.bo[bufnr].buftype = "nofile"
  vim.bo[bufnr].bufhidden = "wipe"
  vim.bo[bufnr].swapfile = false
  vim.api.nvim_buf_set_lines(bufnr, 0, -1, false, lines)
  vim.bo[bufnr].modifiable = false
  vim.bo[bufnr].readonly = true
  pcall(vim.api.nvim_buf_set_name, bufnr, name)
  apply_filetype(rel_path, bufnr)
  return bufnr
end

--- Open a read-only vertical side-by-side diff in a new tabpage.
---@param left_title string
---@param left_text string|nil
---@param right_title string
---@param right_text string|nil
---@param rel_path? string
function M.open_side_by_side(left_title, left_text, right_title, right_text, rel_path)
  vim.cmd("tabnew")
  local left_buf = create_scratch_buf(left_title, split_lines(left_text), rel_path)
  local left_win = vim.api.nvim_get_current_win()
  vim.api.nvim_win_set_buf(left_win, left_buf)

  vim.cmd("vsplit")
  local right_win = vim.api.nvim_get_current_win()
  local right_buf = create_scratch_buf(right_title, split_lines(right_text), rel_path)
  vim.api.nvim_win_set_buf(right_win, right_buf)

  vim.api.nvim_set_current_win(left_win)
  vim.cmd("diffthis")
  vim.api.nvim_set_current_win(right_win)
  vim.cmd("diffthis")

  -- Convenient `q` binding in both diff buffers to close the diff tab.
  for _, b in ipairs({ left_buf, right_buf }) do
    vim.keymap.set("n", "q", "<cmd>tabclose<cr>", { buffer = b, silent = true, desc = "Close Sheaf diff tab" })
  end
end

--- Open a read-only snapshot buffer for a single file at a given LSN or Sheet.
---@param client SheafClient
---@param rel_path string
---@param ref number|string
---@param line? number
---@param col? number
function M.open_snapshot(client, rel_path, ref, line, col)
  local res, err = client:diff({ path = rel_path, from = ref, to = ref })
  if err then
    vim.notify("Sheaf snapshot failed: " .. err.message, vim.log.levels.ERROR)
    return
  end
  local entry = res and res.files and res.files[1]
  local img = entry and entry.after
  local text = img and img.text
  if not text then
    vim.notify(string.format("Sheaf: no text snapshot for %s @ %s", rel_path, tostring(ref)), vim.log.levels.WARN)
    return
  end

  local title = string.format("sheaf://%s@%s", rel_path, tostring(ref))
  local bufnr = create_scratch_buf(title, split_lines(text), rel_path)
  vim.api.nvim_set_current_buf(bufnr)
  vim.keymap.set("n", "q", "<cmd>bd!<cr>", { buffer = bufnr, silent = true, desc = "Close Sheaf snapshot" })

  if line and line >= 1 then
    local max_line = vim.api.nvim_buf_line_count(bufnr)
    local target_line = math.min(line, math.max(1, max_line))
    local target_col = math.max(0, (col or 1) - 1)
    pcall(vim.api.nvim_win_set_cursor, 0, { target_line, target_col })
    vim.cmd("normal! zz")
  end
end

--- Open a side-by-side diff for a single Sheet (exact before = parents, after = parents U {sheet}).
---@param client SheafClient
---@param sheet_lsn number
---@param preferred_path? string
function M.open_sheet_diff(client, sheet_lsn, preferred_path)
  local res, err = client:diff({ sheet = sheet_lsn })
  if err then
    vim.notify("Sheaf diff failed: " .. err.message, vim.log.levels.ERROR)
    return
  end
  local files = (res and res.files) or {}
  if #files == 0 then
    vim.notify(string.format("Sheaf: Sheet #%d has no file changes", sheet_lsn), vim.log.levels.INFO)
    return
  end

  local chosen = nil
  if preferred_path then
    for _, f in ipairs(files) do
      if f.path == preferred_path then
        chosen = f
        break
      end
    end
  end
  chosen = chosen or files[1]

  local rel = chosen.path or ("file#" .. tostring(chosen.file_id))
  local before_text = (chosen.before and chosen.before.text) or ""
  local after_text = (chosen.after and chosen.after.text) or ""
  M.open_side_by_side(
    string.format("sheaf://%s (before #%d)", rel, sheet_lsn),
    before_text,
    string.format("sheaf://%s (sheet #%d)", rel, sheet_lsn),
    after_text,
    chosen.path
  )
end

--- Open a side-by-side diff between two refs (LSN, chapter:label, @, @~N) for a path.
---@param client SheafClient
---@param from_ref string|number
---@param to_ref string|number
---@param rel_path? string
function M.open_range_diff(client, from_ref, to_ref, rel_path)
  local params = { from = from_ref, to = to_ref }
  if rel_path then
    params.path = rel_path
  end
  local res, err = client:diff(params)
  if err then
    vim.notify("Sheaf diff failed: " .. err.message, vim.log.levels.ERROR)
    return
  end
  local files = {}
  for _, f in ipairs((res and res.files) or {}) do
    if f.changed then
      table.insert(files, f)
    end
  end
  if #files == 0 then
    vim.notify(string.format("Sheaf: no changes between %s and %s", tostring(from_ref), tostring(to_ref)), vim.log.levels.INFO)
    return
  end

  local function show_file(f)
    local rel = f.path or ("file#" .. tostring(f.file_id))
    M.open_side_by_side(
      string.format("sheaf://%s (%s)", rel, tostring(from_ref)),
      (f.before and f.before.text) or "",
      string.format("sheaf://%s (%s)", rel, tostring(to_ref)),
      (f.after and f.after.text) or "",
      f.path
    )
  end

  if #files == 1 then
    show_file(files[1])
  else
    vim.ui.select(files, {
      prompt = string.format("Select file to diff (%s -> %s):", tostring(from_ref), tostring(to_ref)),
      format_item = function(f)
        return f.path or ("file#" .. tostring(f.file_id))
      end,
    }, function(choice)
      if choice then
        show_file(choice)
      end
    end)
  end
end

--- Open a side-by-side diff comparing a saved/live file against a captured Draft.
---@param client SheafClient
---@param rel_path string
---@param session? string
---@param index? number
function M.open_draft_diff(client, rel_path, session, index)
  local res, err = client:get_draft(rel_path, session, index or 0)
  if err then
    vim.notify("Sheaf draft lookup failed: " .. err.message, vim.log.levels.ERROR)
    return
  end
  local draft = res and res.draft
  if not draft or draft == vim.NIL then
    vim.notify("Sheaf: no draft found for " .. rel_path, vim.log.levels.WARN)
    return
  end

  local abs = client.root .. "/" .. rel_path
  local disk_text = ""
  local ok_read, lines = pcall(vim.fn.readfile, abs)
  if ok_read and type(lines) == "table" then
    disk_text = table.concat(lines, "\n") .. "\n"
  end

  M.open_side_by_side(
    string.format("disk://%s", rel_path),
    disk_text,
    string.format("sheaf-draft://%s (session %s #%d)", rel_path, draft.session, draft.index or 0),
    draft.text or "",
    rel_path
  )
end

return M
