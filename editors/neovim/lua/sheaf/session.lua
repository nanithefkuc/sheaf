--- Neovim session manager for Sheaf v2:
--- - Registers `human/neovim` session identity (§4.6)
--- - Streams modified buffer paths for DirtyBuffer hazard guards (§4.7)
--- - Streams debounced pre-save buffer drafts (§4.8)

local uv = vim.uv or vim.loop
local client_mod = require("sheaf.client")

local M = {}

local MAX_DRAFT_BYTES = 1024 * 1024

---@class SheafSession
---@field session_id string
---@field private get_client fun():SheafClient|nil
---@field private get_config fun():table
---@field private on_activity fun()
---@field private registered_root string|nil
---@field private dirty_timer userdata|nil
---@field private draft_timers table<string, userdata>
---@field private last_dirty_key string
---@field private augroup number|nil
local Session = {}
Session.__index = Session

local function make_session_id()
  local pid = vim.fn.getpid()
  local rand = math.floor((uv.hrtime() % 0xffffffff))
  return string.format("neovim-%d-%08x", pid, rand)
end

---@param get_client fun():SheafClient|nil
---@param get_config fun():table
---@param on_activity? fun()
---@return SheafSession
function M.new(get_client, get_config, on_activity)
  local self = setmetatable({
    session_id = make_session_id(),
    get_client = get_client,
    get_config = get_config,
    on_activity = on_activity or function() end,
    registered_root = nil,
    dirty_timer = nil,
    draft_timers = {},
    last_dirty_key = "",
    augroup = nil,
  }, Session)
  return self
end

function Session:attach_autocmds()
  if self.augroup then
    pcall(vim.api.nvim_del_augroup_by_id, self.augroup)
  end
  self.augroup = vim.api.nvim_create_augroup("SheafSession", { clear = true })

  vim.api.nvim_create_autocmd({ "BufEnter", "DirChanged" }, {
    group = self.augroup,
    callback = function()
      self:ensure_registered()
    end,
  })

  vim.api.nvim_create_autocmd({ "TextChanged", "TextChangedI", "TextChangedP" }, {
    group = self.augroup,
    callback = function(ev)
      self:handle_buf_changed(ev.buf)
    end,
  })

  vim.api.nvim_create_autocmd("BufWritePost", {
    group = self.augroup,
    callback = function(ev)
      self:handle_buf_saved(ev.buf)
    end,
  })

  vim.api.nvim_create_autocmd({ "BufDelete", "BufWipeout", "BufUnload" }, {
    group = self.augroup,
    callback = function(ev)
      self:handle_buf_closed(ev.buf)
    end,
  })

  vim.api.nvim_create_autocmd("VimLeavePre", {
    group = self.augroup,
    callback = function()
      self:clear_on_shutdown()
    end,
  })
end

function Session:reset_registration()
  self.registered_root = nil
  self.last_dirty_key = ""
end

---@param cb? fun(ok: boolean)
function Session:ensure_registered(cb)
  local client = self.get_client()
  if not client then
    self.registered_root = nil
    if cb then
      cb(false)
    end
    return
  end
  if self.registered_root == client.root then
    if cb then
      cb(true)
    end
    return
  end
  local cfg = self.get_config()
  client:register_session(self.session_id, cfg.actor_name or "human/neovim", function(err)
    if err then
      self.registered_root = nil
      if cb then
        cb(false)
      end
      return
    end
    self.registered_root = client.root
    self.last_dirty_key = ""
    self:sync_dirty_buffers_now(function()
      if cb then
        cb(true)
      end
    end)
  end)
end

---@param bufnr number
---@param root string
---@return string|nil
function Session:rel_path_for_buf(bufnr, root)
  if not vim.api.nvim_buf_is_valid(bufnr) then
    return nil
  end
  if vim.bo[bufnr].buftype ~= "" then
    return nil
  end
  local name = vim.api.nvim_buf_get_name(bufnr)
  if not name or name == "" then
    return nil
  end
  return client_mod.rel_path(name, root)
end

---@param bufnr number
function Session:handle_buf_changed(bufnr)
  local client = self.get_client()
  if not client then
    return
  end
  local rel = self:rel_path_for_buf(bufnr, client.root)
  if not rel then
    return
  end
  self:ensure_registered()
  self:schedule_dirty_sync()

  local cfg = self.get_config()
  if cfg.enable_drafts and vim.bo[bufnr].modified then
    self:schedule_draft_put(client, rel, bufnr, math.max(300, cfg.draft_debounce_ms or 1500))
  end
end

---@param bufnr number
function Session:handle_buf_saved(bufnr)
  local client = self.get_client()
  if not client then
    return
  end
  local rel = self:rel_path_for_buf(bufnr, client.root)
  if not rel then
    return
  end
  self:cancel_draft_timer(rel)
  self:sync_dirty_buffers_now()
  vim.defer_fn(function()
    self.on_activity()
  end, 250)
end

---@param bufnr number
function Session:handle_buf_closed(bufnr)
  local client = self.get_client()
  if not client then
    return
  end
  local rel = self:rel_path_for_buf(bufnr, client.root)
  if rel then
    self:cancel_draft_timer(rel)
    self:schedule_dirty_sync()
  end
end

---@param rel string
function Session:cancel_draft_timer(rel)
  local t = self.draft_timers[rel]
  if t then
    if not t:is_closing() then
      t:stop()
      t:close()
    end
    self.draft_timers[rel] = nil
  end
end

function Session:schedule_dirty_sync()
  local cfg = self.get_config()
  if not cfg.enable_dirty_buffers then
    return
  end
  if self.dirty_timer and not self.dirty_timer:is_closing() then
    self.dirty_timer:stop()
    self.dirty_timer:close()
  end
  local delay = math.max(50, cfg.dirty_debounce_ms or 150)
  local timer = uv.new_timer()
  self.dirty_timer = timer
  timer:start(delay, 0, function()
    if not timer:is_closing() then
      timer:stop()
      timer:close()
    end
    if self.dirty_timer == timer then
      self.dirty_timer = nil
    end
    vim.schedule(function()
      self:sync_dirty_buffers_now()
    end)
  end)
end

--- Collect all currently modified file buffers under `root`.
---@param root string
---@return string[]
function Session:collect_dirty_paths(root)
  local paths = {}
  local seen = {}
  for _, bufnr in ipairs(vim.api.nvim_list_bufs()) do
    if vim.api.nvim_buf_is_loaded(bufnr) and vim.bo[bufnr].modified then
      local rel = self:rel_path_for_buf(bufnr, root)
      if rel and not seen[rel] then
        seen[rel] = true
        table.insert(paths, rel)
      end
    end
  end
  table.sort(paths)
  return paths
end

---@param cb? fun(err: SheafError|nil)
function Session:sync_dirty_buffers_now(cb)
  local client = self.get_client()
  if not client then
    if cb then
      cb(nil)
    end
    return
  end
  local cfg = self.get_config()
  local paths = cfg.enable_dirty_buffers and self:collect_dirty_paths(client.root) or {}
  local key = client.root .. "::" .. table.concat(paths, "|")
  if key == self.last_dirty_key then
    if cb then
      cb(nil)
    end
    return
  end
  self.last_dirty_key = key
  client:report_dirty_buffers(self.session_id, paths, function(err)
    if err then
      self.last_dirty_key = ""
    else
      self.on_activity()
    end
    if cb then
      cb(err)
    end
  end)
end

---@param bufnr number
---@return string
local function buffer_text(bufnr)
  local lines = vim.api.nvim_buf_get_lines(bufnr, 0, -1, false)
  local text = table.concat(lines, "\n")
  if vim.bo[bufnr].endofline and not vim.bo[bufnr].binary then
    text = text .. "\n"
  end
  return text
end

---@param client SheafClient
---@param rel string
---@param bufnr number
---@param debounce_ms number
function Session:schedule_draft_put(client, rel, bufnr, debounce_ms)
  self:cancel_draft_timer(rel)
  local timer = uv.new_timer()
  self.draft_timers[rel] = timer
  timer:start(debounce_ms, 0, function()
    if not timer:is_closing() then
      timer:stop()
      timer:close()
    end
    if self.draft_timers[rel] == timer then
      self.draft_timers[rel] = nil
    end
    vim.schedule(function()
      if not vim.api.nvim_buf_is_valid(bufnr) or not vim.bo[bufnr].modified then
        return
      end
      local text = buffer_text(bufnr)
      if #text > MAX_DRAFT_BYTES then
        return
      end
      local tick = vim.api.nvim_buf_get_changedtick(bufnr)
      client:put_draft(self.session_id, rel, text, tick, function(err)
        if not err then
          self.on_activity()
        end
      end)
    end)
  end)
end

--- Synchronously clear dirty buffers on VimLeavePre so sheafd never retains stale hazards.
function Session:clear_on_shutdown()
  if self.dirty_timer and not self.dirty_timer:is_closing() then
    self.dirty_timer:stop()
    self.dirty_timer:close()
    self.dirty_timer = nil
  end
  for rel, t in pairs(self.draft_timers) do
    if not t:is_closing() then
      t:stop()
      t:close()
    end
    self.draft_timers[rel] = nil
  end
  local client = self.get_client()
  if client then
    pcall(function()
      client:call("dirty_buffers", { session = self.session_id, paths = {} }, 1500)
    end)
  end
end

function Session:dispose()
  self:clear_on_shutdown()
  if self.augroup then
    pcall(vim.api.nvim_del_augroup_by_id, self.augroup)
    self.augroup = nil
  end
end

M.Session = Session

return M
