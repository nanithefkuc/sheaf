--- Direct Unix-domain-socket client for `sheafd` control protocol v2.
--- Uses Neovim's built-in `vim.uv` (libuv) with zero external dependencies.

local uv = vim.uv or vim.loop

local M = {}

M.PROTOCOL_VERSION = 2
M.MAX_FRAME_BYTES = 16 * 1024 * 1024
M.DEFAULT_TIMEOUT_MS = 10000

---@class SheafError
---@field code string
---@field message string
---@field offline? boolean
---@field rpc? boolean
---@field data? any

--- Read the first line of `<dir>/.sheaf/FORMAT` and check for v2 store marker.
---@param dir string
---@return boolean
function M.is_enrolled_v2(dir)
  if not dir or dir == "" then
    return false
  end
  local fmt_path = dir .. "/.sheaf/FORMAT"
  local fd = uv.fs_open(fmt_path, "r", 438)
  if not fd then
    return false
  end
  local data = uv.fs_read(fd, 128, 0)
  uv.fs_close(fd)
  if not data then
    return false
  end
  local trimmed = vim.trim(data)
  return vim.startswith(trimmed, "sheaf-v2-store")
end

--- Walk upward from `start_dir` to find the nearest enrolled Sheaf v2 root.
---@param start_dir? string
---@return string|nil
function M.find_root(start_dir)
  local cur = start_dir
  if not cur or cur == "" then
    cur = uv.cwd()
  end
  if not cur or cur == "" then
    return nil
  end
  local stat = uv.fs_stat(cur)
  if stat and stat.type == "file" then
    cur = vim.fn.fnamemodify(cur, ":h")
  end
  local real = uv.fs_realpath(cur)
  if real then
    cur = real
  else
    cur = vim.fn.fnamemodify(cur, ":p"):gsub("/+$", "")
    if cur == "" then
      cur = "/"
    end
  end

  while true do
    if M.is_enrolled_v2(cur) then
      return cur
    end
    local parent = vim.fn.fnamemodify(cur, ":h")
    if parent == cur or parent == "" then
      return nil
    end
    cur = parent
  end
end

--- Normalize a file path relative to a Sheaf root, excluding `.git/` and `.sheaf/`.
---@param abs_path string
---@param root string
---@return string|nil
function M.rel_path(abs_path, root)
  if not abs_path or abs_path == "" or not root or root == "" then
    return nil
  end
  local clean_root = root:gsub("/+$", "")
  local resolved = uv.fs_realpath(abs_path) or abs_path
  local prefix = clean_root .. "/"
  if not vim.startswith(resolved, prefix) then
    return nil
  end
  local rel = resolved:sub(#prefix + 1)
  if rel == "" or rel == ".git" or vim.startswith(rel, ".git/") or rel == ".sheaf" or vim.startswith(rel, ".sheaf/") then
    return nil
  end
  return rel
end

---@class SheafClient
---@field root string
---@field binary_path string|fun():string
---@field timeout_ms number
---@field private next_id number
local Client = {}
Client.__index = Client

---@param root string
---@param opts? { binary_path?: string|fun():string, timeout_ms?: number }
---@return SheafClient
function M.new(root, opts)
  opts = opts or {}
  return setmetatable({
    root = root:gsub("/+$", ""),
    binary_path = opts.binary_path or "sheaf",
    timeout_ms = opts.timeout_ms or M.DEFAULT_TIMEOUT_MS,
    next_id = 1,
  }, Client)
end

---@return string
function Client:socket_path()
  return self.root .. "/.sheaf/run/control-v2.sock"
end

---@return string
function Client:resolve_binary()
  if type(self.binary_path) == "function" then
    return self.binary_path()
  end
  return self.binary_path or "sheaf"
end

--- Ensure empty Lua tables serialize as JSON objects (`{}`) rather than arrays (`[]`).
---@param tbl? table
---@return table
local function as_json_object(tbl)
  if tbl == nil or next(tbl) == nil then
    return vim.empty_dict()
  end
  return tbl
end

--- Send a single JSON-RPC v2 request over `.sheaf/run/control-v2.sock` asynchronously.
---@param method string
---@param params? table
---@param cb fun(err: SheafError|nil, result: any)
function Client:call_async(method, params, cb)
  local id = self.next_id
  self.next_id = id + 1

  local req = {
    version = M.PROTOCOL_VERSION,
    id = id,
    method = method,
    params = as_json_object(params),
  }

  local ok_enc, encoded = pcall(vim.json.encode, req)
  if not ok_enc then
    vim.schedule(function()
      cb({ code = "encode_error", message = "failed to encode request: " .. tostring(encoded) }, nil)
    end)
    return
  end

  local payload = encoded .. "\n"
  if #payload >= M.MAX_FRAME_BYTES then
    vim.schedule(function()
      cb({ code = "frame_too_large", message = "control frame exceeds 16 MiB limit" }, nil)
    end)
    return
  end

  local pipe = uv.new_pipe(false)
  local timer = uv.new_timer()
  local settled = false
  local chunks = {}
  local total_bytes = 0

  local function finish(err, result)
    if settled then
      return
    end
    settled = true
    if timer and not timer:is_closing() then
      timer:stop()
      timer:close()
    end
    if pipe and not pipe:is_closing() then
      pipe:read_stop()
      pipe:close()
    end
    vim.schedule(function()
      cb(err, result)
    end)
  end

  local function handle_line(line)
    local ok_dec, resp = pcall(vim.json.decode, line)
    if not ok_dec or type(resp) ~= "table" then
      finish({ code = "decode_error", message = "invalid JSON from sheafd: " .. tostring(resp) }, nil)
      return
    end
    if resp.version ~= M.PROTOCOL_VERSION then
      finish({
        code = "protocol_mismatch",
        message = string.format("protocol version mismatch: sheafd answered v%s, expected v%d", tostring(resp.version), M.PROTOCOL_VERSION),
      }, nil)
      return
    end
    if resp.error and resp.error ~= vim.NIL then
      finish({
        rpc = true,
        code = resp.error.code or "rpc_error",
        message = resp.error.message or "unknown RPC error",
        data = resp.error.data ~= vim.NIL and resp.error.data or nil,
      }, nil)
      return
    end
    local result = resp.result
    if result == vim.NIL then
      result = nil
    end
    finish(nil, result)
  end

  timer:start(self.timeout_ms, 0, function()
    finish({
      code = "timeout",
      message = string.format('sheafd RPC "%s" timed out after %dms', method, self.timeout_ms),
    }, nil)
  end)

  pipe:connect(self:socket_path(), function(conn_err)
    if conn_err then
      local is_offline = conn_err == "ENOENT" or conn_err == "ECONNREFUSED" or conn_err == "EACCES"
      finish({
        offline = is_offline,
        code = is_offline and "daemon_offline" or tostring(conn_err),
        message = is_offline and ("sheafd is not running at " .. self.root) or ("socket connect error: " .. tostring(conn_err)),
      }, nil)
      return
    end

    pipe:read_start(function(read_err, data)
      if read_err then
        finish({ code = "read_error", message = "socket read error: " .. tostring(read_err) }, nil)
        return
      end
      if data then
        total_bytes = total_bytes + #data
        if total_bytes > M.MAX_FRAME_BYTES then
          finish({ code = "frame_too_large", message = "sheafd response exceeded 16 MiB limit" }, nil)
          return
        end
        local nl = data:find("\n", 1, true)
        if nl then
          table.insert(chunks, data:sub(1, nl - 1))
          handle_line(table.concat(chunks))
        else
          table.insert(chunks, data)
        end
      else
        local buf = vim.trim(table.concat(chunks))
        if #buf > 0 then
          handle_line(buf)
        else
          finish({ code = "eof", message = "sheafd closed connection before responding" }, nil)
        end
      end
    end)

    pipe:write(payload, function(write_err)
      if write_err then
        finish({ code = "write_error", message = "socket write error: " .. tostring(write_err) }, nil)
      end
    end)
  end)
end

--- Synchronous RPC call backed by `vim.wait`. Returns `result, err`.
---@param method string
---@param params? table
---@param timeout_ms? number
---@return any, SheafError|nil
function Client:call(method, params, timeout_ms)
  local done = false
  local out_err, out_res
  self:call_async(method, params, function(err, res)
    out_err = err
    out_res = res
    done = true
  end)
  local wait_ms = timeout_ms or (self.timeout_ms + 500)
  local ok = vim.wait(wait_ms, function()
    return done
  end, 10)
  if not ok then
    return nil, {
      code = "timeout",
      message = string.format('sheafd RPC "%s" timed out waiting in Neovim', method),
    }
  end
  return out_res, out_err
end

--- Dispatch helper: if `cb` is provided, runs async; otherwise blocks and returns `res, err`.
---@param method string
---@param params? table
---@param cb? fun(err: SheafError|nil, result: any)
function Client:_dispatch(method, params, cb)
  if cb then
    self:call_async(method, params, cb)
    return nil
  end
  return self:call(method, params)
end

-- ---- Typed RPC wrappers ---------------------------------------------------

function Client:status(cb)
  return self:_dispatch("status", {}, cb)
end

function Client:log(params, cb)
  return self:_dispatch("log", params or {}, cb)
end

function Client:diff(params, cb)
  return self:_dispatch("diff", params or {}, cb)
end

function Client:doctor(cb)
  return self:_dispatch("doctor", {}, cb)
end

function Client:reconcile(cb)
  return self:_dispatch("reconcile", {}, cb)
end

function Client:register_session(session, actor, cb)
  return self:_dispatch("register_session", { session = session, actor = actor }, cb)
end

function Client:report_dirty_buffers(session, paths, cb)
  return self:_dispatch("dirty_buffers", { session = session, paths = paths or {} }, cb)
end

function Client:put_draft(session, rel_path, text, version, cb)
  local params = {
    action = "put",
    session = session,
    path = rel_path,
    text = text,
  }
  if version ~= nil then
    params.version = version
  end
  return self:_dispatch("draft", params, cb)
end

function Client:list_drafts(filter_path, filter_session, cb)
  local params = { action = "list" }
  if filter_path then
    params.path = filter_path
  end
  if filter_session then
    params.session = filter_session
  end
  return self:_dispatch("draft", params, cb)
end

function Client:get_draft(rel_path, session, index, cb)
  local params = {
    action = "get",
    path = rel_path,
    index = index or 0,
  }
  if session then
    params.session = session
  end
  return self:_dispatch("draft", params, cb)
end

function Client:clear_drafts(session, rel_path, cb)
  local params = { action = "clear", session = session }
  if rel_path then
    params.path = rel_path
  end
  return self:_dispatch("draft", params, cb)
end

function Client:chapter(label, opts, cb)
  opts = opts or {}
  local params = {
    label = label,
    pinned = opts.pinned or false,
  }
  if opts.scope then
    params.scope = opts.scope
  end
  return self:_dispatch("chapter", params, cb)
end

function Client:undo(params, cb)
  return self:_dispatch("undo", params or {}, cb)
end

function Client:redo(params, cb)
  return self:_dispatch("redo", params or {}, cb)
end

function Client:rewind(params, cb)
  return self:_dispatch("rewind", params or {}, cb)
end

function Client:grep(params, cb)
  return self:_dispatch("grep", params or {}, cb)
end

function Client:up(force, cb)
  return self:_dispatch("up", { force = force or false }, cb)
end

function Client:down(lazy, cb)
  return self:_dispatch("down", { lazy = lazy or false }, cb)
end

function Client:list_views(cb)
  return self:_dispatch("view", { action = "list" }, cb)
end

function Client:spawn_view(name, cb)
  return self:_dispatch("view", { action = "spawn", name = name }, cb)
end

function Client:diff_view(name, cb)
  return self:_dispatch("view", { action = "diff", name = name }, cb)
end

function Client:apply_view(name, opts, cb)
  opts = opts or {}
  local params = {
    action = "apply",
    name = name,
    force = opts.force or false,
    dry_run = opts.dry_run or false,
  }
  if opts.paths then
    params.paths = opts.paths
  end
  return self:_dispatch("view", params, cb)
end

function Client:drop_view(name, cb)
  return self:_dispatch("view", { action = "drop", name = name }, cb)
end

function Client:list_branches(cb)
  return self:_dispatch("branch", { action = "list" }, cb)
end

function Client:create_branch(name, at, cb)
  local params = { action = "create", name = name }
  if at ~= nil then
    params.at = at
  end
  return self:_dispatch("branch", params, cb)
end

-- ---- CLI lifecycle helpers (for init / daemon start / stop) ---------------

---@param args string[]
---@param cb? fun(err: SheafError|nil, out: { stdout: string, stderr: string }|nil)
function Client:run_cli(args, cb)
  local cmd = { self:resolve_binary(), "--root", self.root }
  for _, a in ipairs(args) do
    table.insert(cmd, a)
  end

  if cb then
    vim.system(cmd, { cwd = "/", text = true }, function(obj)
      vim.schedule(function()
        if obj.code == 0 then
          cb(nil, { stdout = obj.stdout or "", stderr = obj.stderr or "" })
        else
          local msg = vim.trim(obj.stderr or "")
          if msg == "" then
            msg = vim.trim(obj.stdout or "")
          end
          if msg == "" then
            msg = string.format("%s exited with code %d", cmd[1], obj.code)
          end
          cb({ code = "cli_error", message = msg }, nil)
        end
      end)
    end)
    return nil
  end

  local obj = vim.system(cmd, { cwd = "/", text = true }):wait()
  if obj.code == 0 then
    return { stdout = obj.stdout or "", stderr = obj.stderr or "" }, nil
  end
  local msg = vim.trim(obj.stderr or "")
  if msg == "" then
    msg = vim.trim(obj.stdout or "")
  end
  if msg == "" then
    msg = string.format("%s exited with code %d", cmd[1], obj.code)
  end
  return nil, { code = "cli_error", message = msg }
end

M.Client = Client

return M
