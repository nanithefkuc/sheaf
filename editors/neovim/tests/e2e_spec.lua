--- Headless Neovim E2E test suite for editors/neovim against a real v2 `sheafd`.
--- Invoked by `editors/neovim/tests/run_tests.sh`.

local uv = vim.uv or vim.loop

local function fail(msg)
  io.stderr:write("FAIL: " .. tostring(msg) .. "\n")
  vim.cmd("cq 1")
end

local function assert_eq(actual, expected, label)
  if actual ~= expected then
    fail(string.format("%s: expected %s, got %s", label or "assert_eq", vim.inspect(expected), vim.inspect(actual)))
  end
end

local function assert_ok(cond, label)
  if not cond then
    fail(label or "assertion failed")
  end
end

local function wait_until(fn, timeout_ms, label)
  local ok = vim.wait(timeout_ms or 15000, function()
    local success, res = pcall(fn)
    return success and res == true
  end, 50)
  if not ok then
    fail("timed out waiting for: " .. (label or "condition"))
  end
end

local bin_dir = vim.env.SHEAF_TEST_BIN_DIR
assert_ok(bin_dir and bin_dir ~= "", "SHEAF_TEST_BIN_DIR must be set")
local sheaf_bin = bin_dir .. "/sheaf"
local sheafd_bin = bin_dir .. "/sheafd"

local client_mod = require("sheaf.client")
local diff_mod = require("sheaf.diff")
local sheaf = require("sheaf")

local tmp_root = vim.fn.tempname()
vim.fn.mkdir(tmp_root .. "/src", "p")
local hello_path = tmp_root .. "/src/hello.lua"
vim.fn.writefile({ 'local greeting = "hello v1"', "return greeting" }, hello_path)

local daemon_handle = nil
local function cleanup()
  if sheaf.get_session() then
    pcall(function()
      sheaf.get_session():dispose()
    end)
  end
  if daemon_handle then
    pcall(function()
      daemon_handle:kill(15)
    end)
    pcall(function()
      daemon_handle:wait(3000)
    end)
  end
  pcall(vim.fn.delete, tmp_root, "rf")
end

local ok_run, run_err = xpcall(function()
  -- 1. Before init: not enrolled.
  assert_eq(client_mod.is_enrolled_v2(tmp_root), false, "not enrolled before init")
  assert_eq(client_mod.find_root(tmp_root .. "/src"), nil, "find_root nil before init")

  -- 2. Initialize v2 store via CLI.
  local init_res = vim.system({ sheaf_bin, "--root", tmp_root, "init" }, { cwd = "/", text = true }):wait()
  assert_eq(init_res.code, 0, "sheaf init exit code: " .. (init_res.stderr or ""))
  assert_eq(client_mod.is_enrolled_v2(tmp_root), true, "enrolled after init")
  assert_eq(client_mod.find_root(tmp_root .. "/src"), uv.fs_realpath(tmp_root), "find_root resolves parent")

  local real_root = uv.fs_realpath(tmp_root)
  local client = client_mod.new(real_root, { binary_path = sheaf_bin })

  -- 3. Before daemon starts: status returns daemon_offline error.
  local _, offline_err = client:status()
  assert_ok(offline_err ~= nil and offline_err.offline == true, "offline error before daemon starts")

  -- 4. Spawn live v2 sheafd.
  daemon_handle = vim.system({ sheafd_bin, "run", "--root", real_root, "--backend", "watcher" }, { cwd = "/" })
  wait_until(function()
    local st, err = client:status()
    return err == nil and st ~= nil and st.watching >= 1
  end, 15000, "sheafd ready and watching")

  local st1, st1_err = client:status()
  assert_eq(st1_err, nil, "status err nil")
  assert_eq(st1.enrolled, true, "status enrolled")
  assert_eq(st1.backend, "watcher", "status backend watcher")
  assert_eq(st1.open_conflicts, 0, "status open_conflicts 0")

  -- 5. Setup plugin, open file in Neovim, verify session registration + statusline.
  sheaf.setup({
    binary_path = sheaf_bin,
    actor_name = "human/neovim",
    enable_dirty_buffers = true,
    enable_drafts = true,
    dirty_debounce_ms = 60,
    draft_debounce_ms = 350,
    status_poll_ms = 0,
  })

  vim.cmd("edit " .. vim.fn.fnameescape(real_root .. "/src/hello.lua"))
  local active_client = sheaf.get_client()
  assert_ok(active_client ~= nil and active_client.root == real_root, "get_client resolves active buffer root")

  -- 6. Make an edit and save -> verify Sheet captured, log & diff work.
  local lsn_before = st1.last_lsn
  vim.api.nvim_buf_set_lines(0, 0, -1, false, { 'local greeting = "hello v2"', "local extra = 42", "return greeting" })
  vim.cmd("silent write")

  wait_until(function()
    local st = client:status()
    return st ~= nil and st.last_lsn > lsn_before
  end, 10000, "second edit captured")

  local log_res, log_err = client:log({ path = "src/hello.lua", follow = true, limit = 20 })
  assert_eq(log_err, nil, "log err nil")
  local sheets = {}
  for _, e in ipairs(log_res.entries or {}) do
    if e.kind == "sheet" and e.on then
      table.insert(sheets, e)
    end
  end
  assert_ok(#sheets >= 2, "at least 2 active sheets")
  local newest_lsn = sheets[1].lsn

  local sheet_diff, diff_err = client:diff({ sheet = newest_lsn })
  assert_eq(diff_err, nil, "sheet diff err nil")
  assert_eq(#sheet_diff.files, 1, "sheet diff 1 file")
  assert_ok((sheet_diff.files[1].before.text or ""):find("hello v1", 1, true) ~= nil, "diff before has v1")
  assert_ok((sheet_diff.files[1].after.text or ""):find("hello v2", 1, true) ~= nil, "diff after has v2")

  -- 7. Test side-by-side diff UI opens cleanly without errors.
  diff_mod.open_sheet_diff(client, newest_lsn, "src/hello.lua")
  assert_eq(vim.fn.tabpagenr("$"), 2, "diff opened in new tab")
  vim.cmd("tabclose")

  -- 8. Test dirty-buffer hazard guard (§4.7) and debounced draft capture (§4.8).
  vim.api.nvim_buf_set_lines(0, 0, -1, false, { 'local greeting = "unsaved draft v3"', "return greeting" })
  vim.api.nvim_exec_autocmds("TextChanged", { buffer = 0 })

  wait_until(function()
    local st = client:status()
    return st ~= nil and type(st.dirty_buffers) == "table" and #st.dirty_buffers == 1 and st.dirty_buffers[1].path == "src/hello.lua"
  end, 5000, "dirty buffer reported to sheafd")

  -- Attempting undo without force must be rejected with dirty_buffer_hazard.
  local _, haz_err = client:undo({ sheets = { newest_lsn } })
  assert_ok(haz_err ~= nil and haz_err.rpc == true, "undo rejected while buffer dirty")

  -- Wait for debounced draft snapshot to land.
  wait_until(function()
    local d_res, d_err = client:list_drafts("src/hello.lua")
    return d_err == nil and d_res ~= nil and type(d_res.drafts) == "table" and #d_res.drafts >= 1
  end, 5000, "debounced draft captured by sheafd")

  local got_draft, got_err = client:get_draft("src/hello.lua")
  assert_eq(got_err, nil, "get_draft err nil")
  assert_ok(got_draft.draft ~= nil and (got_draft.draft.text or ""):find("unsaved draft v3", 1, true) ~= nil, "draft text matches buffer")

  -- Save buffer -> dirty buffer clears.
  vim.cmd("silent write")
  wait_until(function()
    local st = client:status()
    return st ~= nil and type(st.dirty_buffers) == "table" and #st.dirty_buffers == 0
  end, 5000, "dirty buffer cleared after save")

  -- 9. Chapter + Grep + Views + Native undo fall-through.
  local _, chap_err = client:chapter("before-fallthrough", { pinned = false })
  assert_eq(chap_err, nil, "chapter creation succeeds")

  local grep_res, grep_err = client:grep({ pattern = "unsaved draft v3", history = true })
  assert_eq(grep_err, nil, "grep err nil")
  assert_ok((grep_res.count or 0) >= 1, "grep found saved v3 text")

  local _, spawn_err = client:spawn_view("nvim-test-view")
  assert_eq(spawn_err, nil, "view spawn succeeds")
  local views_res, views_err = client:list_views()
  assert_eq(views_err, nil, "view list succeeds")
  assert_eq(#views_res.views, 1, "1 active view")
  local _, drop_err = client:drop_view("nvim-test-view")
  assert_eq(drop_err, nil, "view drop succeeds")

  -- Reopen fresh buffer (empty Neovim undotree -> seq_cur == 0) and verify undo_or_fallthrough invokes Sheaf!
  vim.cmd("bwipeout!")
  vim.cmd("edit " .. vim.fn.fnameescape(real_root .. "/src/hello.lua"))
  assert_eq(vim.fn.undotree().seq_cur, 0, "fresh buffer has empty native undo stack")
  local fell = sheaf.undo_or_fallthrough()
  assert_eq(fell, true, "undo_or_fallthrough fell through to Sheaf")

  -- File on disk should have reverted from v3 back to v2!
  wait_until(function()
    local content = table.concat(vim.fn.readfile(real_root .. "/src/hello.lua"), "\n")
    return content:find("hello v2", 1, true) ~= nil
  end, 5000, "file reverted via Sheaf undo fall-through")

  -- Statusline refreshes cleanly.
  sheaf.refresh_status()
  wait_until(function()
    return sheaf.statusline():find("Sheaf%[W%]", 1) ~= nil
  end, 5000, "statusline shows Sheaf[W]")

  io.stdout:write("PASS: all editors/neovim e2e tests succeeded\n")
end, debug.traceback)

cleanup()
if not ok_run then
  fail(run_err)
end
vim.cmd("qa!")
