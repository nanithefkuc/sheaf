-- Auto-register `:Sheaf*` commands when the plugin is on `runtimepath`.
-- Call `require("sheaf").setup({ ... })` in your Neovim config to enable
-- session registration, dirty-buffer guards, and pre-save draft capture.

if vim.g.loaded_sheaf_nvim then
  return
end
vim.g.loaded_sheaf_nvim = 1

require("sheaf").register_commands()
