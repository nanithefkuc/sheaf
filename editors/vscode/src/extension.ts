import * as fs from 'fs';
import * as path from 'path';
import * as vscode from 'vscode';
import {
  findSheafRoot,
  isEnrolledV2,
  SheafClient,
  SheafDaemonOfflineError,
  SheafRpcError,
} from './client';
import {
  SHEAF_DRAFT_SCHEME,
  SHEAF_SCHEME,
  SheafContentProvider,
  SheafDraftContentProvider,
  sheafDraftUri,
  sheafFileUri,
  sheafSheetUri,
} from './contentProvider';
import { SheafSessionManager } from './session';
import { SheafStatusBar } from './statusBar';
import { DirtyHazard, SheetLogEntry } from './types';
import {
  SheafBranchItem,
  SheafChapterItem,
  SheafDraftItem,
  SheafFileHistoryProvider,
  SheafSheetItem,
  SheafTimelineProvider,
  SheafViewItem,
  SheafViewsAndBranchesProvider,
} from './views';

let activeSession: SheafSessionManager | null = null;

function resolveBinaryPath(): string {
  const configured = vscode.workspace
    .getConfiguration('sheaf')
    .get<string>('binaryPath', 'sheaf')
    .trim();
  if (configured && configured !== 'sheaf') {
    return configured;
  }
  // If developing inside a workspace with a freshly built release/debug binary,
  // prefer PATH first, falling back to workspace target if needed.
  return 'sheaf';
}

function primaryWorkspaceFolder(): string | null {
  const editor = vscode.window.activeTextEditor;
  if (editor && editor.document.uri.scheme === 'file') {
    const wf = vscode.workspace.getWorkspaceFolder(editor.document.uri);
    if (wf) {
      return wf.uri.fsPath;
    }
  }
  const first = vscode.workspace.workspaceFolders?.[0];
  return first ? first.uri.fsPath : null;
}

export function activate(context: vscode.ExtensionContext): void {
  const clients = new Map<string, SheafClient>();

  const getClientForRoot = (root: string): SheafClient => {
    let client = clients.get(root);
    if (!client) {
      client = new SheafClient(root, resolveBinaryPath);
      clients.set(root, client);
    }
    return client;
  };

  const getActiveRoot = (): string | null => {
    const folder = primaryWorkspaceFolder();
    if (!folder) {
      return null;
    }
    return findSheafRoot(folder);
  };

  const getActiveClient = (): SheafClient | null => {
    const root = getActiveRoot();
    return root ? getClientForRoot(root) : null;
  };

  const activeRelPath = (root: string): string | null => {
    const editor = vscode.window.activeTextEditor;
    if (!editor || editor.document.uri.scheme !== 'file') {
      return null;
    }
    const rel = path.relative(root, editor.document.uri.fsPath);
    if (!rel || rel.startsWith('..') || path.isAbsolute(rel)) {
      return null;
    }
    return rel.split(path.sep).join('/');
  };

  // Virtual document providers (side-by-side diffs & draft inspection)
  const contentProvider = new SheafContentProvider((r) => getClientForRoot(r));
  const draftContentProvider = new SheafDraftContentProvider((r) => getClientForRoot(r));
  context.subscriptions.push(
    vscode.workspace.registerTextDocumentContentProvider(SHEAF_SCHEME, contentProvider),
    vscode.workspace.registerTextDocumentContentProvider(SHEAF_DRAFT_SCHEME, draftContentProvider),
  );

  // Views & status bar
  const statusBar = new SheafStatusBar();
  const timelineProvider = new SheafTimelineProvider(getActiveClient);
  const fileHistoryProvider = new SheafFileHistoryProvider(getActiveClient, activeRelPath);
  const viewsProvider = new SheafViewsAndBranchesProvider(getActiveClient);

  context.subscriptions.push(
    statusBar,
    vscode.window.registerTreeDataProvider('sheaf.timeline', timelineProvider),
    vscode.window.registerTreeDataProvider('sheaf.fileHistory', fileHistoryProvider),
    vscode.window.registerTreeDataProvider('sheaf.viewsAndBranches', viewsProvider),
  );

  let lastKnownLsn = -1;
  let lastKnownBackend = '';
  let lastKnownDirty = -1;

  const refreshAll = async (forceTree = true): Promise<void> => {
    const folder = primaryWorkspaceFolder();
    if (!folder) {
      statusBar.update({ kind: 'no_workspace' });
      return;
    }
    const root = findSheafRoot(folder);
    if (!root) {
      statusBar.update({ kind: 'not_enrolled', folder });
      if (forceTree) {
        timelineProvider.refresh();
        fileHistoryProvider.refresh();
        viewsProvider.refresh();
      }
      return;
    }
    const client = getClientForRoot(root);
    try {
      const st = await client.status();
      statusBar.update({ kind: 'connected', root, status: st });
      await sessionMgr.ensureRegistered();
      const dirtyCount = st.dirty_buffers?.length ?? 0;
      const changed =
        forceTree ||
        st.last_lsn !== lastKnownLsn ||
        st.backend !== lastKnownBackend ||
        dirtyCount !== lastKnownDirty;
      lastKnownLsn = st.last_lsn;
      lastKnownBackend = st.backend;
      lastKnownDirty = dirtyCount;
      if (changed) {
        timelineProvider.refresh();
        fileHistoryProvider.refresh();
        viewsProvider.refresh();
      }
    } catch (err) {
      if (err instanceof SheafDaemonOfflineError) {
        sessionMgr.resetRegistration();
        statusBar.update({ kind: 'offline', root });
      }
      if (forceTree) {
        timelineProvider.refresh();
        fileHistoryProvider.refresh();
        viewsProvider.refresh();
      }
    }
  };

  // Session + DirtyBuffer + Draft manager
  const sessionMgr = new SheafSessionManager(getActiveClient, () => {
    void refreshAll(true);
  });
  activeSession = sessionMgr;
  context.subscriptions.push(sessionMgr);

  // Refresh active file history when switching tabs or workspace folders
  context.subscriptions.push(
    vscode.window.onDidChangeActiveTextEditor(() => {
      fileHistoryProvider.refresh();
      void refreshAll(false);
    }),
    vscode.workspace.onDidChangeWorkspaceFolders(() => {
      sessionMgr.resetRegistration();
      void refreshAll(true);
    }),
  );

  // Light background poll to pick up AI agent / CLI edits cleanly
  const pollMs = Math.max(
    500,
    vscode.workspace.getConfiguration('sheaf').get<number>('pollIntervalMs', 2500),
  );
  const pollTimer = setInterval(() => {
    if (vscode.window.state.focused) {
      void refreshAll(false);
    }
  }, pollMs);
  context.subscriptions.push({ dispose: () => clearInterval(pollTimer) });

  // Helper: execute a mutation that might hit a §4.7 DirtyBuffer hazard
  const runWithDirtyHazardPrompt = async (
    actionLabel: string,
    op: (force: boolean) => Promise<unknown>,
  ): Promise<boolean> => {
    try {
      await op(false);
      await refreshAll(true);
      return true;
    } catch (err) {
      if (err instanceof SheafRpcError && err.code === 'rejected') {
        const data = err.data as { hazards?: DirtyHazard[] } | undefined;
        const dirtyHazards = (data?.hazards ?? []).filter((h) => h.kind === 'dirty_buffer');
        if (dirtyHazards.length > 0) {
          const paths = dirtyHazards.map((h) => h.path).join(', ');
          const choice = await vscode.window.showWarningMessage(
            `Sheaf refused ${actionLabel}: unsaved editor buffer(s) on ${paths}.`,
            { modal: true },
            'Save & Retry',
            'Force Overwrite',
          );
          if (choice === 'Save & Retry') {
            await vscode.workspace.saveAll(false);
            await sessionMgr.syncDirtyBuffersNow();
            await op(false);
            await refreshAll(true);
            return true;
          }
          if (choice === 'Force Overwrite') {
            await op(true);
            await refreshAll(true);
            return true;
          }
          return false;
        }
      }
      vscode.window.showErrorMessage(`Sheaf ${actionLabel} failed: ${String(err)}`);
      return false;
    }
  };

  // ---- Commands -----------------------------------------------------------

  context.subscriptions.push(
    vscode.commands.registerCommand('sheaf.refresh', async () => {
      await refreshAll(true);
    }),

    vscode.commands.registerCommand('sheaf.init', async () => {
      const folder = primaryWorkspaceFolder();
      if (!folder) {
        vscode.window.showErrorMessage('Open a workspace folder before initializing Sheaf.');
        return;
      }
      const client = getClientForRoot(folder);
      try {
        await client.runCli(['init']);
        await client.runCli(['daemon', 'start']);
        vscode.window.showInformationMessage(`Sheaf v2 initialized and daemon started in ${folder}`);
        await refreshAll(true);
      } catch (err) {
        vscode.window.showErrorMessage(`Sheaf init failed: ${String(err)}`);
      }
    }),

    vscode.commands.registerCommand('sheaf.daemonStart', async () => {
      const folder = primaryWorkspaceFolder();
      const root = folder ? findSheafRoot(folder) ?? folder : null;
      if (!root || !isEnrolledV2(root)) {
        vscode.window.showErrorMessage('Workspace is not an enrolled Sheaf v2 repository.');
        return;
      }
      try {
        await getClientForRoot(root).runCli(['daemon', 'start']);
        vscode.window.showInformationMessage('Sheaf daemon started.');
        await refreshAll(true);
      } catch (err) {
        vscode.window.showErrorMessage(`Failed to start sheafd: ${String(err)}`);
      }
    }),

    vscode.commands.registerCommand('sheaf.daemonStop', async () => {
      const client = getActiveClient();
      if (!client) {
        return;
      }
      try {
        await sessionMgr.clearOnShutdown();
        await client.runCli(['daemon', 'stop']);
        sessionMgr.resetRegistration();
        vscode.window.showInformationMessage('Sheaf daemon stopped.');
        await refreshAll(true);
      } catch (err) {
        vscode.window.showErrorMessage(`Failed to stop sheafd: ${String(err)}`);
      }
    }),

    vscode.commands.registerCommand('sheaf.mountUp', async () => {
      const client = getActiveClient();
      if (!client) {
        return;
      }
      try {
        await client.up(false);
        vscode.window.showInformationMessage('Sheaf FUSE mount (Tier F) active.');
        await refreshAll(true);
      } catch (err) {
        if (err instanceof SheafRpcError && err.code === 'busy') {
          const choice = await vscode.window.showWarningMessage(
            `Sheaf mount refused (busy holders): ${err.message}`,
            'Force Mount (--force)',
          );
          if (choice === 'Force Mount (--force)') {
            await client.up(true);
            vscode.window.showInformationMessage('Sheaf FUSE mount (Tier F) active (--force).');
            await refreshAll(true);
          }
          return;
        }
        vscode.window.showErrorMessage(`Sheaf up failed: ${String(err)}`);
      }
    }),

    vscode.commands.registerCommand('sheaf.mountDown', async () => {
      const client = getActiveClient();
      if (!client) {
        return;
      }
      try {
        await client.down(false);
        vscode.window.showInformationMessage('Sheaf FUSE unmounted (returned to Watcher mode).');
        await refreshAll(true);
      } catch (err) {
        if (err instanceof SheafRpcError && err.code === 'busy') {
          const choice = await vscode.window.showWarningMessage(
            `Sheaf unmount refused (busy holders): ${err.message}`,
            'Lazy Detach (--lazy)',
          );
          if (choice === 'Lazy Detach (--lazy)') {
            await client.down(true);
            vscode.window.showInformationMessage('Sheaf FUSE lazily detached.');
            await refreshAll(true);
          }
          return;
        }
        vscode.window.showErrorMessage(`Sheaf down failed: ${String(err)}`);
      }
    }),

    vscode.commands.registerCommand('sheaf.quickActions', async () => {
      const folder = primaryWorkspaceFolder();
      if (!folder) {
        return;
      }
      const root = findSheafRoot(folder);
      if (!root) {
        const pick = await vscode.window.showQuickPick(
          [{ label: '$(add) Initialize Sheaf v2 & Start Daemon', cmd: 'sheaf.init' }],
          { placeHolder: 'This workspace is not enrolled in Sheaf v2' },
        );
        if (pick) {
          await vscode.commands.executeCommand(pick.cmd);
        }
        return;
      }
      const client = getClientForRoot(root);
      let backend: 'watcher' | 'fuse' | 'offline' = 'offline';
      try {
        const st = await client.status();
        backend = st.backend;
      } catch {
        backend = 'offline';
      }

      const actions: Array<{ label: string; description?: string; cmd: string }> =
        backend === 'offline'
          ? [{ label: '$(play) Start Sheaf Daemon', cmd: 'sheaf.daemonStart' }]
          : [
              { label: '$(bookmark) Create Chapter...', cmd: 'sheaf.createChapter' },
              { label: '$(discard) Undo Last Change in Current File', cmd: 'sheaf.undoCurrentFile' },
              { label: '$(search) Time-Travel Grep...', cmd: 'sheaf.grep' },
              { label: '$(archive) Recover Unsaved Draft...', cmd: 'sheaf.recoverDraft' },
              backend === 'fuse'
                ? { label: '$(debug-disconnect) Unmount FUSE (down)', cmd: 'sheaf.mountDown' }
                : { label: '$(plug) Mount FUSE (up)', cmd: 'sheaf.mountUp' },
              { label: '$(layers) Spawn Overlay View...', cmd: 'sheaf.spawnView' },
              { label: '$(heart) Run Doctor', cmd: 'sheaf.doctor' },
              { label: '$(debug-stop) Stop Daemon', cmd: 'sheaf.daemonStop' },
            ];
      const pick = await vscode.window.showQuickPick(actions, {
        placeHolder: `Sheaf (${backend}) — ${root}`,
      });
      if (pick) {
        await vscode.commands.executeCommand(pick.cmd);
      }
    }),

    vscode.commands.registerCommand('sheaf.createChapter', async () => {
      const client = getActiveClient();
      if (!client) {
        return;
      }
      const label = await vscode.window.showInputBox({
        prompt: 'Chapter label (e.g. before-refactor)',
        placeHolder: 'before-refactor',
        validateInput: (v) => (v.trim().length === 0 ? 'Label cannot be empty' : undefined),
      });
      if (!label) {
        return;
      }
      try {
        await client.chapter(label.trim(), false);
        vscode.window.showInformationMessage(`Created Sheaf chapter "${label.trim()}".`);
        await refreshAll(true);
      } catch (err) {
        vscode.window.showErrorMessage(`Failed to create chapter: ${String(err)}`);
      }
    }),

    vscode.commands.registerCommand('sheaf.openSheetDiff', async (item?: SheafSheetItem) => {
      if (!item || !item.entry.path) {
        return;
      }
      const sheetId = item.entry.lsn;
      const rel = item.entry.path;
      const livePath = path.join(item.root, rel);
      const liveUri = vscode.Uri.file(livePath);
      const afterUri = sheafSheetUri(item.root, rel, sheetId, 'after');
      const beforeUri = sheafSheetUri(item.root, rel, sheetId, 'before');

      // Prefer Current buffer (left) ↔ Sheet stored state (right) so every
      // historical or undone Sheet compares cleanly against your live file.
      // If the Sheet matches the current buffer verbatim (e.g. clicking the
      // latest save), diff Before #N ↔ Current (#N) so the changes introduced
      // by that Sheet are still highlighted rather than showing two identical panes.
      if (fs.existsSync(livePath)) {
        try {
          const openDoc = vscode.workspace.textDocuments.find(
            (d) => d.uri.scheme === 'file' && path.resolve(d.uri.fsPath) === path.resolve(livePath),
          );
          const currentText = openDoc ? openDoc.getText() : fs.readFileSync(livePath, 'utf8');
          const client = getClientForRoot(item.root);
          const sheetDiff = await client.diff({ sheet: sheetId });
          const sheetText = sheetDiff.files[0]?.after?.text;
          if (sheetText !== undefined && sheetText !== null && sheetText === currentText) {
            const title = `${path.basename(rel)} (Before #${sheetId} ↔ Current #${sheetId})`;
            await vscode.commands.executeCommand('vscode.diff', beforeUri, liveUri, title);
            return;
          }
        } catch {
          // Fall through to Current ↔ Sheet diff.
        }
        const title = `${path.basename(rel)} (Current ↔ Sheet #${sheetId})`;
        await vscode.commands.executeCommand('vscode.diff', liveUri, afterUri, title);
      } else {
        const title = `${path.basename(rel)} (Before #${sheetId} ↔ Sheet #${sheetId})`;
        await vscode.commands.executeCommand('vscode.diff', beforeUri, afterUri, title);
      }
    }),

    vscode.commands.registerCommand('sheaf.compareWithCurrent', async (item?: SheafSheetItem) => {
      if (!item || !item.entry.path) {
        return;
      }
      const sheetId = item.entry.lsn;
      const rel = item.entry.path;
      const livePath = path.join(item.root, rel);
      if (!fs.existsSync(livePath)) {
        vscode.window.showInformationMessage(`${rel} no longer exists in the workspace; showing Sheet delta instead.`);
        await vscode.commands.executeCommand('sheaf.openSheetChange', item);
        return;
      }
      const liveUri = vscode.Uri.file(livePath);
      const afterUri = sheafSheetUri(item.root, rel, sheetId, 'after');
      const title = `${path.basename(rel)} (Current ↔ Sheet #${sheetId})`;
      await vscode.commands.executeCommand('vscode.diff', liveUri, afterUri, title);
    }),

    vscode.commands.registerCommand('sheaf.openSheetChange', async (item?: SheafSheetItem) => {
      if (!item || !item.entry.path) {
        return;
      }
      const sheetId = item.entry.lsn;
      const rel = item.entry.path;
      const beforeUri = sheafSheetUri(item.root, rel, sheetId, 'before');
      const afterUri = sheafSheetUri(item.root, rel, sheetId, 'after');
      const title = `${path.basename(rel)} (Sheet #${sheetId}: Before ↔ After)`;
      await vscode.commands.executeCommand('vscode.diff', beforeUri, afterUri, title);
    }),

    vscode.commands.registerCommand('sheaf.openFileAtLsn', async (item?: SheafSheetItem) => {
      if (!item || !item.entry.path) {
        return;
      }
      const uri = sheafSheetUri(item.root, item.entry.path, item.entry.lsn, 'after');
      const doc = await vscode.workspace.openTextDocument(uri);
      await vscode.window.showTextDocument(doc, { preview: true });
    }),

    vscode.commands.registerCommand('sheaf.undoSheet', async (item?: SheafSheetItem) => {
      if (!item) {
        return;
      }
      const client = getClientForRoot(item.root);
      const ok = await runWithDirtyHazardPrompt(`undo sheet #${item.entry.lsn}`, (force) =>
        client.undo({ sheets: [item.entry.lsn], force, session: sessionMgr.sessionId }),
      );
      if (ok) {
        vscode.window.showInformationMessage(`Undid Sheet #${item.entry.lsn}.`);
      }
    }),

    vscode.commands.registerCommand('sheaf.redoSheet', async (item?: SheafSheetItem) => {
      if (!item) {
        return;
      }
      const client = getClientForRoot(item.root);
      const ok = await runWithDirtyHazardPrompt(`redo sheet #${item.entry.lsn}`, (force) =>
        client.redo({ sheets: [item.entry.lsn], force, session: sessionMgr.sessionId }),
      );
      if (ok) {
        vscode.window.showInformationMessage(`Redid Sheet #${item.entry.lsn}.`);
      }
    }),

    vscode.commands.registerCommand('sheaf.undoChapter', async (item?: SheafChapterItem) => {
      if (!item) {
        return;
      }
      const client = getClientForRoot(item.root);
      const ok = await runWithDirtyHazardPrompt(`undo chapter "${item.entry.label}"`, (force) =>
        client.undo({ chapter: item.entry.label, force, session: sessionMgr.sessionId }),
      );
      if (ok) {
        vscode.window.showInformationMessage(`Undid chapter "${item.entry.label}".`);
      }
    }),

    // §4.8 native undo fall-through for active file
    vscode.commands.registerCommand('sheaf.undoCurrentFile', async () => {
      const client = getActiveClient();
      if (!client) {
        return;
      }
      const rel = activeRelPath(client.root);
      if (!rel) {
        vscode.window.showInformationMessage('Focus a tracked file to undo its last Sheaf Sheet.');
        return;
      }
      try {
        const log = await client.log({ path: rel, follow: true, limit: 50 });
        const newestOn = log.entries.find(
          (e): e is SheetLogEntry => e.kind === 'sheet' && e.on,
        );
        if (!newestOn) {
          vscode.window.showInformationMessage(`No active Sheaf Sheets to undo for ${rel}.`);
          return;
        }
        const ok = await runWithDirtyHazardPrompt(`undo #${newestOn.lsn} (${rel})`, (force) =>
          client.undo({ sheets: [newestOn.lsn], force, session: sessionMgr.sessionId }),
        );
        if (ok) {
          vscode.window.showInformationMessage(`Undid Sheet #${newestOn.lsn} in ${path.basename(rel)}.`);
        }
      } catch (err) {
        vscode.window.showErrorMessage(`Undo failed: ${String(err)}`);
      }
    }),

    vscode.commands.registerCommand('sheaf.redoCurrentFile', async () => {
      const client = getActiveClient();
      if (!client) {
        return;
      }
      const rel = activeRelPath(client.root);
      if (!rel) {
        return;
      }
      try {
        const log = await client.log({ path: rel, follow: true, limit: 50 });
        const newestOff = log.entries.find(
          (e): e is SheetLogEntry => e.kind === 'sheet' && !e.on,
        );
        if (!newestOff) {
          vscode.window.showInformationMessage(`No undone Sheaf Sheets to redo for ${rel}.`);
          return;
        }
        const ok = await runWithDirtyHazardPrompt(`redo #${newestOff.lsn} (${rel})`, (force) =>
          client.redo({ sheets: [newestOff.lsn], force, session: sessionMgr.sessionId }),
        );
        if (ok) {
          vscode.window.showInformationMessage(`Redid Sheet #${newestOff.lsn} in ${path.basename(rel)}.`);
        }
      } catch (err) {
        vscode.window.showErrorMessage(`Redo failed: ${String(err)}`);
      }
    }),

    vscode.commands.registerCommand(
      'sheaf.rewindToLsn',
      async (item?: SheafSheetItem | SheafChapterItem | SheafBranchItem) => {
        const client = item ? getClientForRoot(item.root) : getActiveClient();
        if (!client) {
          return;
        }
        let target: string | number | undefined;
        let desc = '';
        if (item instanceof SheafSheetItem) {
          target = item.entry.lsn;
          desc = `LSN #${target}`;
        } else if (item instanceof SheafChapterItem) {
          target = item.entry.lsn;
          desc = `chapter "${item.entry.label}" (#${target})`;
        } else if (item instanceof SheafBranchItem) {
          target = `branch:${item.branch.name}`;
          desc = `branch "${item.branch.name}" (#${item.branch.at})`;
        } else {
          const input = await vscode.window.showInputBox({
            prompt: 'Rewind target (LSN, chapter:<name>, branch:<name>, or @~N)',
            placeHolder: 'chapter:before-refactor',
          });
          if (!input?.trim()) {
            return;
          }
          target = /^\d+$/.test(input.trim()) ? Number(input.trim()) : input.trim();
          desc = String(target);
        }
        const confirm = await vscode.window.showWarningMessage(
          `Rewind workspace to ${desc}? (Non-destructive: current state remains in timeline)`,
          { modal: true },
          'Rewind',
        );
        if (confirm !== 'Rewind') {
          return;
        }
        const ok = await runWithDirtyHazardPrompt(`rewind to ${desc}`, (force) =>
          client.rewind({ target, force, session: sessionMgr.sessionId }),
        );
        if (ok) {
          vscode.window.showInformationMessage(`Rewound workspace to ${desc}.`);
        }
      },
    ),

    vscode.commands.registerCommand('sheaf.grep', async () => {
      const client = getActiveClient();
      if (!client) {
        return;
      }
      const pattern = await vscode.window.showInputBox({
        prompt: 'Sheaf Time-Travel Grep (searches live, historical, and undone Sheets)',
        placeHolder: 'regex or literal text...',
      });
      if (!pattern) {
        return;
      }
      try {
        const res = await client.grep({
          pattern,
          history: true,
          limit: 100,
        });
        if (!res.matches || res.matches.length === 0) {
          vscode.window.showInformationMessage(`No Sheaf matches for "${pattern}".`);
          return;
        }
        const picks = res.matches.map((m) => ({
          label: `${m.path ?? `<file#${m.file_id}>`}:${m.line}`,
          description: `${m.annotation}${m.actor ? ` · ${m.actor}` : ''}`,
          detail: m.text.trim(),
          match: m,
        }));
        const chosen = await vscode.window.showQuickPick(picks, {
          placeHolder: `${res.matches.length} match(es) across timeline`,
          matchOnDetail: true,
        });
        if (!chosen || !chosen.match.path) {
          return;
        }
        const targetLsn = chosen.match.lsn ?? chosen.match.sheet ?? 0;
        const uri = sheafFileUri(client.root, chosen.match.path, targetLsn);
        const doc = await vscode.workspace.openTextDocument(uri);
        const editor = await vscode.window.showTextDocument(doc, { preview: true });
        const line = Math.max(0, chosen.match.line - 1);
        const col = Math.max(0, chosen.match.column - 1);
        const pos = new vscode.Position(line, col);
        editor.selection = new vscode.Selection(pos, pos);
        editor.revealRange(new vscode.Range(pos, pos), vscode.TextEditorRevealType.InCenter);
      } catch (err) {
        vscode.window.showErrorMessage(`Sheaf grep failed: ${String(err)}`);
      }
    }),

    vscode.commands.registerCommand('sheaf.recoverDraft', async () => {
      const client = getActiveClient();
      if (!client) {
        return;
      }
      try {
        const res = await client.listDrafts();
        if (res.drafts.length === 0) {
          vscode.window.showInformationMessage('No unsaved Sheaf drafts found.');
          return;
        }
        const picks = res.drafts.map((d) => ({
          label: d.path,
          description: `${d.count} snapshot(s) · ${d.latest_size}B · ${d.session}`,
          detail: d.preview,
          draft: d,
        }));
        const chosen = await vscode.window.showQuickPick(picks, {
          placeHolder: 'Select an unsaved draft to inspect or restore',
        });
        if (!chosen) {
          return;
        }
        const item = new SheafDraftItem(client.root, chosen.draft, true);
        await vscode.commands.executeCommand('sheaf.openDraftDiff', item);
      } catch (err) {
        vscode.window.showErrorMessage(`Failed to list drafts: ${String(err)}`);
      }
    }),

    vscode.commands.registerCommand('sheaf.openDraftDiff', async (item?: SheafDraftItem) => {
      if (!item) {
        return;
      }
      const livePath = path.join(item.root, item.draft.path);
      const draftUri = sheafDraftUri(item.root, item.draft.path, item.draft.session, 0);
      if (fs.existsSync(livePath)) {
        const liveUri = vscode.Uri.file(livePath);
        await vscode.commands.executeCommand(
          'vscode.diff',
          liveUri,
          draftUri,
          `${path.basename(item.draft.path)} (Disk ↔ Unsaved Draft)`,
        );
      } else {
        const doc = await vscode.workspace.openTextDocument(draftUri);
        await vscode.window.showTextDocument(doc, { preview: true });
      }
    }),

    vscode.commands.registerCommand('sheaf.restoreDraftItem', async (item?: SheafDraftItem) => {
      if (!item) {
        return;
      }
      const client = getClientForRoot(item.root);
      try {
        const res = await client.getDraft(item.draft.path, item.draft.session, 0);
        if (!res.draft) {
          vscode.window.showWarningMessage('Draft snapshot is no longer present.');
          return;
        }
        const targetUri = vscode.Uri.file(path.join(item.root, item.draft.path));
        const doc = await vscode.workspace.openTextDocument(targetUri);
        const editor = await vscode.window.showTextDocument(doc);
        const fullRange = new vscode.Range(
          doc.positionAt(0),
          doc.positionAt(doc.getText().length),
        );
        await editor.edit((eb) => eb.replace(fullRange, res.draft!.text));
        vscode.window.showInformationMessage(
          `Restored draft into ${item.draft.path} (unsaved — review and press Ctrl+S to commit).`,
        );
      } catch (err) {
        vscode.window.showErrorMessage(`Failed to restore draft: ${String(err)}`);
      }
    }),

    vscode.commands.registerCommand('sheaf.doctor', async () => {
      const client = getActiveClient();
      if (!client) {
        return;
      }
      try {
        const doc = await client.doctor();
        if (doc.clean) {
          vscode.window.showInformationMessage('Sheaf doctor: store integrity clean (0 problems).');
        } else {
          const summary = doc.problems.map((p) => p.reason ?? p.kind ?? 'issue').join('; ');
          vscode.window.showWarningMessage(
            `Sheaf doctor found ${doc.problems.length} problem(s): ${summary}`,
          );
        }
      } catch (err) {
        vscode.window.showErrorMessage(`Sheaf doctor failed: ${String(err)}`);
      }
    }),

    vscode.commands.registerCommand('sheaf.spawnView', async () => {
      const client = getActiveClient();
      if (!client) {
        return;
      }
      const name = await vscode.window.showInputBox({
        prompt: 'Overlay View name (e.g. experiment)',
        placeHolder: 'experiment',
      });
      if (!name?.trim()) {
        return;
      }
      try {
        await client.spawnView(name.trim());
        vscode.window.showInformationMessage(`Spawned Sheaf view "${name.trim()}".`);
        await refreshAll(true);
      } catch (err) {
        vscode.window.showErrorMessage(`Failed to spawn view: ${String(err)}`);
      }
    }),

    vscode.commands.registerCommand('sheaf.applyView', async (item?: SheafViewItem) => {
      if (!item) {
        return;
      }
      const client = getClientForRoot(item.root);
      try {
        await client.applyView(item.view.name, false);
        vscode.window.showInformationMessage(`Applied view "${item.view.name}" to main.`);
        await refreshAll(true);
      } catch (err) {
        vscode.window.showErrorMessage(`Failed to apply view: ${String(err)}`);
      }
    }),

    vscode.commands.registerCommand('sheaf.dropView', async (item?: SheafViewItem) => {
      if (!item) {
        return;
      }
      const confirm = await vscode.window.showWarningMessage(
        `Drop overlay view "${item.view.name}"?`,
        { modal: true },
        'Drop',
      );
      if (confirm !== 'Drop') {
        return;
      }
      const client = getClientForRoot(item.root);
      try {
        await client.dropView(item.view.name);
        vscode.window.showInformationMessage(`Dropped view "${item.view.name}".`);
        await refreshAll(true);
      } catch (err) {
        vscode.window.showErrorMessage(`Failed to drop view: ${String(err)}`);
      }
    }),

    vscode.commands.registerCommand('sheaf.createBranch', async () => {
      const client = getActiveClient();
      if (!client) {
        return;
      }
      const name = await vscode.window.showInputBox({
        prompt: 'New Sheaf branch name',
        placeHolder: 'alt-approach',
      });
      if (!name?.trim()) {
        return;
      }
      try {
        await client.createBranch(name.trim());
        vscode.window.showInformationMessage(`Created Sheaf branch "${name.trim()}".`);
        await refreshAll(true);
      } catch (err) {
        vscode.window.showErrorMessage(`Failed to create branch: ${String(err)}`);
      }
    }),
  );

  // Initial sync
  void refreshAll(true);
}

export async function deactivate(): Promise<void> {
  if (activeSession) {
    await activeSession.clearOnShutdown();
    activeSession = null;
  }
}
