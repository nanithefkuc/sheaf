import * as path from 'path';
import * as vscode from 'vscode';
import { SheafClient } from './client';
import {
  BranchInfo,
  ChapterLogEntry,
  CommitFrameLogEntry,
  DraftSummary,
  LogEntry,
  SheetLogEntry,
  StatusResult,
  ViewInfo,
} from './types';

function formatRelativeTime(timestampNs: number): string {
  if (!timestampNs) {
    return '';
  }
  const diffSec = Math.max(0, Math.floor((Date.now() - timestampNs / 1e6) / 1000));
  if (diffSec < 5) {
    return 'just now';
  }
  if (diffSec < 60) {
    return `${diffSec}s ago`;
  }
  const min = Math.floor(diffSec / 60);
  if (min < 60) {
    return `${min}m ago`;
  }
  const hr = Math.floor(min / 60);
  if (hr < 24) {
    return `${hr}h ago`;
  }
  return `${Math.floor(hr / 24)}d ago`;
}

function formatDiffStats(stats: SheetLogEntry['diff_stats']): string {
  if (!stats) {
    return '';
  }
  if (stats.inserted_bytes !== undefined || stats.deleted_bytes !== undefined) {
    const ins = stats.inserted_bytes ?? 0;
    const del = stats.deleted_bytes ?? 0;
    if (ins === 0 && del === 0) {
      return '';
    }
    return `+${ins}B/-${del}B`;
  }
  if (stats.whole_bytes !== undefined) {
    return `${stats.whole_bytes}B`;
  }
  if (stats.mode !== undefined) {
    return `mode 0${(stats.mode & 0o777).toString(8)}`;
  }
  return '';
}

function iconForActor(actor: string | null, on: boolean): vscode.ThemeIcon {
  if (!on) {
    return new vscode.ThemeIcon('circle-slash', new vscode.ThemeColor('disabledForeground'));
  }
  if (actor && (actor.startsWith('agent/') || actor.includes('claude') || actor.includes('codex'))) {
    return new vscode.ThemeIcon('hubot', new vscode.ThemeColor('charts.purple'));
  }
  if (actor === 'git') {
    return new vscode.ThemeIcon('git-commit', new vscode.ThemeColor('charts.orange'));
  }
  if (actor && actor.startsWith('human/')) {
    return new vscode.ThemeIcon('account', new vscode.ThemeColor('charts.blue'));
  }
  return new vscode.ThemeIcon('file-code', new vscode.ThemeColor('charts.green'));
}

// ---------------------------------------------------------------------------
// Tree item classes
// ---------------------------------------------------------------------------

export class SheafInfoItem extends vscode.TreeItem {
  constructor(label: string, description?: string, icon = 'info', command?: vscode.Command) {
    super(label, vscode.TreeItemCollapsibleState.None);
    this.description = description;
    this.iconPath = new vscode.ThemeIcon(icon);
    this.command = command;
    this.contextValue = 'sheafInfo';
  }
}

export class SheafSheetItem extends vscode.TreeItem {
  constructor(
    public readonly root: string,
    public readonly entry: SheetLogEntry,
    showPath: boolean,
  ) {
    const fileLabel = entry.path ? path.basename(entry.path) : `<file#${entry.file_id}>`;
    const stateTag = entry.on ? '' : '[OFF] ';
    const stats = formatDiffStats(entry.diff_stats);
    const label = showPath
      ? `${stateTag}${fileLabel}`
      : `${stateTag}#${entry.lsn} ${stats || entry.content_kind}`;

    super(label, vscode.TreeItemCollapsibleState.None);

    const descParts: string[] = [];
    if (showPath) {
      descParts.push(`#${entry.lsn}`);
      if (stats) {
        descParts.push(stats);
      }
    }
    if (entry.actor) {
      descParts.push(entry.actor);
    }
    const relTime = formatRelativeTime(entry.timestamp_ns);
    if (relTime) {
      descParts.push(relTime);
    }
    if (entry.flags.conflict) {
      descParts.push('CONFLICT');
    } else if (entry.flags.stale_write) {
      descParts.push('STALE');
    }
    this.description = descParts.join(' · ');
    this.iconPath = iconForActor(entry.actor, entry.on);
    this.contextValue = entry.on ? 'sheafSheetOn' : 'sheafSheetOff';

    const tip = new vscode.MarkdownString();
    tip.appendMarkdown(`**Sheet #${entry.lsn}** (${entry.on ? 'ON' : 'OFF'})\n\n`);
    if (entry.path) {
      tip.appendMarkdown(`- **Path:** \`${entry.path}\`\n`);
    }
    tip.appendMarkdown(`- **Actor:** \`${entry.actor ?? 'unknown'}\`\n`);
    if (stats) {
      tip.appendMarkdown(`- **Changes:** \`${stats}\`\n`);
    }
    if (entry.op_group) {
      tip.appendMarkdown(`- **OpGroup:** #${entry.op_group}\n`);
    }
    if (entry.flags.stale_write) {
      tip.appendMarkdown(`- **Flag:** STALE_WRITE\n`);
    }
    if (entry.flags.conflict) {
      tip.appendMarkdown(`- **Flag:** CONFLICT\n`);
    }
    this.tooltip = tip;

    if (entry.path) {
      this.command = {
        command: 'sheaf.openSheetDiff',
        title: 'Open Sheet Diff',
        arguments: [this],
      };
    }
  }
}

export class SheafChapterItem extends vscode.TreeItem {
  constructor(
    public readonly root: string,
    public readonly entry: ChapterLogEntry,
  ) {
    super(`Chapter: ${entry.label}`, vscode.TreeItemCollapsibleState.None);
    this.description = `#${entry.lsn}${entry.pinned ? ' · pinned' : ''}`;
    this.iconPath = new vscode.ThemeIcon(
      entry.pinned ? 'pin' : 'bookmark',
      new vscode.ThemeColor('charts.yellow'),
    );
    this.contextValue = 'sheafChapter';
    this.tooltip = `Chapter "${entry.label}" at LSN #${entry.lsn}`;
  }
}

export class SheafCommitFrameItem extends vscode.TreeItem {
  constructor(
    public readonly root: string,
    public readonly entry: CommitFrameLogEntry,
  ) {
    const shortSha = entry.sha.slice(0, 7);
    const firstLine = entry.message.split('\n')[0] || shortSha;
    super(`git ${shortSha}: ${firstLine}`, vscode.TreeItemCollapsibleState.None);
    this.description = `#${entry.lsn}${entry.git_branch ? ` · ${entry.git_branch}` : ''}`;
    this.iconPath = new vscode.ThemeIcon('git-commit', new vscode.ThemeColor('charts.orange'));
    this.contextValue = 'sheafCommitFrame';
    this.tooltip = `Git commit ${entry.sha}\n${entry.message}`;
  }
}

export class SheafDraftItem extends vscode.TreeItem {
  constructor(
    public readonly root: string,
    public readonly draft: DraftSummary,
    showPath: boolean,
  ) {
    const label = showPath ? `Draft: ${draft.path}` : `Unsaved Draft (${draft.count} snap${draft.count === 1 ? '' : 's'})`;
    super(label, vscode.TreeItemCollapsibleState.None);
    this.description = `${formatRelativeTime(draft.latest_timestamp_ns)} · ${draft.latest_size}B`;
    this.iconPath = new vscode.ThemeIcon('archive', new vscode.ThemeColor('charts.yellow'));
    this.contextValue = 'sheafDraft';
    this.tooltip = `Session: ${draft.session}\nPath: ${draft.path}\nSnapshots: ${draft.count}\nPreview: ${draft.preview}`;
    this.command = {
      command: 'sheaf.openDraftDiff',
      title: 'Compare Draft with Live File',
      arguments: [this],
    };
  }
}

export class SheafSectionItem extends vscode.TreeItem {
  constructor(
    label: string,
    public readonly children: vscode.TreeItem[],
    expanded = true,
  ) {
    super(
      label,
      expanded
        ? vscode.TreeItemCollapsibleState.Expanded
        : vscode.TreeItemCollapsibleState.Collapsed,
    );
    this.description = `${children.length}`;
    this.contextValue = 'sheafSection';
  }
}

export class SheafViewItem extends vscode.TreeItem {
  constructor(
    public readonly root: string,
    public readonly view: ViewInfo,
  ) {
    super(view.name, vscode.TreeItemCollapsibleState.None);
    this.description = `view #${view.id} @#${view.at_lsn}`;
    this.iconPath = new vscode.ThemeIcon('layers', new vscode.ThemeColor('charts.green'));
    this.contextValue = 'sheafView';
    this.tooltip = `Overlay View "${view.name}" (at LSN #${view.at_lsn})\nRoot: ${view.root}`;
  }
}

export class SheafBranchItem extends vscode.TreeItem {
  constructor(
    public readonly root: string,
    public readonly branch: BranchInfo,
  ) {
    super(branch.name, vscode.TreeItemCollapsibleState.None);
    this.description = `@#${branch.at} · ${branch.files} files`;
    this.iconPath = new vscode.ThemeIcon('git-branch', new vscode.ThemeColor('charts.blue'));
    this.contextValue = 'sheafBranch';
    this.tooltip = `Sheaf branch "${branch.name}" at LSN #${branch.at}`;
  }
}

// ---------------------------------------------------------------------------
// 1. Workspace Timeline Provider
// ---------------------------------------------------------------------------

export class SheafTimelineProvider implements vscode.TreeDataProvider<vscode.TreeItem> {
  private readonly _onDidChangeTreeData = new vscode.EventEmitter<void>();
  public readonly onDidChangeTreeData = this._onDidChangeTreeData.event;

  constructor(private readonly getClient: () => SheafClient | null) {}

  public refresh(): void {
    this._onDidChangeTreeData.fire();
  }

  public getTreeItem(element: vscode.TreeItem): vscode.TreeItem {
    return element;
  }

  public async getChildren(element?: vscode.TreeItem): Promise<vscode.TreeItem[]> {
    if (element) {
      return [];
    }
    const client = this.getClient();
    if (!client) {
      return [
        new SheafInfoItem('No Sheaf v2 repo active', 'Click to initialize', 'add', {
          command: 'sheaf.init',
          title: 'Initialize Sheaf',
        }),
      ];
    }
    try {
      const log = await client.log({ limit: 80 });
      const items: vscode.TreeItem[] = [];
      for (const entry of log.entries) {
        const item = this.entryToItem(client.root, entry);
        if (item) {
          items.push(item);
        }
      }
      if (items.length === 0) {
        return [new SheafInfoItem('Timeline is empty', 'Edit and save a file to capture Sheets')];
      }
      return items;
    } catch {
      return [
        new SheafInfoItem('sheafd is offline', 'Click to start daemon', 'play', {
          command: 'sheaf.daemonStart',
          title: 'Start Sheaf Daemon',
        }),
      ];
    }
  }

  private entryToItem(root: string, entry: LogEntry): vscode.TreeItem | null {
    switch (entry.kind) {
      case 'sheet':
        return new SheafSheetItem(root, entry, true);
      case 'chapter':
        return new SheafChapterItem(root, entry);
      case 'commit_frame':
        return new SheafCommitFrameItem(root, entry);
      default:
        return null;
    }
  }
}

// ---------------------------------------------------------------------------
// 2. Active File History & Drafts Provider
// ---------------------------------------------------------------------------

export class SheafFileHistoryProvider implements vscode.TreeDataProvider<vscode.TreeItem> {
  private readonly _onDidChangeTreeData = new vscode.EventEmitter<void>();
  public readonly onDidChangeTreeData = this._onDidChangeTreeData.event;

  constructor(
    private readonly getClient: () => SheafClient | null,
    private readonly activeRelPath: (root: string) => string | null,
  ) {}

  public refresh(): void {
    this._onDidChangeTreeData.fire();
  }

  public getTreeItem(element: vscode.TreeItem): vscode.TreeItem {
    return element;
  }

  public async getChildren(element?: vscode.TreeItem): Promise<vscode.TreeItem[]> {
    if (element) {
      return [];
    }
    const client = this.getClient();
    if (!client) {
      return [new SheafInfoItem('Open a file in a Sheaf repo')];
    }
    const rel = this.activeRelPath(client.root);
    if (!rel) {
      return [new SheafInfoItem('No tracked file active', 'Focus an editor tab in this workspace')];
    }
    try {
      const [logRes, draftsRes] = await Promise.all([
        client.log({ path: rel, follow: true, limit: 100 }),
        client.listDrafts(rel).catch(() => ({ drafts: [] as DraftSummary[] })),
      ]);
      const items: vscode.TreeItem[] = [];
      for (const d of draftsRes.drafts) {
        items.push(new SheafDraftItem(client.root, d, false));
      }
      for (const entry of logRes.entries) {
        if (entry.kind === 'sheet') {
          items.push(new SheafSheetItem(client.root, entry, false));
        }
      }
      if (items.length === 0) {
        return [new SheafInfoItem(`No history yet for ${path.basename(rel)}`)];
      }
      return items;
    } catch {
      return [
        new SheafInfoItem('sheafd is offline', 'Click to start daemon', 'play', {
          command: 'sheaf.daemonStart',
          title: 'Start Sheaf Daemon',
        }),
      ];
    }
  }
}

// ---------------------------------------------------------------------------
// 3. Views, Branches & Health Provider
// ---------------------------------------------------------------------------

export class SheafViewsAndBranchesProvider implements vscode.TreeDataProvider<vscode.TreeItem> {
  private readonly _onDidChangeTreeData = new vscode.EventEmitter<void>();
  public readonly onDidChangeTreeData = this._onDidChangeTreeData.event;

  constructor(private readonly getClient: () => SheafClient | null) {}

  public refresh(): void {
    this._onDidChangeTreeData.fire();
  }

  public getTreeItem(element: vscode.TreeItem): vscode.TreeItem {
    return element;
  }

  public async getChildren(element?: vscode.TreeItem): Promise<vscode.TreeItem[]> {
    if (element instanceof SheafSectionItem) {
      return element.children;
    }
    if (element) {
      return [];
    }
    const client = this.getClient();
    if (!client) {
      return [];
    }
    try {
      const [status, viewsRes, branchesRes, draftsRes] = await Promise.all([
        client.status(),
        client.listViews().catch(() => ({ views: [] as ViewInfo[] })),
        client.listBranches().catch(() => ({ branches: [] as BranchInfo[] })),
        client.listDrafts().catch(() => ({ drafts: [] as DraftSummary[] })),
      ]);

      const healthItems = this.buildHealthItems(status);
      const viewItems = viewsRes.views.map((v) => new SheafViewItem(client.root, v));
      const branchItems = branchesRes.branches.map((b) => new SheafBranchItem(client.root, b));
      const draftItems = draftsRes.drafts.map((d) => new SheafDraftItem(client.root, d, true));

      const sections: vscode.TreeItem[] = [
        new SheafSectionItem('Daemon & Health', healthItems, true),
        new SheafSectionItem(
          'Overlay Views',
          viewItems.length > 0 ? viewItems : [new SheafInfoItem('No active views')],
          viewItems.length > 0,
        ),
        new SheafSectionItem(
          'Branches',
          branchItems.length > 0 ? branchItems : [new SheafInfoItem('No branches yet')],
          branchItems.length > 0,
        ),
      ];
      if (draftItems.length > 0) {
        sections.push(new SheafSectionItem('Unsaved Drafts', draftItems, true));
      }
      return sections;
    } catch {
      return [
        new SheafInfoItem('sheafd is offline', 'Click to start daemon', 'play', {
          command: 'sheaf.daemonStart',
          title: 'Start Sheaf Daemon',
        }),
      ];
    }
  }

  private buildHealthItems(st: StatusResult): vscode.TreeItem[] {
    const items: vscode.TreeItem[] = [
      new SheafInfoItem(
        `Backend: ${st.backend === 'fuse' ? 'FUSE (Tier F)' : 'Watcher (Tier W)'}`,
        `pid ${st.daemon.pid}`,
        st.backend === 'fuse' ? 'plug' : 'eye',
        {
          command: st.backend === 'fuse' ? 'sheaf.mountDown' : 'sheaf.mountUp',
          title: st.backend === 'fuse' ? 'Unmount FUSE' : 'Mount FUSE',
        },
      ),
      new SheafInfoItem(
        `LSN #${st.last_lsn}`,
        `${st.watching} files · ${st.chapters} chapters`,
        'database',
      ),
    ];
    if (st.open_conflicts > 0) {
      items.push(
        new SheafInfoItem(
          `${st.open_conflicts} open conflict(s)`,
          'Inspect in Timeline',
          'warning',
        ),
      );
    }
    const dirtyCount = st.dirty_buffers?.length ?? 0;
    if (dirtyCount > 0) {
      items.push(
        new SheafInfoItem(
          `${dirtyCount} dirty buffer(s) guarded`,
          'Protected from clobbering',
          'shield',
        ),
      );
    }
    return items;
  }
}
