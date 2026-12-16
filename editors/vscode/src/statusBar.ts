import * as vscode from 'vscode';
import { StatusResult } from './types';

export type SheafConnectionState =
  | { kind: 'no_workspace' }
  | { kind: 'not_enrolled'; folder: string }
  | { kind: 'offline'; root: string }
  | { kind: 'connected'; root: string; status: StatusResult };

export class SheafStatusBar implements vscode.Disposable {
  private readonly item: vscode.StatusBarItem;

  constructor() {
    this.item = vscode.window.createStatusBarItem(vscode.StatusBarAlignment.Left, 90);
    this.item.command = 'sheaf.quickActions';
    this.item.show();
  }

  public update(state: SheafConnectionState): void {
    switch (state.kind) {
      case 'no_workspace':
        this.item.hide();
        return;
      case 'not_enrolled':
        this.item.show();
        this.item.text = '$(add) Sheaf: Init';
        this.item.tooltip = `Initialize Sheaf v2 timeline in ${state.folder}`;
        this.item.backgroundColor = undefined;
        return;
      case 'offline':
        this.item.show();
        this.item.text = '$(circle-slash) Sheaf: Stopped';
        this.item.tooltip = `sheafd is not running for ${state.root} (click to start)`;
        this.item.backgroundColor = new vscode.ThemeColor('statusBarItem.warningBackground');
        return;
      case 'connected': {
        this.item.show();
        const st = state.status;
        const backend = st.backend === 'fuse' ? 'FUSE' : 'Watcher';
        const parts: string[] = [`$(history) Sheaf: ${backend}`];
        const conflicts = st.open_conflicts ?? 0;
        const dirty = st.dirty_buffers?.length ?? 0;
        if (conflicts > 0) {
          parts.push(`$(warning) ${conflicts}`);
        }
        if (dirty > 0) {
          parts.push(`$(edit) ${dirty}`);
        }
        this.item.text = parts.join(' ');
        const lines = [
          `Root: ${st.root}`,
          `Backend: ${backend} (pid ${st.daemon.pid})`,
          `LSN: ${st.last_lsn} | Files: ${st.watching} | Chapters: ${st.chapters}`,
          `Conflicts: ${conflicts} | Dirty buffers: ${dirty} | Pending: ${st.pending.events}`,
          'Click for Sheaf quick actions',
        ];
        this.item.tooltip = lines.join('\n');
        this.item.backgroundColor =
          conflicts > 0 || st.capture.commit_uncertain
            ? new vscode.ThemeColor('statusBarItem.errorBackground')
            : undefined;
      }
    }
  }

  public dispose(): void {
    this.item.dispose();
  }
}
