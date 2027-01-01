import * as vscode from 'vscode';
import { SheafClient } from './client';

export const SHEAF_SCHEME = 'sheaf';
export const SHEAF_DRAFT_SCHEME = 'sheaf-draft';

/**
 * Builds a virtual URI representing a file's projected content at `lsn`.
 */
export function sheafFileUri(root: string, relPath: string, lsn: number): vscode.Uri {
  const cleanRel = relPath.replace(/^\/+/, '');
  const query = new URLSearchParams({ root, lsn: String(lsn) }).toString();
  return vscode.Uri.parse(`${SHEAF_SCHEME}://snapshot/${encodeURI(cleanRel)}?${query}`);
}

/**
 * Builds a virtual URI representing the exact before or after state of one Sheet
 * (`sheet.parents` vs `sheet.parents ∪ {sheetId}`). Works even for undone Sheets
 * and multi-file transactions.
 */
export function sheafSheetUri(
  root: string,
  relPath: string,
  sheetId: number,
  side: 'before' | 'after',
): vscode.Uri {
  const cleanRel = relPath.replace(/^\/+/, '');
  const query = new URLSearchParams({
    root,
    sheet: String(sheetId),
    side,
  }).toString();
  return vscode.Uri.parse(`${SHEAF_SCHEME}://sheet/${encodeURI(cleanRel)}?${query}`);
}

/**
 * Builds a virtual URI representing a persisted pre-save editor draft (§4.8).
 */
export function sheafDraftUri(
  root: string,
  relPath: string,
  session?: string,
  index = 0,
): vscode.Uri {
  const cleanRel = relPath.replace(/^\/+/, '');
  const params = new URLSearchParams({ root, index: String(index) });
  if (session) {
    params.set('session', session);
  }
  return vscode.Uri.parse(`${SHEAF_DRAFT_SCHEME}://draft/${encodeURI(cleanRel)}?${params.toString()}`);
}

/**
 * Read-only virtual `TextDocumentContentProvider` for `sheaf:` historical
 * projections (`lsn = 0` renders empty string for newly-created files).
 */
export class SheafContentProvider implements vscode.TextDocumentContentProvider {
  private readonly _onDidChange = new vscode.EventEmitter<vscode.Uri>();
  public readonly onDidChange = this._onDidChange.event;

  constructor(private readonly getClient: (root: string) => SheafClient | null) {}

  public refresh(uri: vscode.Uri): void {
    this._onDidChange.fire(uri);
  }

  public async provideTextDocumentContent(uri: vscode.Uri): Promise<string> {
    const params = new URLSearchParams(uri.query);
    const root = params.get('root');
    const sheetStr = params.get('sheet');
    const side = params.get('side') === 'before' ? 'before' : 'after';
    const lsnStr = params.get('lsn');
    const relPath = decodeURI(uri.path).replace(/^\/+/, '');
    if (!root || !relPath) {
      return '';
    }
    const client = this.getClient(root);
    if (!client) {
      return '';
    }

    if (sheetStr !== null) {
      const sheetId = Number(sheetStr);
      if (!Number.isFinite(sheetId) || sheetId <= 0) {
        return '';
      }
      try {
        const diff = await client.diff({ sheet: sheetId });
        const file = diff.files[0];
        const img = side === 'before' ? file?.before : file?.after;
        if (!img) {
          return '';
        }
        if (img.kind === 'binary') {
          return `<binary file (${img.size} bytes)>`;
        }
        if (img.text === undefined || img.text === null) {
          return `<file exceeds inline preview limit (${img.size} bytes)>`;
        }
        return img.text;
      } catch (err) {
        return `/* Sheaf: unable to load ${relPath} sheet #${sheetId} (${side}): ${String(err)} */\n`;
      }
    }

    if (lsnStr === null) {
      return '';
    }
    const lsn = Number(lsnStr);
    if (!Number.isFinite(lsn) || lsn <= 0) {
      return '';
    }
    try {
      const diff = await client.diff({ path: relPath, from: lsn, to: lsn });
      const file = diff.files.find((f) => f.path === relPath) ?? diff.files[0];
      if (!file || !file.after) {
        return '';
      }
      if (file.after.kind === 'binary') {
        return `<binary file (${file.after.size} bytes)>`;
      }
      if (file.after.text === undefined || file.after.text === null) {
        return `<file exceeds inline preview limit (${file.after.size} bytes)>`;
      }
      return file.after.text;
    } catch (err) {
      return `/* Sheaf: unable to load ${relPath}@${lsn}: ${String(err)} */\n`;
    }
  }
}

/**
 * Read-only virtual `TextDocumentContentProvider` for `sheaf-draft:` pre-save
 * buffer snapshots (§4.8).
 */
export class SheafDraftContentProvider implements vscode.TextDocumentContentProvider {
  private readonly _onDidChange = new vscode.EventEmitter<vscode.Uri>();
  public readonly onDidChange = this._onDidChange.event;

  constructor(private readonly getClient: (root: string) => SheafClient | null) {}

  public async provideTextDocumentContent(uri: vscode.Uri): Promise<string> {
    const params = new URLSearchParams(uri.query);
    const root = params.get('root');
    const session = params.get('session') ?? undefined;
    const index = Number(params.get('index') ?? '0');
    const relPath = decodeURI(uri.path).replace(/^\/+/, '');
    if (!root || !relPath) {
      return '';
    }
    const client = this.getClient(root);
    if (!client) {
      return '';
    }
    try {
      const res = await client.getDraft(relPath, session, Number.isFinite(index) ? index : 0);
      return res.draft?.text ?? '';
    } catch (err) {
      return `/* Sheaf: unable to load draft for ${relPath}: ${String(err)} */\n`;
    }
  }
}
