import * as crypto from 'crypto';
import * as path from 'path';
import * as vscode from 'vscode';
import { SheafClient } from './client';

/**
 * Manages VS Code's session identity with `sheafd`:
 * - Registers `human/vscode` session key (§4.6)
 * - Streams unsaved dirty buffer paths (§4.7 DirtyBuffer hazards)
 * - Streams debounced pre-save buffer drafts (§4.8 Draft capture)
 */
export class SheafSessionManager implements vscode.Disposable {
  public readonly sessionId: string;
  private registeredRoot: string | null = null;
  private dirtyTimer: NodeJS.Timeout | null = null;
  private readonly draftTimers = new Map<string, NodeJS.Timeout>();
  private readonly disposables: vscode.Disposable[] = [];
  private lastDirtyKey = '';

  constructor(
    private readonly getClient: () => SheafClient | null,
    private readonly onActivity: () => void,
  ) {
    const suffix = crypto.randomBytes(4).toString('hex');
    this.sessionId = `vscode-${process.pid}-${suffix}`;

    this.disposables.push(
      vscode.workspace.onDidChangeTextDocument((e) => this.handleDocumentChanged(e)),
      vscode.workspace.onDidSaveTextDocument((doc) => this.handleDocumentSaved(doc)),
      vscode.workspace.onDidCloseTextDocument((doc) => this.handleDocumentClosed(doc)),
    );
  }

  private config() {
    const cfg = vscode.workspace.getConfiguration('sheaf');
    return {
      actorName: cfg.get<string>('actorName', 'human/vscode'),
      enableDirty: cfg.get<boolean>('enableDirtyBufferHazards', true),
      enableDrafts: cfg.get<boolean>('enableDraftCapture', true),
      draftDebounceMs: Math.max(300, cfg.get<number>('draftDebounceMs', 1500)),
    };
  }

  /**
   * Ensures this VS Code window is registered with the active daemon and
   * syncs current dirty buffers.
   */
  public async ensureRegistered(): Promise<void> {
    const client = this.getClient();
    if (!client) {
      this.registeredRoot = null;
      return;
    }
    if (this.registeredRoot === client.root) {
      return;
    }
    try {
      await client.registerSession(this.sessionId, this.config().actorName);
      this.registeredRoot = client.root;
      this.lastDirtyKey = '';
      await this.syncDirtyBuffersNow();
    } catch {
      this.registeredRoot = null;
    }
  }

  public resetRegistration(): void {
    this.registeredRoot = null;
    this.lastDirtyKey = '';
  }

  public relPathForDocument(doc: vscode.TextDocument, root: string): string | null {
    if (doc.uri.scheme !== 'file') {
      return null;
    }
    const rel = path.relative(root, doc.uri.fsPath);
    if (!rel || rel.startsWith('..') || path.isAbsolute(rel)) {
      return null;
    }
    const normalized = rel.split(path.sep).join('/');
    if (
      normalized === '.git' ||
      normalized.startsWith('.git/') ||
      normalized === '.sheaf' ||
      normalized.startsWith('.sheaf/')
    ) {
      return null;
    }
    return normalized;
  }

  private handleDocumentChanged(event: vscode.TextDocumentChangeEvent): void {
    const client = this.getClient();
    if (!client) {
      return;
    }
    const rel = this.relPathForDocument(event.document, client.root);
    if (!rel) {
      return;
    }
    this.scheduleDirtySync();

    const cfg = this.config();
    if (cfg.enableDrafts && event.document.isDirty && event.contentChanges.length > 0) {
      this.scheduleDraftPut(client, rel, event.document, cfg.draftDebounceMs);
    }
  }

  private handleDocumentSaved(doc: vscode.TextDocument): void {
    const client = this.getClient();
    if (!client) {
      return;
    }
    const rel = this.relPathForDocument(doc, client.root);
    if (!rel) {
      return;
    }
    const pending = this.draftTimers.get(rel);
    if (pending) {
      clearTimeout(pending);
      this.draftTimers.delete(rel);
    }
    void this.syncDirtyBuffersNow();
    // Give capture settle/delivery a brief moment, then refresh UI views.
    setTimeout(() => this.onActivity(), 250);
  }

  private handleDocumentClosed(doc: vscode.TextDocument): void {
    const client = this.getClient();
    if (!client) {
      return;
    }
    const rel = this.relPathForDocument(doc, client.root);
    if (rel) {
      const pending = this.draftTimers.get(rel);
      if (pending) {
        clearTimeout(pending);
        this.draftTimers.delete(rel);
      }
      this.scheduleDirtySync();
    }
  }

  private scheduleDirtySync(): void {
    if (!this.config().enableDirty) {
      return;
    }
    if (this.dirtyTimer) {
      clearTimeout(this.dirtyTimer);
    }
    this.dirtyTimer = setTimeout(() => {
      this.dirtyTimer = null;
      void this.syncDirtyBuffersNow();
    }, 150);
  }

  public async syncDirtyBuffersNow(): Promise<void> {
    const client = this.getClient();
    if (!client) {
      return;
    }
    const paths: string[] = [];
    if (this.config().enableDirty) {
      for (const doc of vscode.workspace.textDocuments) {
        if (!doc.isDirty) {
          continue;
        }
        const rel = this.relPathForDocument(doc, client.root);
        if (rel) {
          paths.push(rel);
        }
      }
    }
    paths.sort();
    const key = `${client.root}::${paths.join('|')}`;
    if (key === this.lastDirtyKey) {
      return;
    }
    this.lastDirtyKey = key;
    try {
      await client.reportDirtyBuffers(this.sessionId, paths);
      this.onActivity();
    } catch {
      this.lastDirtyKey = '';
    }
  }

  private scheduleDraftPut(
    client: SheafClient,
    rel: string,
    doc: vscode.TextDocument,
    debounceMs: number,
  ): void {
    const existing = this.draftTimers.get(rel);
    if (existing) {
      clearTimeout(existing);
    }
    const timer = setTimeout(() => {
      this.draftTimers.delete(rel);
      if (!doc.isDirty) {
        return;
      }
      const text = doc.getText();
      if (Buffer.byteLength(text, 'utf8') > 1024 * 1024) {
        return;
      }
      void client
        .putDraft(this.sessionId, rel, text, doc.version)
        .then(() => this.onActivity())
        .catch(() => {
          // Best-effort draft capture; never interrupt editing.
        });
    }, debounceMs);
    this.draftTimers.set(rel, timer);
  }

  public async clearOnShutdown(): Promise<void> {
    const client = this.getClient();
    if (!client) {
      return;
    }
    try {
      await client.reportDirtyBuffers(this.sessionId, []);
    } catch {
      // Daemon may already be stopped.
    }
  }

  public dispose(): void {
    if (this.dirtyTimer) {
      clearTimeout(this.dirtyTimer);
      this.dirtyTimer = null;
    }
    for (const t of this.draftTimers.values()) {
      clearTimeout(t);
    }
    this.draftTimers.clear();
    void this.clearOnShutdown();
    for (const d of this.disposables) {
      d.dispose();
    }
  }
}
