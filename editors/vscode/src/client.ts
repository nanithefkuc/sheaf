import * as cp from 'child_process';
import * as fs from 'fs';
import * as net from 'net';
import * as os from 'os';
import * as path from 'path';
import {
  BranchInfo,
  DiffResult,
  DoctorResult,
  DraftDetail,
  DraftSummary,
  GrepResult,
  LogResult,
  PROTOCOL_VERSION,
  RpcError,
  RpcRequest,
  RpcResponse,
  StatusResult,
  ViewInfo,
} from './types';

const DEADLINE_MS = 10_000;
const MAX_FRAME_BYTES = 16 * 1024 * 1024;
const ENDPOINT_FILE = 'control-v2.endpoint';
const ENDPOINT_SCHEMA = 1;
const MAX_ENDPOINT_BYTES = 1024;
const WINDOWS_PIPE_TRANSPORT = 'windows-pipe';
const LOWER_HEX_32 = /^[0-9a-f]{32}$/;
const ENDPOINT_KEYS = new Set([
  'schema',
  'protocol',
  'transport',
  'pipe',
  'root_id',
  'instance',
  'pid',
]);

export class SheafRpcError extends Error {
  public readonly code: string;
  public readonly data: unknown;

  constructor(err: RpcError) {
    super(err.message);
    this.name = 'SheafRpcError';
    this.code = err.code;
    this.data = err.data;
  }
}

export class SheafDaemonOfflineError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'SheafDaemonOfflineError';
  }
}

/**
 * Checks whether `dir` is an enrolled Sheaf v2 repository.
 */
export function isEnrolledV2(dir: string): boolean {
  try {
    const fmt = fs.readFileSync(path.join(dir, '.sheaf', 'FORMAT'), 'utf8').trim();
    return fmt.startsWith('sheaf-v2-store');
  } catch {
    return false;
  }
}

/**
 * Walks upward from `startDir` to find the nearest enrolled Sheaf v2 root.
 */
export function findSheafRoot(startDir: string): string | null {
  let cur = path.resolve(startDir);
  for (;;) {
    if (isEnrolledV2(cur)) {
      return cur;
    }
    const parent = path.dirname(cur);
    if (parent === cur) {
      return null;
    }
    cur = parent;
  }
}

/**
 * Direct Unix-domain-socket client for `sheafd` control protocol v2.
 */
export class SheafClient {
  private nextId = 1;

  constructor(
    public readonly root: string,
    private readonly binaryPath: () => string,
  ) {}

  public socketPath(): string {
    return path.join(
      this.root,
      '.sheaf',
      'run',
      process.platform === 'win32' ? ENDPOINT_FILE : 'control-v2.sock',
    );
  }

  private readWindowsEndpoint(): string {
    const epPath = path.join(this.root, '.sheaf', 'run', ENDPOINT_FILE);
    let buf: Buffer;
    try {
      const stat = fs.lstatSync(epPath);
      if (stat.size === 0) {
        throw new Error(`invalid control endpoint ${epPath}: file is empty`);
      }
      if (stat.size > MAX_ENDPOINT_BYTES) {
        throw new Error(
          `invalid control endpoint ${epPath}: exceeds ${MAX_ENDPOINT_BYTES} bytes`,
        );
      }
      buf = fs.readFileSync(epPath);
    } catch (err) {
      const errno = err as NodeJS.ErrnoException;
      if (errno.code === 'ENOENT') {
        throw new SheafDaemonOfflineError(`sheafd is not running at ${this.root}`);
      }
      throw err;
    }

    if (buf.length === 0) {
      throw new Error(`invalid control endpoint ${epPath}: file is empty`);
    }
    if (buf.length > MAX_ENDPOINT_BYTES) {
      throw new Error(
        `invalid control endpoint ${epPath}: exceeds ${MAX_ENDPOINT_BYTES} bytes`,
      );
    }
    if (buf.length >= 3 && buf[0] === 0xef && buf[1] === 0xbb && buf[2] === 0xbf) {
      throw new Error(`invalid control endpoint ${epPath}: UTF-8 BOM is not allowed`);
    }

    let text: string;
    try {
      text = new TextDecoder('utf-8', { fatal: true }).decode(buf);
    } catch {
      throw new Error(`invalid control endpoint ${epPath}: file is not valid UTF-8`);
    }

    let parsed: unknown;
    try {
      parsed = JSON.parse(text);
    } catch (err) {
      throw new Error(`invalid control endpoint ${epPath}: ${(err as Error).message}`);
    }
    if (typeof parsed !== 'object' || parsed === null || Array.isArray(parsed)) {
      throw new Error(`invalid control endpoint ${epPath}: expected JSON object`);
    }

    const obj = parsed as Record<string, unknown>;
    for (const key of Object.keys(obj)) {
      if (!ENDPOINT_KEYS.has(key)) {
        throw new Error(`invalid control endpoint ${epPath}: unknown field "${key}"`);
      }
    }
    if (obj.schema !== ENDPOINT_SCHEMA) {
      throw new Error(
        `invalid control endpoint ${epPath}: unsupported schema ${String(obj.schema)}`,
      );
    }
    if (obj.protocol !== PROTOCOL_VERSION) {
      throw new Error(
        `invalid control endpoint ${epPath}: unsupported protocol ${String(obj.protocol)}`,
      );
    }
    if (obj.transport !== WINDOWS_PIPE_TRANSPORT) {
      throw new Error(
        `invalid control endpoint ${epPath}: unsupported transport ${String(obj.transport)}`,
      );
    }
    if (
      typeof obj.pid !== 'number' ||
      !Number.isInteger(obj.pid) ||
      obj.pid <= 0 ||
      obj.pid > 0xffffffff
    ) {
      throw new Error(`invalid control endpoint ${epPath}: invalid pid`);
    }
    if (typeof obj.root_id !== 'string' || !LOWER_HEX_32.test(obj.root_id)) {
      throw new Error(`invalid control endpoint ${epPath}: invalid root_id`);
    }
    if (typeof obj.instance !== 'string' || !LOWER_HEX_32.test(obj.instance)) {
      throw new Error(`invalid control endpoint ${epPath}: invalid instance`);
    }
    const expectedPipe = `\\\\.\\pipe\\sheaf-v2-${obj.root_id}-${obj.instance}`;
    if (typeof obj.pipe !== 'string' || obj.pipe !== expectedPipe) {
      throw new Error(`invalid control endpoint ${epPath}: invalid pipe name`);
    }
    return obj.pipe;
  }

  public async call<T = unknown>(
    method: string,
    params: Record<string, unknown> = {},
  ): Promise<T> {
    const connectPath =
      process.platform === 'win32' ? this.readWindowsEndpoint() : this.socketPath();
    const id = this.nextId++;
    const req: RpcRequest = {
      version: PROTOCOL_VERSION,
      id,
      method,
      params,
    };
    const payload = `${JSON.stringify(req)}\n`;
    if (Buffer.byteLength(payload, 'utf8') > MAX_FRAME_BYTES) {
      throw new Error(`control frame exceeds ${MAX_FRAME_BYTES} bytes`);
    }

    const line = await new Promise<string>((resolve, reject) => {
      let settled = false;
      const done = (fn: () => void) => {
        if (!settled) {
          settled = true;
          clearTimeout(timer);
          socket.destroy();
          fn();
        }
      };

      const socket = net.createConnection({ path: connectPath });
      const chunks: Buffer[] = [];
      let totalBytes = 0;

      const timer = setTimeout(() => {
        done(() => reject(new Error(`sheafd RPC "${method}" timed out after ${DEADLINE_MS}ms`)));
      }, DEADLINE_MS);

      socket.on('connect', () => {
        socket.write(payload);
      });

      socket.on('data', (chunk: Buffer) => {
        const nl = chunk.indexOf(0x0a);
        if (nl !== -1) {
          const frameBytes = totalBytes + nl;
          if (frameBytes > MAX_FRAME_BYTES) {
            done(() => reject(new Error(`sheafd response exceeded ${MAX_FRAME_BYTES} bytes`)));
            return;
          }
          chunks.push(chunk.subarray(0, nl));
          const buf = Buffer.concat(chunks);
          done(() => resolve(buf.toString('utf8')));
          return;
        }
        totalBytes += chunk.length;
        if (totalBytes > MAX_FRAME_BYTES) {
          done(() => reject(new Error(`sheafd response exceeded ${MAX_FRAME_BYTES} bytes`)));
          return;
        }
        chunks.push(chunk);
      });

      socket.on('error', (err: NodeJS.ErrnoException) => {
        if (err.code === 'ENOENT' || err.code === 'ECONNREFUSED') {
          done(() => reject(new SheafDaemonOfflineError(`sheafd is not running at ${this.root}`)));
        } else {
          done(() => reject(err));
        }
      });

      socket.on('end', () => {
        if (!settled) {
          const hasPartial = chunks.some((c) => c.length > 0);
          done(() =>
            reject(
              new Error(
                hasPartial
                  ? 'sheafd closed connection with truncated response (missing newline)'
                  : 'sheafd closed connection before responding',
              ),
            ),
          );
        }
      });
    });

    const resp = JSON.parse(line) as RpcResponse<T>;
    if (resp.version !== PROTOCOL_VERSION) {
      throw new Error(
        `protocol version mismatch: sheafd answered v${resp.version}, expected v${PROTOCOL_VERSION}`,
      );
    }
    if (resp.error) {
      throw new SheafRpcError(resp.error);
    }
    return resp.result as T;
  }

  // ---- Typed RPC wrappers -------------------------------------------------

  public status(): Promise<StatusResult> {
    return this.call<StatusResult>('status');
  }

  public log(params: {
    limit?: number;
    path?: string;
    follow?: boolean;
    git_branch?: string;
  } = {}): Promise<LogResult> {
    return this.call<LogResult>('log', params);
  }

  public diff(params: {
    path?: string;
    from?: number | string;
    to?: number | string;
    sheet?: number;
  } = {}): Promise<DiffResult> {
    return this.call<DiffResult>('diff', params);
  }

  public doctor(): Promise<DoctorResult> {
    return this.call<DoctorResult>('doctor');
  }

  public registerSession(session: string, actor: string): Promise<unknown> {
    return this.call('register_session', { session, actor });
  }

  public reportDirtyBuffers(session: string, paths: string[]): Promise<unknown> {
    return this.call('dirty_buffers', { session, paths });
  }

  public putDraft(
    session: string,
    relPath: string,
    text: string,
    version?: number,
  ): Promise<{ draft: DraftSummary }> {
    const params: Record<string, unknown> = {
      action: 'put',
      session,
      path: relPath,
      text,
    };
    if (version !== undefined) {
      params.version = version;
    }
    return this.call('draft', params);
  }

  public listDrafts(filterPath?: string, filterSession?: string): Promise<{ drafts: DraftSummary[] }> {
    const params: Record<string, unknown> = { action: 'list' };
    if (filterPath) {
      params.path = filterPath;
    }
    if (filterSession) {
      params.session = filterSession;
    }
    return this.call('draft', params);
  }

  public getDraft(
    relPath: string,
    session?: string,
    index = 0,
  ): Promise<{ draft: DraftDetail | null }> {
    const params: Record<string, unknown> = { action: 'get', path: relPath, index };
    if (session) {
      params.session = session;
    }
    return this.call('draft', params);
  }

  public clearDrafts(session: string, relPath?: string): Promise<{ removed: number }> {
    const params: Record<string, unknown> = { action: 'clear', session };
    if (relPath) {
      params.path = relPath;
    }
    return this.call('draft', params);
  }

  public chapter(label: string, pinned = false, scope?: string): Promise<unknown> {
    const params: Record<string, unknown> = { label, pinned };
    if (scope) {
      params.scope = scope;
    }
    return this.call('chapter', params);
  }

  public undo(params: {
    sheets?: number[];
    chapter?: string;
    path?: string;
    force?: boolean;
    dry_run?: boolean;
    session?: string;
  }): Promise<unknown> {
    return this.call('undo', params);
  }

  public redo(params: {
    sheets?: number[];
    chapter?: string;
    path?: string;
    force?: boolean;
    dry_run?: boolean;
    session?: string;
  }): Promise<unknown> {
    return this.call('redo', params);
  }

  public rewind(params: {
    lsn?: number;
    target?: string | number;
    path?: string;
    force?: boolean;
    dry_run?: boolean;
    session?: string;
  }): Promise<unknown> {
    return this.call('rewind', params);
  }

  public grep(params: {
    pattern: string;
    fixed_strings?: boolean;
    ignore_case?: boolean;
    history?: boolean;
    undone?: boolean;
    path?: string;
    limit?: number;
  }): Promise<GrepResult> {
    return this.call<GrepResult>('grep', params);
  }

  public up(force = false): Promise<unknown> {
    return this.call('up', { force });
  }

  public down(lazy = false): Promise<unknown> {
    return this.call('down', { lazy });
  }

  public listViews(): Promise<{ views: ViewInfo[] }> {
    return this.call('view', { action: 'list' });
  }

  public spawnView(name: string): Promise<unknown> {
    return this.call('view', { action: 'spawn', name });
  }

  public applyView(name: string, force = false): Promise<unknown> {
    return this.call('view', { action: 'apply', name, force });
  }

  public dropView(name: string): Promise<unknown> {
    return this.call('view', { action: 'drop', name });
  }

  public listBranches(): Promise<{ branches: BranchInfo[] }> {
    return this.call('branch', { action: 'list' });
  }

  public createBranch(name: string, at?: string | number): Promise<unknown> {
    const params: Record<string, unknown> = { action: 'create', name };
    if (at !== undefined) {
      params.at = at;
    }
    return this.call('branch', params);
  }

  // ---- CLI lifecycle helpers (for init / daemon start / stop) -------------

  public runCli(args: string[]): Promise<{ stdout: string; stderr: string }> {
    return new Promise((resolve, reject) => {
      const bin = this.binaryPath();
      const child = cp.spawn(bin, ['--root', this.root, ...args], {
        cwd: os.tmpdir(),
        env: process.env,
      });
      let stdout = '';
      let stderr = '';
      child.stdout.on('data', (d) => (stdout += d.toString()));
      child.stderr.on('data', (d) => (stderr += d.toString()));
      child.on('error', (err) => reject(err));
      child.on('close', (code) => {
        if (code === 0) {
          resolve({ stdout, stderr });
        } else {
          reject(new Error(stderr.trim() || stdout.trim() || `${bin} exited with code ${code}`));
        }
      });
    });
  }
}
