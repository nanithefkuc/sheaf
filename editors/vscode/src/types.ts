/**
 * Typed JSON-RPC v2 protocol shapes matching `crates/sheafd/src/methods.rs`
 * and `crates/sheaf-protocol/src/lib.rs`.
 */

export const PROTOCOL_VERSION = 2;

export interface RpcRequest {
  version: number;
  id: number;
  method: string;
  params: Record<string, unknown>;
}

export interface RpcError {
  code: string;
  message: string;
  data?: unknown;
}

export interface RpcResponse<T = unknown> {
  version: number;
  id: number;
  result: T | null;
  error: RpcError | null;
}

export interface DirtyHazard {
  kind: 'dirty_buffer';
  path: string;
  session: string;
}

export interface OpenConflictDetail {
  file_id: number;
  path: string | null;
  sheet_id: number;
  lines: [number, number];
}

export interface StatusResult {
  root: string;
  backend: 'watcher' | 'fuse';
  enrolled: boolean;
  watching: number;
  watch_dirs: number | null;
  last_lsn: number;
  next_lsn: number;
  chapters: number;
  branches: number;
  open_conflicts: number;
  open_conflicts_detail: OpenConflictDetail[];
  dirty_buffers?: DirtyHazard[];
  mount: null | {
    mounted: boolean;
    unmounting: boolean;
    root: string;
    backing_ino: number;
  };
  capture: {
    commits: number;
    last_commit_lsn: number | null;
    events_processed: number;
    events_deferred: number;
    uncertain_provenance: number;
    bytes_captured: number;
    commit_uncertain: boolean;
  };
  pending: {
    events: number;
  };
  daemon: {
    pid: number;
    uptime_s: number;
    single_writer: boolean;
  };
}

export interface SheetLogEntry {
  kind: 'sheet';
  lsn: number;
  file_id: number;
  path: string | null;
  on: boolean;
  actor: string | null;
  timestamp_ns: number;
  op_group: number | null;
  flags: {
    stale_write: boolean;
    conflict: boolean;
  };
  content_kind: string;
  size: number | null;
  diff_stats: {
    ops?: number;
    inserted_bytes?: number;
    deleted_bytes?: number;
    inserted_lines?: number;
    whole_bytes?: number;
    mode?: number;
  } | null;
}

export interface DirOpLogEntry {
  kind: 'dirop';
  lsn: number;
  file_id: number;
  path: string | null;
  op: string;
  on: boolean;
}

export interface ChapterLogEntry {
  kind: 'chapter';
  lsn: number;
  id: number;
  view: number;
  label: string;
  scope: unknown;
  pinned: boolean;
}

export interface BranchLogEntry {
  kind: 'branch';
  lsn: number;
  name: string;
  view: number;
  files: number;
}

export interface CommitFrameLogEntry {
  kind: 'commit_frame';
  lsn: number;
  sha: string;
  start_lsn: number;
  end_lsn: number;
  git_branch: string | null;
  message: string;
  amended: boolean;
}

export type LogEntry =
  | SheetLogEntry
  | DirOpLogEntry
  | ChapterLogEntry
  | BranchLogEntry
  | CommitFrameLogEntry;

export interface LogResult {
  root: string;
  entries: LogEntry[];
  total: number;
  truncated: boolean;
}

export interface DiffFileImage {
  kind: 'text' | 'text_lww' | 'binary' | 'symlink' | string;
  size: number;
  hash?: string;
  mode?: number;
  text?: string | null;
}

export interface DiffFileEntry {
  path: string | null;
  file_id: number;
  changed: boolean;
  before: DiffFileImage | null;
  after: DiffFileImage | null;
  unified_diff: string | null;
}

export interface DiffResult {
  root: string;
  from: number;
  to: number;
  files: DiffFileEntry[];
  truncated: boolean;
}

export interface GrepMatch {
  file_id: number;
  path: string | null;
  line: number;
  column: number;
  text: string;
  status: string;
  annotation: string;
  view: number;
  sheet: number | null;
  chapter: string | null;
  actor: string | null;
  deleted_by: number | null;
  lsn: number | null;
}

export interface GrepResult {
  root: string;
  pattern: string;
  matches: GrepMatch[];
  count: number;
  truncated?: boolean;
  indexed_lsn?: number;
}

export interface DraftSummary {
  session: string;
  path: string;
  count: number;
  latest_timestamp_ns: number;
  latest_size: number;
  latest_version: number | null;
  preview: string;
}

export interface DraftDetail {
  session: string;
  path: string;
  index: number;
  count: number;
  timestamp_ns: number;
  version: number | null;
  size: number;
  text: string;
}

export interface ViewInfo {
  id: number;
  name: string;
  parent: number;
  at_lsn: number;
  root: string;
}

export interface BranchInfo {
  name: string;
  at: number;
  view: number;
  files: number;
}

export interface DoctorResult {
  root: string;
  clean: boolean;
  problems: Array<{ severity?: string; kind?: string; reason?: string }>;
}
