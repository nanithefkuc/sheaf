import test from 'node:test';
import assert from 'node:assert/strict';
import * as cp from 'node:child_process';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { createRequire } from 'node:module';

const require = createRequire(import.meta.url);
const {
  SheafClient,
  SheafDaemonOfflineError,
  SheafRpcError,
  findSheafRoot,
  isEnrolledV2,
} = require('../out/client.js');

function locateBinaries() {
  const repoRoot = path.resolve(path.dirname(new URL(import.meta.url).pathname), '..', '..', '..');
  const candidates = [
    process.env.SHEAF_TEST_BIN_DIR,
    path.join(repoRoot, 'target', 'release'),
    path.join(repoRoot, 'target', 'debug'),
  ].filter(Boolean);

  for (const dir of candidates) {
    const sheaf = path.join(dir, 'sheaf');
    const sheafd = path.join(dir, 'sheafd');
    if (fs.existsSync(sheaf) && fs.existsSync(sheafd)) {
      return { sheaf, sheafd };
    }
  }
  throw new Error(
    `Could not locate v2 sheaf/sheafd binaries (checked: ${candidates.join(', ')}). Build with cargo build --bin sheaf --bin sheafd.`,
  );
}

async function waitUntil(fn, timeoutMs = 15_000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await fn()) {
      return;
    }
    await new Promise((r) => setTimeout(r, 60));
  }
  throw new Error(`Timed out after ${timeoutMs}ms`);
}

test('SheafClient end-to-end against live sheafd control-v2.sock', async () => {
  const { sheaf, sheafd } = locateBinaries();
  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'sheaf-vscode-test-'));
  const subDir = path.join(tmpDir, 'src');
  fs.mkdirSync(subDir, { recursive: true });
  fs.writeFileSync(path.join(subDir, 'hello.ts'), 'export const greeting = "hello v1";\n');

  let daemon = null;
  try {
    assert.equal(isEnrolledV2(tmpDir), false);
    assert.equal(findSheafRoot(subDir), null);

    // Initialize store via CLI.
    cp.execFileSync(sheaf, ['--root', tmpDir, 'init'], { cwd: '/', stdio: 'pipe' });
    assert.equal(isEnrolledV2(tmpDir), true);
    assert.equal(findSheafRoot(subDir), tmpDir);

    const client = new SheafClient(tmpDir, () => sheaf);

    // Before daemon starts, status() throws SheafDaemonOfflineError.
    await assert.rejects(() => client.status(), SheafDaemonOfflineError);

    // Start real sheafd.
    daemon = cp.spawn(sheafd, ['run', '--root', tmpDir, '--backend', 'watcher'], {
      cwd: '/',
      stdio: 'ignore',
    });

    await waitUntil(async () => {
      try {
        const st = await client.status();
        return st.watching >= 1;
      } catch {
        return false;
      }
    });

    const st1 = await client.status();
    assert.equal(st1.backend, 'watcher');
    assert.equal(st1.enrolled, true);
    assert.ok(st1.last_lsn >= 1);
    assert.equal(st1.open_conflicts, 0);

    // Register VS Code session.
    const session = 'vscode-e2e-test';
    await client.registerSession(session, 'human/vscode');

    // Create a second edit and wait for capture.
    const lsnBeforeEdit = st1.last_lsn;
    fs.writeFileSync(
      path.join(subDir, 'hello.ts'),
      'export const greeting = "hello v2";\nexport const extra = 42;\n',
    );
    await waitUntil(async () => (await client.status()).last_lsn > lsnBeforeEdit);

    // Log & Diff.
    const logRes = await client.log({ path: 'src/hello.ts', follow: true, limit: 20 });
    const sheets = logRes.entries.filter((e) => e.kind === 'sheet' && e.on);
    assert.ok(sheets.length >= 2);
    const newestLsn = sheets[0].lsn;

    const diffRes = await client.diff({ path: 'src/hello.ts', from: newestLsn, to: newestLsn });
    assert.equal(diffRes.files.length, 1);
    assert.equal(diffRes.files[0].after?.kind, 'text');
    assert.match(diffRes.files[0].after?.text ?? '', /hello v2/);

    // Exact per-Sheet diff (before = parents, after = parents ∪ {sheet})
    const sheetDiff = await client.diff({ sheet: newestLsn });
    assert.equal(sheetDiff.files.length, 1);
    assert.equal(sheetDiff.files[0].changed, true);
    assert.match(sheetDiff.files[0].before?.text ?? '', /hello v1/);
    assert.match(sheetDiff.files[0].after?.text ?? '', /hello v2/);
    assert.notEqual(sheetDiff.files[0].before?.text, sheetDiff.files[0].after?.text);

    // Chapter, Branch, View, Doctor, Grep.
    await client.chapter('before-experiment', true);
    await client.createBranch('exp-branch');
    const branches = await client.listBranches();
    assert.ok(branches.branches.some((b) => b.name === 'exp-branch'));

    await client.spawnView('sandbox');
    const views = await client.listViews();
    assert.ok(views.views.some((v) => v.name === 'sandbox' && typeof v.id === 'number'));
    await client.dropView('sandbox');

    const doc = await client.doctor();
    assert.equal(doc.clean, true);

    const grepRes = await client.grep({ pattern: 'hello v1', history: true, limit: 20 });
    assert.ok(grepRes.matches.length >= 1);
    assert.equal(grepRes.matches[0].path, 'src/hello.ts');
    assert.ok(typeof grepRes.matches[0].annotation === 'string');

    // Draft capture round-trip (§4.8).
    await client.putDraft(session, 'src/hello.ts', 'export const draftOnly = true;\n', 7);
    const drafts = await client.listDrafts('src/hello.ts');
    assert.equal(drafts.drafts.length, 1);
    assert.equal(drafts.drafts[0].latest_version, 7);
    const detail = await client.getDraft('src/hello.ts', session, 0);
    assert.match(detail.draft?.text ?? '', /draftOnly/);
    const cleared = await client.clearDrafts(session, 'src/hello.ts');
    assert.equal(cleared.removed, 1);

    // Dirty buffer hazard (§4.7): undo rejected while dirty, succeeds after clearing.
    await client.reportDirtyBuffers(session, ['src/hello.ts']);
    await assert.rejects(
      () => client.undo({ sheets: [newestLsn], session }),
      (err) => {
        assert.ok(err instanceof SheafRpcError);
        assert.equal(err.code, 'rejected');
        assert.equal(err.data?.hazards?.[0]?.kind, 'dirty_buffer');
        assert.equal(err.data?.hazards?.[0]?.path, 'src/hello.ts');
        return true;
      },
    );

    await client.reportDirtyBuffers(session, []);
    await client.undo({ sheets: [newestLsn], session });
    assert.match(fs.readFileSync(path.join(subDir, 'hello.ts'), 'utf8'), /hello v1/);

    // Clean shutdown.
    await client.call('shutdown');
  } finally {
    if (daemon && !daemon.killed) {
      daemon.kill('SIGTERM');
    }
    fs.rmSync(tmpDir, { recursive: true, force: true });
  }
});
