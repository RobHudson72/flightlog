import { describe, it, expect, beforeEach, afterEach, vi } from 'vitest';
import { spawn, execFileSync, type ChildProcess } from 'node:child_process';
import { createRequire } from 'node:module';
import { pathToFileURL, fileURLToPath } from 'node:url';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import {
  tryAcquireIndexerLock,
  releaseIndexerLock,
  startIndexerElection,
  type IndexerElection,
} from './indexer-lock.js';

const require = createRequire(import.meta.url);
const betterSqlitePath = require.resolve('better-sqlite3');
const builtModule = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..', 'dist', 'indexer-lock.js');

// Plain JavaScript child (Node 22 does not run .ts): opens indexer-lock.db with
// better-sqlite3 (timeout 0), runs BEGIN EXCLUSIVE, reports, and holds.
const HOLDER_SCRIPT = `
const Database = require(process.argv[2]);
// Keep the handle reachable: a local const gets garbage collected, which closes it and frees the lock.
globalThis.db = new Database(require('node:path').join(process.argv[3], 'indexer-lock.db'), { timeout: 0 });
globalThis.db.exec('BEGIN EXCLUSIVE');
process.stdout.write('locked\\n');
setInterval(() => {}, 1000);
`;

describe('indexer lock', () => {
  let tmpDir: string;
  let children: ChildProcess[];
  let elections: IndexerElection[];

  beforeEach(() => {
    delete process.env['PARALLEL_CODE_LOGS_DIR'];
    tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'flightlog-lock-'));
    children = [];
    elections = [];
  });

  afterEach(() => {
    for (const e of elections) e.stop();
    for (const c of children) {
      if (c.exitCode === null && c.signalCode === null) c.kill('SIGKILL');
    }
    releaseIndexerLock();
    vi.restoreAllMocks();
    try { fs.rmSync(tmpDir, { recursive: true, force: true }); } catch { /* Windows file locks */ }
  });

  function startHolder(dir: string): Promise<ChildProcess> {
    const script = path.join(tmpDir, 'holder.cjs');
    fs.writeFileSync(script, HOLDER_SCRIPT);
    const child = spawn(process.execPath, [script, betterSqlitePath, dir], { stdio: ['ignore', 'pipe', 'pipe'] });
    children.push(child);
    return new Promise((resolve, reject) => {
      child.once('error', reject);
      child.once('exit', (code) => reject(new Error(`holder exited early (code ${code})`)));
      child.stdout!.on('data', (d: Buffer) => {
        if (d.toString().includes('locked')) {
          child.removeAllListeners('exit');
          resolve(child);
        }
      });
    });
  }

  function killHard(child: ChildProcess): Promise<void> {
    return new Promise((resolve) => {
      child.once('exit', () => resolve());
      child.kill('SIGKILL');
    });
  }

  it('acquire: the first attempt is the indexer, a second process on the same directory is a reader', () => {
    expect(tryAcquireIndexerLock(tmpDir)).toBe('indexer');

    // The child runs the module itself, from the compiled output of npm run build.
    expect(fs.existsSync(builtModule), `compiled module missing at ${builtModule}; run npm run build in the worktree first`).toBe(true);
    const code = `import(${JSON.stringify(pathToFileURL(builtModule).href)}).then((m) => { process.stdout.write(m.tryAcquireIndexerLock(process.argv[1])); process.exit(0); });`;
    const out = execFileSync(process.execPath, ['-e', code, tmpDir], { encoding: 'utf8' });
    expect(out).toBe('reader');
  });

  it('hard kill: after the holder is killed with SIGKILL the next attempt is the indexer', async () => {
    const holder = await startHolder(tmpDir);
    // While the holder lives, the lock is not available (guards against a vacuous pass).
    expect(tryAcquireIndexerLock(tmpDir)).toBe('reader');

    await killHard(holder);
    expect(tryAcquireIndexerLock(tmpDir)).toBe('indexer');
  });

  it('other error: a directory that cannot be created is a reader with one stderr line', () => {
    const blocker = path.join(tmpDir, 'regular-file');
    fs.writeFileSync(blocker, 'not a directory');
    const writes: string[] = [];
    vi.spyOn(process.stderr, 'write').mockImplementation((chunk: string | Uint8Array) => {
      writes.push(String(chunk));
      return true;
    });

    const role = tryAcquireIndexerLock(path.join(blocker, 'sub'));
    vi.restoreAllMocks();

    expect(role).toBe('reader');
    const lockLines = writes.filter((w) => w.startsWith('flightlog: indexer lock failed:'));
    expect(lockLines.length, `stderr writes seen: ${writes.length}`).toBe(1);
    expect(writes.length, 'no other stderr write in the attempt').toBe(1);
  });

  it('takeover: a reader whose indexer is killed becomes the indexer within 1 s and starts once', async () => {
    const holder = await startHolder(tmpDir);
    const onIndexer = vi.fn();

    const election = await startIndexerElection({ dir: tmpDir, onIndexer, intervalMs: 100 });
    elections.push(election);
    expect(onIndexer).toHaveBeenCalledTimes(0);

    await killHard(holder);
    const killedAt = Date.now();
    while (onIndexer.mock.calls.length === 0 && Date.now() - killedAt < 1000) {
      await new Promise((r) => setTimeout(r, 25));
    }
    expect(onIndexer).toHaveBeenCalledTimes(1);

    // Re-checks stop once this copy indexes: still exactly one call.
    await new Promise((r) => setTimeout(r, 400));
    expect(onIndexer).toHaveBeenCalledTimes(1);
  });
});
