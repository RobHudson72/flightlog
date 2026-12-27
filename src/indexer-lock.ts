import Database from 'better-sqlite3';
import fs from 'node:fs';
import path from 'node:path';

export type IndexerRole = 'indexer' | 'reader';

export const LOCK_FILE_NAME = 'indexer-lock.db';
export const RECHECK_INTERVAL_MS = 30_000;

// The Database object holding BEGIN EXCLUSIVE lives here, at module level, for
// the life of the process. Were it only a local, garbage collection would close
// it and free the lock while this copy still indexes (CAD-L-1430, medium 1).
let heldLock: Database.Database | null = null;
let currentRole: IndexerRole | null = null;

/** The role this copy last settled on, or null before the first attempt. */
export function getIndexerRole(): IndexerRole | null {
  return currentRole;
}

function reportLockFailure(e: unknown): void {
  const msg = e instanceof Error ? e.message : String(e);
  process.stderr.write(`flightlog: indexer lock failed: ${msg}\n`);
}

/**
 * One attempt at becoming the indexer: BEGIN EXCLUSIVE on indexer-lock.db in
 * `dir`, with timeout 0. Success holds the transaction until the process ends.
 * SQLITE_BUSY means another copy indexes: reader. Any other error is written to
 * stderr and this copy is a reader until the next attempt.
 */
export function tryAcquireIndexerLock(dir: string): IndexerRole {
  if (heldLock) {
    currentRole = 'indexer';
    return 'indexer';
  }
  let db: Database.Database | null = null;
  try {
    fs.mkdirSync(dir, { recursive: true });
    db = new Database(path.join(dir, LOCK_FILE_NAME), { timeout: 0 });
    db.exec('BEGIN EXCLUSIVE');
    heldLock = db;
    currentRole = 'indexer';
    return 'indexer';
  } catch (e) {
    if (db) {
      try { db.close(); } catch { /* closing a failed attempt; the failure itself is handled below */ }
    }
    if (!(e instanceof Error && (e as { code?: unknown }).code === 'SQLITE_BUSY')) {
      reportLockFailure(e);
    }
    currentRole = 'reader';
    return 'reader';
  }
}

/** Frees the held lock (tests only; a running server holds it until exit). */
export function releaseIndexerLock(): void {
  if (heldLock) {
    try { heldLock.close(); } catch { /* released either way */ }
    heldLock = null;
  }
  currentRole = null;
}

export interface IndexerElection {
  stop(): void;
}

/**
 * Takes part in the election: tries now, and while a reader retries every
 * `intervalMs`. On becoming the indexer, calls `onIndexer` exactly once (the
 * startup ingest, then the watcher) and stops re-checking. The first attempt's
 * onIndexer is awaited, so the caller sees the startup work done.
 */
export async function startIndexerElection(opts: {
  dir: string;
  onIndexer: () => Promise<void> | void;
  intervalMs?: number;
}): Promise<IndexerElection> {
  const intervalMs = opts.intervalMs ?? RECHECK_INTERVAL_MS;
  let timer: ReturnType<typeof setInterval> | null = null;
  let started = false;

  const stop = (): void => {
    if (timer) {
      clearInterval(timer);
      timer = null;
    }
  };

  const attempt = async (): Promise<void> => {
    if (started) return;
    if (tryAcquireIndexerLock(opts.dir) !== 'indexer') return;
    started = true;
    stop();
    await opts.onIndexer();
  };

  await attempt();
  if (!started) {
    timer = setInterval(() => {
      attempt().catch((e) => {
        const msg = e instanceof Error ? e.message : String(e);
        process.stderr.write(`flightlog: indexer start failed: ${msg}\n`);
      });
    }, intervalMs);
    timer.unref();
  }
  return { stop };
}
