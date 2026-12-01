// @effect-diagnostics-next-line nodeBuiltinImport:off - Isolated child-process reader enables instant SIGKILL cancellation on stalled SQLite queries.
import * as NodeChildProcess from "node:child_process";
// @effect-diagnostics-next-line nodeBuiltinImport:off - Private parent-owned snapshot directory nonce prevents /tmp collisions.
import * as NodeCrypto from "node:crypto";
// @effect-diagnostics-next-line nodeBuiltinImport:off - Synchronous snapshot cleanup on child exit and process exit guarantees zero leaked temp DB copies.
import * as NodeFS from "node:fs";
// @effect-diagnostics-next-line nodeBuiltinImport:off - FileHandle type for /proc/self/fd-pinned async sweep.
import type * as NodeFSP from "node:fs/promises";
import * as NodeOS from "node:os";
// @effect-diagnostics-next-line nodeBuiltinImport:off - Path join for profile-local conversation DB path without requiring Path service.
import * as NodePath from "node:path";
import * as NodeSea from "node:sea";

import * as Data from "effect/Data";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import * as Semaphore from "effect/Semaphore";

import { fields, nested, numberAt, timestamp } from "../Drivers/antigravityProtobuf.ts";
import {
  ANTIGRAVITY_COMPACTION_READER_WORKER_ENV,
  type CompactionWorkerWireReply,
  type SerializedCheckpointRow,
} from "./antigravityCompactionReaderWorker.ts";

/**
 * Antigravity native `CortexStepType.CHECKPOINT`.
 * Confirmed empirically across live Antigravity `conversations/*.db` trajectories.
 */
const STEP_TYPE_CHECKPOINT = 23;

/**
 * Exact `CortexStepStatus` classification for `CHECKPOINT` steps:
 * - `0` (UNSPECIFIED), `1` (PENDING), `2` (RUNNING), or unknown -> non-terminal regardless of `error_details` (watermark MUST stay strictly below it).
 * - `3` (DONE) and `5` (CLEARED — superseded prior checkpoint that still completed) with strict SQL `error_details IS NULL` -> completed compaction.
 * - `4` (INVALID), `6` (CANCELED), `7` (ERROR), `12` (INTERRUPTED), or terminal status (`3`/`5`) with `error_details IS NOT NULL` (including empty non-null blobs) -> terminal non-compaction (watermark advances past it).
 */
const STATUS_DONE = 3;
const STATUS_INVALID = 4;
const STATUS_CLEARED = 5;
const STATUS_CANCELED = 6;
const STATUS_ERROR = 7;
const STATUS_INTERRUPTED = 12;

const COMPACTION_PAGE_ROWS = 128;
const MAX_IDLE_WORKERS = 2;
const MAX_CONCURRENT_WORKERS = 4;

const NativeSessionUuidSchema = Schema.String.check(Schema.isUUID(4));
const isNativeSessionId = Schema.is(NativeSessionUuidSchema);

export interface AntigravityNativeCompaction {
  readonly stepIndex: number;
  readonly nativeItemId: string;
  readonly startedAt: DateTime.Utc;
  readonly completedAt: DateTime.Utc;
  readonly beforeTokenCount?: number;
}

export type AntigravityCompactionReadResult =
  | {
      readonly state: "ok";
      readonly compactions: ReadonlyArray<AntigravityNativeCompaction>;
      readonly nextTerminalStepIndex: number;
    }
  | {
      readonly state: "unknown";
      readonly reason: string;
    };

class AntigravityCompactionReaderFailure extends Data.TaggedError(
  "AntigravityCompactionReaderFailure",
)<{
  readonly reason: string;
  readonly cause?: unknown;
}> {}

const isReaderFailure = (value: unknown): value is AntigravityCompactionReaderFailure =>
  typeof value === "object" &&
  value !== null &&
  "_tag" in value &&
  (value as { readonly _tag?: unknown })._tag === "AntigravityCompactionReaderFailure";

interface SessionLockEntry {
  readonly semaphore: Semaphore.Semaphore;
  active: number;
}

const sessionLocks = new Map<string, SessionLockEntry>();

const withSessionLock = <A, E, R>(
  key: string,
  effect: Effect.Effect<A, E, R>,
): Effect.Effect<A, E, R> =>
  Effect.uninterruptibleMask((restore) => {
    let entry = sessionLocks.get(key);
    if (entry === undefined) {
      entry = { semaphore: Semaphore.makeUnsafe(1), active: 0 };
      sessionLocks.set(key, entry);
    }
    entry.active += 1;
    const locked = entry;
    return restore(locked.semaphore.withPermit(effect)).pipe(
      Effect.ensuring(
        Effect.sync(() => {
          locked.active -= 1;
          if (locked.active <= 0 && sessionLocks.get(key) === locked) {
            sessionLocks.delete(key);
          }
        }),
      ),
    );
  });

function collectErrorText(value: unknown, depth = 0, seen = new Set<unknown>()): string {
  if (value === null || value === undefined || depth > 6) {
    return "";
  }
  if (typeof value === "string" || typeof value === "number" || typeof value === "boolean") {
    return String(value);
  }
  if (typeof value !== "object" || seen.has(value)) {
    return "";
  }
  seen.add(value);
  const parts: Array<string> = [String(value)];
  const record = value as Record<string, unknown>;
  for (const key of ["message", "code", "errstr", "reason", "cause", "error"]) {
    if (key in record && record[key] !== undefined) {
      const child = collectErrorText(record[key], depth + 1, seen);
      if (child.length > 0) {
        parts.push(child);
      }
    }
  }
  return parts.join(" ");
}

function classifySqliteFailure(cause: unknown): string {
  if (isReaderFailure(cause)) {
    return cause.reason;
  }
  const text = collectErrorText(cause).toLowerCase();
  if (text.includes("no such table")) {
    return "missing-steps-table";
  }
  if (text.includes("enoent") || text.includes("no such file") || text.includes("unable to open")) {
    return "db-not-found";
  }
  if (
    text.includes("sqlite_busy") ||
    text.includes("sqlite_locked") ||
    text.includes("database is locked") ||
    text.includes("database table is locked")
  ) {
    return "sqlite-busy";
  }
  if (
    text.includes("sqlite_notadb") ||
    text.includes("sqlite_corrupt") ||
    text.includes("not a database") ||
    text.includes("malformed")
  ) {
    return "corrupt-database";
  }
  return "sqlite-read-failed";
}

function decodeCheckpointMetadata(
  rawMetadata: unknown,
  fallbackNow: DateTime.Utc,
): {
  readonly startedAt: DateTime.Utc;
  readonly completedAt: DateTime.Utc;
  readonly beforeTokenCount?: number;
} {
  if (rawMetadata === null || rawMetadata === undefined) {
    return {
      startedAt: fallbackNow,
      completedAt: fallbackNow,
    };
  }
  if (!(rawMetadata instanceof Uint8Array)) {
    throw new AntigravityCompactionReaderFailure({
      reason: "corrupt-step-metadata",
      cause: "steps.metadata is not a Uint8Array",
    });
  }
  const root = fields(rawMetadata);
  const createdMs = timestamp(nested(root, 1));
  const startedMs = timestamp(nested(root, 32)) ?? createdMs;
  const completedMs = timestamp(nested(root, 8)) ?? createdMs;
  const usage = nested(root, 9);
  const uncachedInput = numberAt(usage, 2);
  const cachedInput = numberAt(usage, 5);
  const tokenTotal = uncachedInput + cachedInput;
  const beforeTokenCount =
    Number.isSafeInteger(tokenTotal) && tokenTotal > 0 ? Math.trunc(tokenTotal) : undefined;

  return {
    startedAt: startedMs !== null ? DateTime.makeUnsafe(startedMs) : fallbackNow,
    completedAt: completedMs !== null ? DateTime.makeUnsafe(completedMs) : fallbackNow,
    ...(beforeTokenCount === undefined ? {} : { beforeTokenCount }),
  };
}

interface RawCheckpointRow {
  readonly idx: unknown;
  readonly status: unknown;
  readonly metadata: unknown;
  readonly error_details: unknown;
}

const NON_NULL_ERROR_DETAILS = new Uint8Array(0);

// Inline child-process loop used in Vitest/Node source mode where process.execPath is `node`.
// Compiled Node SEA binaries instead dispatch T3_ANTIGRAVITY_COMPACTION_READER_WORKER=1 in bin.ts.
const compactionReaderChildSource = `
const fs = require("node:fs");
const os = require("node:os");
const path = require("node:path");
const { DatabaseSync } = require("node:sqlite");

const STEP_TYPE_CHECKPOINT = ${STEP_TYPE_CHECKPOINT};
const COMPACTION_PAGE_ROWS = ${COMPACTION_PAGE_ROWS};
const MAX_READ_ATTEMPTS = 4;
const MAX_SNAPSHOT_COPY_RETRIES = 2;
const SQLITE_LOCK_RANGE_START = 0x40000000n;
const SQLITE_LOCK_RANGE_END = 0x400001ffn;
const ROLLBACK_JOURNAL_HEADER_CHECK_BYTES = 28;

function writeReply(reply) {
  try {
    process.stdout.write(JSON.stringify(reply) + "\\n");
  } catch {
    process.exit(0);
  }
}

function encodeSqliteUriPath(filePath) {
  let normalized = filePath.replace(/\\\\/g, "/");
  if (!normalized.startsWith("/")) {
    normalized = "/" + normalized;
  }
  return normalized.replace(/%/g, "%25").replace(/\\?/g, "%3F").replace(/#/g, "%23");
}

function safeStatBigInt(filePath) {
  try {
    return fs.statSync(filePath, { bigint: true });
  } catch {
    return null;
  }
}

function isEnoentError(error) {
  return typeof error === "object" && error !== null && error.code === "ENOENT";
}

function createSqliteBusyError() {
  return Object.assign(new Error("database is locked"), {
    code: "ERR_SQLITE_ERROR",
    errcode: 5,
    errstr: "database is locked",
  });
}

function formatLinuxProcLocksDevIno(stat) {
  const dev = stat.dev;
  const major = ((dev & 0x00000000000fff00n) >> 8n) | ((dev & 0xfffff00000000000n) >> 32n);
  const minor = (dev & 0x00000000000000ffn) | ((dev & 0x00000ffffff00000n) >> 12n);
  return (
    major.toString(16).padStart(2, "0") +
    ":" +
    minor.toString(16).padStart(2, "0") +
    ":" +
    stat.ino.toString(10)
  );
}

let procLocksUnavailable = false;

function hasLinuxSqliteWriteLock(dbStat) {
  if (procLocksUnavailable) {
    return false;
  }
  let locksText;
  try {
    locksText = fs.readFileSync("/proc/locks", "utf8");
  } catch (error) {
    const code = error && error.code;
    if (code === "ENOENT" || code === "ENOTDIR") {
      procLocksUnavailable = true;
    }
    return false;
  }
  const devIno = formatLinuxProcLocksDevIno(dbStat);
  if (!locksText.includes(devIno)) {
    return false;
  }
  for (const rawLine of locksText.split("\\n")) {
    if (!rawLine.includes(devIno)) {
      continue;
    }
    const fields = rawLine.trim().split(/\\s+/);
    if (fields.length < 8 || fields[1] === "->") {
      continue;
    }
    const lockType = fields[1];
    const lockAccess = fields[3];
    const lockDevIno = fields[5];
    if (
      (lockType !== "POSIX" && lockType !== "OFDLCK") ||
      lockAccess !== "WRITE" ||
      lockDevIno !== devIno
    ) {
      continue;
    }
    const startStr = fields[6];
    const endStr = fields[7];
    if (!/^\\d+$/.test(startStr)) {
      continue;
    }
    const start = BigInt(startStr);
    if (start > SQLITE_LOCK_RANGE_END) {
      continue;
    }
    if (endStr === "EOF") {
      return true;
    }
    if (/^\\d+$/.test(endStr) && BigInt(endStr) >= SQLITE_LOCK_RANGE_START) {
      return true;
    }
  }
  return false;
}

function hasActiveRollbackJournal(journalPath) {
  let journalStat;
  try {
    journalStat = fs.statSync(journalPath, { bigint: true });
  } catch (error) {
    if (isEnoentError(error)) {
      return { active: false, stat: null };
    }
    return { active: true, stat: null };
  }
  if (journalStat.size === 0n) {
    return { active: false, stat: journalStat };
  }
  const bytesToRead =
    journalStat.size >= BigInt(ROLLBACK_JOURNAL_HEADER_CHECK_BYTES)
      ? ROLLBACK_JOURNAL_HEADER_CHECK_BYTES
      : Number(journalStat.size);
  const header = Buffer.alloc(bytesToRead);
  let fd;
  try {
    fd = fs.openSync(journalPath, fs.constants.O_RDONLY);
    let totalRead = 0;
    while (totalRead < bytesToRead) {
      const n = fs.readSync(fd, header, totalRead, bytesToRead - totalRead, totalRead);
      if (n === 0) {
        break;
      }
      totalRead += n;
    }
    if (totalRead === 0) {
      return { active: false, stat: journalStat };
    }
    for (let index = 0; index < totalRead; index += 1) {
      if (header[index] !== 0) {
        return { active: true, stat: journalStat };
      }
    }
    return { active: false, stat: journalStat };
  } catch (error) {
    if (isEnoentError(error)) {
      return { active: false, stat: null };
    }
    return { active: true, stat: journalStat };
  } finally {
    if (fd !== undefined) {
      try {
        fs.closeSync(fd);
      } catch {
        // ignore close error on release
      }
    }
  }
}

function statsChanged(before, after) {
  return (
    after === null ||
    after.mtimeNs !== before.mtimeNs ||
    after.size !== before.size ||
    after.ino !== before.ino ||
    after.dev !== before.dev
  );
}

function optionalStatsChanged(before, after) {
  if (before === null && after === null) {
    return false;
  }
  if (before === null || after === null) {
    return true;
  }
  return statsChanged(before, after);
}

function queryRowsFromDatabase(db, afterStepIndex, setBusyTimeout) {
  db.exec(
    setBusyTimeout
      ? "PRAGMA query_only = ON; PRAGMA busy_timeout = 100;"
      : "PRAGMA query_only = ON;",
  );
  const stmt = db.prepare(
    "SELECT idx, status, metadata, error_details FROM steps WHERE step_type = ? AND idx > ? ORDER BY idx ASC LIMIT ?",
  );
  const allRows = [];
  let cursorIdx = afterStepIndex;
  while (true) {
    const rows = stmt.all(STEP_TYPE_CHECKPOINT, cursorIdx, COMPACTION_PAGE_ROWS);
    if (rows.length === 0) {
      break;
    }
    for (const row of rows) {
      const idx = typeof row.idx === "bigint" ? Number(row.idx) : row.idx;
      const status = typeof row.status === "bigint" ? Number(row.status) : row.status;
      const metadataKind =
        row.metadata === null || row.metadata === undefined
          ? "null"
          : row.metadata instanceof Uint8Array
            ? "bytes"
            : "invalid";
      const metadataBase64 =
        row.metadata instanceof Uint8Array
          ? Buffer.from(
              row.metadata.buffer,
              row.metadata.byteOffset,
              row.metadata.byteLength,
            ).toString("base64")
          : null;
      allRows.push({
        idx,
        status,
        metadataKind,
        metadataBase64,
        errorDetailsIsNull: row.error_details === null,
      });
    }
    if (rows.length < COMPACTION_PAGE_ROWS) {
      break;
    }
    const lastRow = rows[rows.length - 1];
    const lastIdx = typeof lastRow.idx === "bigint" ? Number(lastRow.idx) : lastRow.idx;
    if (typeof lastIdx !== "number" || !Number.isSafeInteger(lastIdx) || lastIdx <= cursorIdx) {
      return { kind: "corruptRow" };
    }
    cursorIdx = lastIdx;
  }
  return { kind: "rows", rows: allRows };
}

function readRowsFromImmutableUri(uri, afterStepIndex) {
  let db;
  try {
    db = new DatabaseSync(uri, { readOnly: true, timeout: 100 });
    return queryRowsFromDatabase(db, afterStepIndex, false);
  } finally {
    if (db !== undefined) {
      try {
        db.close();
      } catch {
        // ignore close error on release
      }
    }
  }
}

function ensureSnapshotDirectory(assignedSnapshotDir) {
  const parentDir = path.dirname(assignedSnapshotDir);
  const resolvedTmp = path.resolve(os.tmpdir());
  if (parentDir !== assignedSnapshotDir && path.resolve(parentDir) !== resolvedTmp) {
    let createdParent = false;
    try {
      fs.mkdirSync(parentDir, { mode: 0o700 });
      createdParent = true;
    } catch (error) {
      const code = error && error.code;
      if (code === "EEXIST") {
        const parentStat = fs.lstatSync(parentDir);
        if (!parentStat.isDirectory() || parentStat.isSymbolicLink()) {
          throw new Error("Refusing non-directory snapshot parent: " + parentDir);
        }
      } else if (code === "ENOENT") {
        fs.mkdirSync(parentDir, { recursive: true, mode: 0o700 });
        createdParent = true;
      } else {
        throw error;
      }
    }
    if (createdParent) {
      fs.chmodSync(parentDir, 0o700);
    }
  }

  try {
    fs.mkdirSync(assignedSnapshotDir, { mode: 0o700 });
  } catch (error) {
    const code = error && error.code;
    if (code === "EEXIST") {
      const stat = fs.lstatSync(assignedSnapshotDir);
      if (!stat.isDirectory() || stat.isSymbolicLink()) {
        throw new Error("Refusing non-directory snapshot path: " + assignedSnapshotDir);
      }
    } else {
      throw error;
    }
  }
  fs.chmodSync(assignedSnapshotDir, 0o700);
}

function cleanSnapshotFiles(tmpDb) {
  for (const filePath of [tmpDb, tmpDb + "-wal", tmpDb + "-shm"]) {
    try {
      fs.rmSync(filePath, { force: true });
    } catch {
      // ignore cleanup error between retries
    }
  }
}

function readRowsFromWalSnapshot(dbPath, walPath, afterStepIndex, assignedSnapshotDir) {
  let targetDir;
  if (typeof assignedSnapshotDir === "string" && assignedSnapshotDir.length > 0) {
    ensureSnapshotDirectory(assignedSnapshotDir);
    targetDir = assignedSnapshotDir;
  } else {
    targetDir = fs.mkdtempSync(path.join(os.tmpdir(), "t3-ag-wal-"));
    fs.chmodSync(targetDir, 0o700);
  }

  const tmpDb = path.join(targetDir, "session.db");
  const tmpWal = tmpDb + "-wal";

  try {
    let copyStable = false;
    for (let copyAttempt = 0; copyAttempt <= MAX_SNAPSHOT_COPY_RETRIES; copyAttempt += 1) {
      if (copyAttempt > 0) {
        cleanSnapshotFiles(tmpDb);
      }

      const dbBefore = fs.statSync(dbPath, { bigint: true });
      const walBefore = safeStatBigInt(walPath);
      if (walBefore === null || walBefore.size === 0n) {
        return { kind: "walVanished" };
      }

      fs.copyFileSync(dbPath, tmpDb);
      try {
        fs.copyFileSync(walPath, tmpWal);
      } catch (error) {
        if (isEnoentError(error)) {
          return { kind: "walVanished" };
        }
        throw error;
      }

      fs.chmodSync(tmpDb, 0o600);
      fs.chmodSync(tmpWal, 0o600);

      const dbAfter = safeStatBigInt(dbPath);
      const walAfter = safeStatBigInt(walPath);
      if (walAfter === null || walAfter.size === 0n) {
        return { kind: "walVanished" };
      }
      if (dbAfter === null) {
        fs.statSync(dbPath);
      }

      const dbChanged = statsChanged(dbBefore, dbAfter);
      const walChanged = statsChanged(walBefore, walAfter);
      if (!dbChanged && !walChanged) {
        copyStable = true;
        break;
      }
    }

    if (!copyStable) {
      return { kind: "busy" };
    }

    let db;
    try {
      db = new DatabaseSync(tmpDb, { readOnly: true, timeout: 100 });
      return queryRowsFromDatabase(db, afterStepIndex, true);
    } finally {
      if (db !== undefined) {
        try {
          db.close();
        } catch {
          // ignore close error on release
        }
      }
    }
  } finally {
    try {
      fs.rmSync(targetDir, { recursive: true, force: true });
    } catch {
      // ignore temp cleanup error
    }
  }
}

function readCheckpointRowsNoDirMutation(dbPath, afterStepIndex, snapshotDir) {
  const encodedPath = encodeSqliteUriPath(dbPath);
  const walPath = dbPath + "-wal";
  const journalPath = dbPath + "-journal";

  for (let attempt = 0; attempt < MAX_READ_ATTEMPTS; attempt += 1) {
    const dbStatBefore = fs.statSync(dbPath, { bigint: true });
    const walStat = safeStatBigInt(walPath);

    if (walStat !== null && walStat.size > 0n) {
      const snapshotOutcome = readRowsFromWalSnapshot(dbPath, walPath, afterStepIndex, snapshotDir);
      if (snapshotOutcome.kind === "walVanished") {
        if (attempt + 1 < MAX_READ_ATTEMPTS) {
          continue;
        }
        throw createSqliteBusyError();
      }
      return snapshotOutcome;
    }

    const journalBefore = hasActiveRollbackJournal(journalPath);
    if (journalBefore.active || hasLinuxSqliteWriteLock(dbStatBefore)) {
      throw createSqliteBusyError();
    }

    let outcome;
    let readError = null;
    let hasError = false;
    try {
      outcome = readRowsFromImmutableUri("file://" + encodedPath + "?immutable=1", afterStepIndex);
    } catch (error) {
      readError = error;
      hasError = true;
    }

    const walAfter = safeStatBigInt(walPath);
    const dbStatAfter = safeStatBigInt(dbPath);
    const journalAfter = hasActiveRollbackJournal(journalPath);
    const walAppeared = walAfter !== null && walAfter.size > 0n;
    const dbChanged = statsChanged(dbStatBefore, dbStatAfter);
    const journalChanged = optionalStatsChanged(journalBefore.stat, journalAfter.stat);
    const lockAppeared =
      journalAfter.active || (dbStatAfter !== null && hasLinuxSqliteWriteLock(dbStatAfter));

    if (walAppeared || dbChanged || journalChanged || lockAppeared) {
      if (attempt + 1 < MAX_READ_ATTEMPTS) {
        continue;
      }
      if (lockAppeared) {
        throw createSqliteBusyError();
      }
      if (hasError) {
        throw readError;
      }
      throw createSqliteBusyError();
    }
    if (hasError) {
      throw readError;
    }
    return outcome;
  }

  throw createSqliteBusyError();
}

function handleRequest(request) {
  const { id, dbPath, afterStepIndex, snapshotDir } = request;
  try {
    const outcome = readCheckpointRowsNoDirMutation(dbPath, afterStepIndex, snapshotDir);
    if (outcome.kind === "corruptRow") {
      writeReply({ id, corruptRow: true });
      return;
    }
    if (outcome.kind === "busy") {
      writeReply({ id, busy: true });
      return;
    }
    writeReply({ id, rows: outcome.rows });
  } catch (error) {
    writeReply({
      id,
      error: {
        message: String(error && error.message ? error.message : error),
        code: error && error.code,
        errcode: error && error.errcode,
        errstr: error && error.errstr,
      },
    });
  }
}

process.stdout.on("error", () => {
  process.exit(0);
});
process.stdin.setEncoding("utf8");
let buffer = "";
process.stdin.on("data", (chunk) => {
  buffer += chunk;
  let newlineIndex = buffer.indexOf("\\n");
  while (newlineIndex >= 0) {
    const line = buffer.slice(0, newlineIndex).trim();
    buffer = buffer.slice(newlineIndex + 1);
    if (line.length > 0) {
      let parsed;
      try {
        parsed = JSON.parse(line);
      } catch {
        newlineIndex = buffer.indexOf("\\n");
        continue;
      }
      handleRequest(parsed);
    }
    newlineIndex = buffer.indexOf("\\n");
  }
});
process.stdin.on("end", () => {
  process.exit(0);
});
process.stdin.on("close", () => {
  process.exit(0);
});
process.stdin.resume();
writeReply({ ready: true });
`;

interface RefableStream {
  ref?: () => void;
  unref?: () => void;
}

const WORKER_STARTUP_TIMEOUT_NS = 2_500_000_000n;

const WORKER_SIGKILL_REAP_UNREF_MS = 60;

interface ActiveWorkerRequest {
  readonly requestId: number;
  readonly snapshotDir: string;
  readonly payloadLine: string;
  readonly onReply: (reply: Exclude<CompactionWorkerWireReply, { readonly ready: true }>) => void;
  readonly onFailure: (cause: unknown) => void;
}

interface ReaderWorker {
  readonly child: NodeChildProcess.ChildProcess;
  stdoutBuffer: string;
  activeRequest: ActiveWorkerRequest | null;
  readonly pendingSnapshotDirs: Set<string>;
  terminationUnrefTimer: ReturnType<typeof setTimeout> | null;
  ready: boolean;
  queryDispatched: boolean;
  readonly spawnedAtNs: bigint;
  exited: boolean;
}

const idleWorkers: Array<ReaderWorker> = [];
const bootingWorkers = new Set<ReaderWorker>();
const activeWorkers = new Set<ReaderWorker>();
const terminatingWorkers = new Set<ReaderWorker>();
const terminationDrainWaiters = new Set<() => void>();
const trackedSnapshotDirs = new Set<string>();
const STALE_POOL_SNAPSHOT_DIR_PATTERN = /^t3-ag-wal-pool-([1-9]\d*)-.+$/;
const MAX_STALE_POOL_SWEEP_DEPTH = 2;
const MAX_STALE_POOL_SWEEP_DIRS = 64;
const MAX_STALE_POOL_SWEEP_ROOT_ENTRIES = 16_384;
const MAX_STALE_POOL_SWEEP_ENTRIES = 512;
const MAX_STALE_POOL_SWEEP_BUDGET_MS = 100;
let poolSnapshotRoot: string | null = null;
let nextWorkerRequestId = 1;
let processExitCleanupInstalled = false;
let stalePoolSnapshotSweepStarted = false;

function getErrnoCode(error: unknown): unknown {
  return typeof error === "object" && error !== null
    ? (error as { readonly code?: unknown }).code
    : undefined;
}

function isOwnerOnlyWritable(stat: NodeFS.BigIntStats): boolean {
  return (stat.mode & 0o022n) === 0n;
}

async function canUseProcSelfFdDir(fd: number, fdStat: NodeFS.BigIntStats): Promise<boolean> {
  try {
    const procStat = await NodeFS.promises.stat(`/proc/self/fd/${fd}`, { bigint: true });
    return procStat.isDirectory() && procStat.dev === fdStat.dev && procStat.ino === fdStat.ino;
  } catch {
    return false;
  }
}

interface StalePoolSweepContext {
  readonly currentUid: number;
  readonly currentUidBigInt: bigint;
  readonly oDirectory: number;
  readonly oNoFollow: number;
  readonly customCanUseProcSelfFd?: (
    fd: number,
    fdStat: NodeFS.Stats,
  ) => boolean | Promise<boolean>;
  readonly beforePhase2?: () => void | Promise<void>;
  readonly beforeFinalRmdir?: (dirPath: string) => void | Promise<void>;
  readonly maxDepth: number;
  readonly maxDirs: number;
  readonly maxRootEntries: number;
  readonly maxEntries: number;
  readonly deadlineMs: number;
  readonly nowMs: () => number;
  dirsVisited: number;
  rootEntriesVisited: number;
  entriesVisited: number;
  budgetExhausted: boolean;
  procSelfFdAborted: boolean;
  identityMismatchAborted: boolean;
  scanLimitReached: boolean;
}

interface VerifiedDirPlan {
  readonly name: string;
  readonly logicalPath: string;
  readonly depth: number;
  readonly dev: bigint;
  readonly ino: bigint;
  readonly files: ReadonlyArray<string>;
  readonly subdirs: ReadonlyArray<VerifiedDirPlan>;
  readonly complete: boolean;
}

type PreVerifyTreeResult =
  | { readonly status: "ok"; readonly plan: VerifiedDirPlan }
  | { readonly status: "skip" }
  | { readonly status: "incomplete" }
  | { readonly status: "aborted" };

function isSweepStopped(ctx: StalePoolSweepContext): boolean {
  if (ctx.procSelfFdAborted || ctx.identityMismatchAborted || ctx.budgetExhausted) {
    return true;
  }
  if (ctx.nowMs() >= ctx.deadlineMs) {
    ctx.budgetExhausted = true;
    return true;
  }
  return false;
}

async function verifyProcSelfFdDir(
  handle: NodeFSP.FileHandle,
  fdStat: NodeFS.BigIntStats,
  ctx: StalePoolSweepContext,
): Promise<boolean> {
  if (isSweepStopped(ctx)) {
    return false;
  }
  let ok = false;
  try {
    if (ctx.customCanUseProcSelfFd !== undefined) {
      const numberStat = await handle.stat();
      ok = Boolean(await ctx.customCanUseProcSelfFd(handle.fd, numberStat));
    } else {
      ok = await canUseProcSelfFdDir(handle.fd, fdStat);
    }
  } catch {
    ok = false;
  }
  if (!ok) {
    ctx.procSelfFdAborted = true;
    return false;
  }
  if (isSweepStopped(ctx)) {
    return false;
  }
  return true;
}

function isSafeSingleEntryName(name: string): boolean {
  return (
    name.length > 0 && name !== "." && name !== ".." && !name.includes("/") && !name.includes("\\")
  );
}

/**
 * Read-only `/proc/self/fd`-pinned pre-verification pass (`O_DIRECTORY | O_NOFOLLOW`,
 * owner-UID + `(mode & 0o022) === 0`, streaming `opendir`). Issues ZERO `unlink` or `rmdir`
 * calls and aborts the entire sweep (`procSelfFdAborted = true`) if `canUseProcSelfFd` or
 * opening/reading a verified `/proc/self/fd/<fd>` directory stream fails anywhere in the tree.
 */
async function preVerifyOwnedDirectoryTree(
  parentFd: number,
  entryName: string,
  logicalPath: string,
  depth: number,
  ctx: StalePoolSweepContext,
): Promise<PreVerifyTreeResult> {
  if (!isSafeSingleEntryName(entryName) || depth > ctx.maxDepth) {
    return { status: "skip" };
  }
  if (isSweepStopped(ctx)) {
    return { status: "aborted" };
  }

  const entryProcPath = `/proc/self/fd/${parentFd}/${entryName}`;
  let dirHandle: NodeFSP.FileHandle | null = null;
  try {
    dirHandle = await NodeFS.promises.open(
      entryProcPath,
      NodeFS.constants.O_RDONLY | ctx.oDirectory | ctx.oNoFollow,
    );
    if (isSweepStopped(ctx)) {
      return { status: "aborted" };
    }
    const dirStat = await dirHandle.stat({ bigint: true });
    if (
      !dirStat.isDirectory() ||
      dirStat.uid !== ctx.currentUidBigInt ||
      !isOwnerOnlyWritable(dirStat)
    ) {
      return { status: "skip" };
    }
    if (!(await verifyProcSelfFdDir(dirHandle, dirStat, ctx))) {
      return { status: "aborted" };
    }

    const dirProcPath = `/proc/self/fd/${dirHandle.fd}`;
    const files: Array<string> = [];
    const subdirs: Array<VerifiedDirPlan> = [];
    let complete = true;

    let dirStream: NodeFS.Dir | null = null;
    try {
      if (isSweepStopped(ctx)) {
        return { status: "aborted" };
      }
      if (ctx.entriesVisited >= ctx.maxEntries) {
        ctx.scanLimitReached = true;
        return { status: "incomplete" };
      }
      try {
        dirStream = await NodeFS.promises.opendir(dirProcPath);
      } catch {
        ctx.procSelfFdAborted = true;
        return { status: "aborted" };
      }
      while (true) {
        if (isSweepStopped(ctx)) {
          return { status: "aborted" };
        }
        if (ctx.entriesVisited >= ctx.maxEntries) {
          ctx.scanLimitReached = true;
          return { status: "incomplete" };
        }
        let dirent: NodeFS.Dirent | null;
        try {
          dirent = await dirStream.read();
        } catch {
          ctx.procSelfFdAborted = true;
          return { status: "aborted" };
        }
        if (dirent === null) {
          break;
        }
        ctx.entriesVisited += 1;
        if (isSweepStopped(ctx)) {
          return { status: "aborted" };
        }

        const childName = dirent.name;
        if (!isSafeSingleEntryName(childName)) {
          complete = false;
          continue;
        }

        const childProcPath = `${dirProcPath}/${childName}`;
        let childStat: NodeFS.Stats;
        try {
          childStat = await NodeFS.promises.lstat(childProcPath);
        } catch (error) {
          if (getErrnoCode(error) !== "ENOENT") {
            complete = false;
          }
          continue;
        }
        if (isSweepStopped(ctx)) {
          return { status: "aborted" };
        }

        if (childStat.isSymbolicLink()) {
          // Never follow or unlink symlinks inside a candidate directory.
          complete = false;
          continue;
        }

        if (childStat.isDirectory()) {
          if (depth >= ctx.maxDepth) {
            complete = false;
            continue;
          }
          const childRes = await preVerifyOwnedDirectoryTree(
            dirHandle.fd,
            childName,
            NodePath.join(logicalPath, childName),
            depth + 1,
            ctx,
          );
          if (childRes.status === "aborted") {
            return { status: "aborted" };
          }
          if (childRes.status === "incomplete") {
            return { status: "incomplete" };
          }
          if (childRes.status === "skip") {
            complete = false;
            continue;
          }
          subdirs.push(childRes.plan);
          if (!childRes.plan.complete) {
            complete = false;
          }
          continue;
        }

        if (childStat.isFile()) {
          if (childStat.uid !== ctx.currentUid) {
            complete = false;
            continue;
          }
          files.push(childName);
          continue;
        }

        // Refuse FIFOs, sockets, device nodes, or other non-regular entries.
        complete = false;
      }
    } finally {
      if (dirStream !== null) {
        try {
          await dirStream.close();
        } catch {
          // ignore close failure
        }
      }
    }

    return {
      status: "ok",
      plan: {
        name: entryName,
        logicalPath,
        depth,
        dev: dirStat.dev,
        ino: dirStat.ino,
        files,
        subdirs,
        complete,
      },
    };
  } catch {
    return isSweepStopped(ctx) ? { status: "aborted" } : { status: "skip" };
  } finally {
    if (dirHandle !== null) {
      try {
        await dirHandle.close();
      } catch {
        // ignore close failure
      }
    }
  }
}

/**
 * Phase 2 `/proc/self/fd`-pinned deletion (`O_DIRECTORY | O_NOFOLLOW`, owner-UID, `rmdir`-only).
 * Pins Phase 1 `(dev, ino)` directory identity on reopen (stopping all further deletions on
 * mismatch), re-checks `/proc/self/fd` identity, and runs synchronous `isSweepStopped(ctx)` right
 * before every `unlink`/`rmdir`.
 */
async function deleteVerifiedOwnedDirectoryTree(
  parentHandle: NodeFSP.FileHandle,
  parentStat: NodeFS.BigIntStats,
  plan: VerifiedDirPlan,
  ctx: StalePoolSweepContext,
): Promise<boolean> {
  if (isSweepStopped(ctx)) {
    return false;
  }

  const entryProcPath = `/proc/self/fd/${parentHandle.fd}/${plan.name}`;
  let dirHandle: NodeFSP.FileHandle | null = null;
  try {
    try {
      dirHandle = await NodeFS.promises.open(
        entryProcPath,
        NodeFS.constants.O_RDONLY | ctx.oDirectory | ctx.oNoFollow,
      );
    } catch (error) {
      const code = getErrnoCode(error);
      if (code === "ELOOP" || code === "ENOTDIR") {
        ctx.identityMismatchAborted = true;
      }
      return false;
    }
    if (isSweepStopped(ctx)) {
      return false;
    }
    const dirStat = await dirHandle.stat({ bigint: true });
    if (dirStat.dev !== plan.dev || dirStat.ino !== plan.ino) {
      ctx.identityMismatchAborted = true;
      return false;
    }
    if (
      !dirStat.isDirectory() ||
      dirStat.uid !== ctx.currentUidBigInt ||
      !isOwnerOnlyWritable(dirStat)
    ) {
      return false;
    }
    if (!(await verifyProcSelfFdDir(dirHandle, dirStat, ctx))) {
      return false;
    }

    for (const childPlan of plan.subdirs) {
      if (isSweepStopped(ctx)) {
        return false;
      }
      if (!(await deleteVerifiedOwnedDirectoryTree(dirHandle, dirStat, childPlan, ctx))) {
        return false;
      }
    }

    const dirProcPath = `/proc/self/fd/${dirHandle.fd}`;
    for (const fileName of plan.files) {
      if (isSweepStopped(ctx)) {
        return false;
      }
      const childProcPath = `${dirProcPath}/${fileName}`;
      let childStat: NodeFS.Stats;
      try {
        childStat = await NodeFS.promises.lstat(childProcPath);
      } catch (error) {
        if (getErrnoCode(error) === "ENOENT") {
          continue;
        }
        return false;
      }
      if (isSweepStopped(ctx)) {
        return false;
      }
      if (childStat.isSymbolicLink() || !childStat.isFile() || childStat.uid !== ctx.currentUid) {
        return false;
      }
      if (!(await verifyProcSelfFdDir(dirHandle, dirStat, ctx))) {
        return false;
      }
      if (isSweepStopped(ctx)) {
        return false;
      }
      try {
        await NodeFS.promises.unlink(childProcPath);
      } catch (error) {
        if (getErrnoCode(error) !== "ENOENT") {
          return false;
        }
      }
    }
  } catch {
    return false;
  } finally {
    if (dirHandle !== null) {
      try {
        await dirHandle.close();
      } catch {
        // ignore close failure
      }
    }
  }

  if (isSweepStopped(ctx)) {
    return false;
  }
  if (plan.depth === 0 && ctx.beforeFinalRmdir !== undefined) {
    await ctx.beforeFinalRmdir(plan.logicalPath);
    if (isSweepStopped(ctx)) {
      return false;
    }
  }
  if (!(await verifyProcSelfFdDir(parentHandle, parentStat, ctx))) {
    return false;
  }
  if (isSweepStopped(ctx)) {
    return false;
  }
  try {
    await NodeFS.promises.rmdir(entryProcPath);
    return true;
  } catch {
    // Gracefully ignore ENOTDIR/ENOENT/ENOTEMPTY/ELOOP/EPERM/EACCES on kernel rmdir(2).
    return false;
  }
}

function isPidDeadEsrch(pid: number): boolean {
  if (!Number.isSafeInteger(pid) || pid <= 0 || pid === process.pid) {
    return false;
  }
  try {
    process.kill(pid, 0);
    return false;
  } catch (error) {
    return getErrnoCode(error) === "ESRCH";
  }
}

export async function sweepStaleAntigravityCompactionSnapshotDirs(
  baseDir: string = NodeOS.tmpdir(),
  isPidDead: (pid: number) => boolean = isPidDeadEsrch,
  options?: {
    readonly beforePhase2?: () => void | Promise<void>;
    readonly beforeFinalRmdir?: (dirPath: string) => void | Promise<void>;
    readonly canUseProcSelfFd?: (fd: number, fdStat: NodeFS.Stats) => boolean | Promise<boolean>;
    readonly maxDepth?: number;
    readonly maxDirs?: number;
    readonly maxRootEntries?: number;
    readonly maxEntries?: number;
    readonly budgetMs?: number;
    readonly nowMs?: () => number;
  },
): Promise<ReadonlyArray<string>> {
  const removed: Array<string> = [];
  const oDirectory = NodeFS.constants.O_DIRECTORY;
  const oNoFollow = NodeFS.constants.O_NOFOLLOW;
  const currentUid = typeof process.getuid === "function" ? process.getuid() : null;
  if (typeof oDirectory !== "number" || typeof oNoFollow !== "number" || currentUid === null) {
    return removed;
  }

  const maxDepth = Math.max(0, options?.maxDepth ?? MAX_STALE_POOL_SWEEP_DEPTH);
  const maxDirs = Math.max(0, options?.maxDirs ?? MAX_STALE_POOL_SWEEP_DIRS);
  const maxRootEntries = Math.max(0, options?.maxRootEntries ?? MAX_STALE_POOL_SWEEP_ROOT_ENTRIES);
  const maxEntries = Math.max(0, options?.maxEntries ?? MAX_STALE_POOL_SWEEP_ENTRIES);
  const budgetMs = Math.max(0, options?.budgetMs ?? MAX_STALE_POOL_SWEEP_BUDGET_MS);
  const nowMs = options?.nowMs ?? (() => performance.now());

  if (maxDirs === 0 || maxRootEntries === 0 || maxEntries === 0 || budgetMs === 0) {
    return removed;
  }

  const ctx: StalePoolSweepContext = {
    currentUid,
    currentUidBigInt: BigInt(currentUid),
    oDirectory,
    oNoFollow,
    ...(options?.canUseProcSelfFd !== undefined
      ? { customCanUseProcSelfFd: options.canUseProcSelfFd }
      : {}),
    ...(options?.beforePhase2 !== undefined ? { beforePhase2: options.beforePhase2 } : {}),
    ...(options?.beforeFinalRmdir !== undefined
      ? { beforeFinalRmdir: options.beforeFinalRmdir }
      : {}),
    maxDepth,
    maxDirs,
    maxRootEntries,
    maxEntries,
    deadlineMs: nowMs() + budgetMs,
    nowMs,
    dirsVisited: 0,
    rootEntriesVisited: 0,
    entriesVisited: 0,
    budgetExhausted: false,
    procSelfFdAborted: false,
    identityMismatchAborted: false,
    scanLimitReached: false,
  };

  let tmpHandle: NodeFSP.FileHandle | null = null;
  try {
    if (isSweepStopped(ctx)) {
      return removed;
    }
    tmpHandle = await NodeFS.promises.open(
      baseDir,
      NodeFS.constants.O_RDONLY | oDirectory | oNoFollow,
    );
    if (isSweepStopped(ctx)) {
      return removed;
    }
    const tmpStat = await tmpHandle.stat({ bigint: true });
    if (!tmpStat.isDirectory()) {
      return removed;
    }
    if (!(await verifyProcSelfFdDir(tmpHandle, tmpStat, ctx))) {
      return removed;
    }

    // Phase 1: Streaming read-only discovery + pre-verification across selected stale pools.
    const verifiedPools: Array<VerifiedDirPlan> = [];
    let tmpDirStream: NodeFS.Dir | null = null;
    try {
      if (isSweepStopped(ctx)) {
        return removed;
      }
      try {
        tmpDirStream = await NodeFS.promises.opendir(`/proc/self/fd/${tmpHandle.fd}`);
      } catch {
        ctx.procSelfFdAborted = true;
        return removed;
      }
      while (true) {
        if (
          isSweepStopped(ctx) ||
          ctx.scanLimitReached ||
          ctx.rootEntriesVisited >= ctx.maxRootEntries ||
          ctx.entriesVisited >= ctx.maxEntries ||
          ctx.dirsVisited >= ctx.maxDirs
        ) {
          break;
        }
        let dirent: NodeFS.Dirent | null;
        try {
          dirent = await tmpDirStream.read();
        } catch {
          ctx.procSelfFdAborted = true;
          return removed;
        }
        if (dirent === null) {
          break;
        }
        ctx.rootEntriesVisited += 1;
        if (isSweepStopped(ctx)) {
          break;
        }

        const entry = dirent.name;
        const match = STALE_POOL_SNAPSHOT_DIR_PATTERN.exec(entry);
        if (match === null || !isSafeSingleEntryName(entry)) {
          continue;
        }

        if (ctx.entriesVisited >= ctx.maxEntries) {
          ctx.scanLimitReached = true;
          break;
        }
        ctx.entriesVisited += 1;

        const pid = Number(match[1]);
        if (!Number.isSafeInteger(pid) || pid <= 0 || pid === process.pid) {
          continue;
        }
        if (isSweepStopped(ctx)) {
          break;
        }
        let dead = false;
        try {
          dead = isPidDead(pid);
        } catch {
          dead = false;
        }
        if (!dead) {
          continue;
        }
        if (isSweepStopped(ctx)) {
          break;
        }

        if (ctx.dirsVisited >= ctx.maxDirs) {
          ctx.scanLimitReached = true;
          break;
        }
        ctx.dirsVisited += 1;

        const candidatePath = NodePath.join(baseDir, entry);
        const verifyResult = await preVerifyOwnedDirectoryTree(
          tmpHandle.fd,
          entry,
          candidatePath,
          0,
          ctx,
        );
        if (verifyResult.status === "aborted" || verifyResult.status === "incomplete") {
          break;
        }
        if (verifyResult.status === "ok" && verifyResult.plan.complete) {
          verifiedPools.push(verifyResult.plan);
        }
      }
    } finally {
      if (tmpDirStream !== null) {
        try {
          await tmpDirStream.close();
        } catch {
          // ignore close failure
        }
      }
    }

    if (ctx.procSelfFdAborted || ctx.identityMismatchAborted || isSweepStopped(ctx)) {
      return removed;
    }

    if (ctx.beforePhase2 !== undefined) {
      await ctx.beforePhase2();
      if (isSweepStopped(ctx)) {
        return removed;
      }
    }

    // Phase 2: Delete only fully-pre-verified pools while within budget, Phase 1 (dev, ino)
    // directory identity matches on reopen, and /proc/self/fd identity remains valid. Each
    // unlink/rmdir re-verifies identity and runs a synchronous deadline check immediately
    // before issuing the OS call.
    for (const poolPlan of verifiedPools) {
      if (isSweepStopped(ctx)) {
        break;
      }
      if (await deleteVerifiedOwnedDirectoryTree(tmpHandle, tmpStat, poolPlan, ctx)) {
        removed.push(poolPlan.logicalPath);
      }
      if (isSweepStopped(ctx)) {
        break;
      }
    }
  } catch {
    return removed;
  } finally {
    if (tmpHandle !== null) {
      try {
        await tmpHandle.close();
      } catch {
        // ignore close failure
      }
    }
  }

  return removed;
}

function ensureStalePoolSnapshotSweepStarted(): void {
  if (stalePoolSnapshotSweepStarted) {
    return;
  }
  stalePoolSnapshotSweepStarted = true;
  void sweepStaleAntigravityCompactionSnapshotDirs().catch(() => {
    // Best-effort startup sweep must never reject unhandled.
  });
}

function getPoolSnapshotRoot(): string {
  if (poolSnapshotRoot === null) {
    const nonce = NodeCrypto.randomBytes(8).toString("hex");
    poolSnapshotRoot = NodePath.join(NodeOS.tmpdir(), `t3-ag-wal-pool-${process.pid}-${nonce}`);
  }
  return poolSnapshotRoot;
}

function cleanupSnapshotDir(snapshotDir: string): void {
  trackedSnapshotDirs.delete(snapshotDir);
  try {
    NodeFS.rmSync(snapshotDir, { recursive: true, force: true });
  } catch {
    // ignore cleanup failure
  }
}

function cleanupPoolSnapshotRootIfIdle(): void {
  if (
    poolSnapshotRoot === null ||
    trackedSnapshotDirs.size > 0 ||
    activeWorkers.size > 0 ||
    terminatingWorkers.size > 0
  ) {
    return;
  }
  try {
    NodeFS.rmdirSync(poolSnapshotRoot);
  } catch {
    // ENOENT (never created) or ENOTEMPTY (concurrent request) - ignore
  }
}

function cleanupWorkerSnapshotDirs(worker: ReaderWorker): void {
  if (worker.pendingSnapshotDirs.size > 0) {
    for (const dir of worker.pendingSnapshotDirs) {
      cleanupSnapshotDir(dir);
    }
    worker.pendingSnapshotDirs.clear();
  }
  cleanupPoolSnapshotRootIfIdle();
}

function clearTerminationUnrefTimer(worker: ReaderWorker): void {
  if (worker.terminationUnrefTimer !== null) {
    clearTimeout(worker.terminationUnrefTimer);
    worker.terminationUnrefTimer = null;
  }
}

function isRunningInsideSea(): boolean {
  try {
    return NodeSea.isSea();
  } catch {
    return false;
  }
}

function unrefChild(worker: ReaderWorker): void {
  worker.child.unref();
  (worker.child.stdin as RefableStream | null)?.unref?.();
  (worker.child.stdout as RefableStream | null)?.unref?.();
}

function refChild(worker: ReaderWorker): void {
  worker.child.ref();
  (worker.child.stdin as RefableStream | null)?.ref?.();
  (worker.child.stdout as RefableStream | null)?.ref?.();
}

function notifyTerminationDrainIfEmpty(): void {
  if (terminatingWorkers.size > 0 || terminationDrainWaiters.size === 0) {
    return;
  }
  const waiters = Array.from(terminationDrainWaiters);
  terminationDrainWaiters.clear();
  for (const resolve of waiters) {
    resolve();
  }
}

export function shutdownAntigravityCompactionReaderPool(): void {
  const allWorkers = new Set<ReaderWorker>([
    ...idleWorkers,
    ...bootingWorkers,
    ...activeWorkers,
    ...terminatingWorkers,
  ]);
  idleWorkers.length = 0;
  bootingWorkers.clear();
  activeWorkers.clear();
  terminatingWorkers.clear();
  for (const worker of allWorkers) {
    clearTerminationUnrefTimer(worker);
    worker.activeRequest = null;
    worker.queryDispatched = false;
    unrefChild(worker);
    try {
      worker.child.stdin?.destroy();
    } catch {
      // ignore stream teardown failure
    }
    try {
      worker.child.stdout?.destroy();
    } catch {
      // ignore stream teardown failure
    }
    if (!worker.exited) {
      try {
        worker.child.kill("SIGKILL");
      } catch {
        // ignore cleanup failure on shutdown
      }
    }
    worker.pendingSnapshotDirs.clear();
  }
  for (const dir of Array.from(trackedSnapshotDirs)) {
    trackedSnapshotDirs.delete(dir);
    try {
      NodeFS.rmSync(dir, { recursive: true, force: true, maxRetries: 5, retryDelay: 5 });
    } catch {
      // ignore cleanup failure on shutdown
    }
  }
  if (poolSnapshotRoot !== null) {
    const rootToRemove = poolSnapshotRoot;
    poolSnapshotRoot = null;
    try {
      NodeFS.rmSync(rootToRemove, { recursive: true, force: true, maxRetries: 5, retryDelay: 5 });
    } catch {
      // ignore cleanup failure on shutdown
    }
  }
  notifyTerminationDrainIfEmpty();
}

function ensureProcessExitCleanup(): void {
  ensureStalePoolSnapshotSweepStarted();
  if (processExitCleanupInstalled) {
    return;
  }
  processExitCleanupInstalled = true;
  process.once("exit", () => {
    shutdownAntigravityCompactionReaderPool();
  });
}

export function waitForAntigravityCompactionWorkersDrained(): Effect.Effect<void> {
  return Effect.callback<void>((resume) => {
    if (terminatingWorkers.size === 0) {
      resume(Effect.void);
      return;
    }
    const onDrained = () => {
      resume(Effect.void);
    };
    terminationDrainWaiters.add(onDrained);
    return Effect.sync(() => {
      terminationDrainWaiters.delete(onDrained);
    });
  });
}

export interface AntigravityCompactionWorkerPoolStats {
  readonly maxWorkers: number;
  readonly activeWorkers: number;
  readonly idleWorkers: number;
  readonly terminatingWorkers: number;
  readonly totalWorkers: number;
  readonly workerPids: ReadonlyArray<number>;
  readonly snapshotRoot: string | null;
  readonly activeSnapshotDirs: number;
}

export function getAntigravityCompactionWorkerPoolStats(): AntigravityCompactionWorkerPoolStats {
  const pids: Array<number> = [];
  const seen = new Set<ReaderWorker>();
  for (const worker of [
    ...idleWorkers,
    ...bootingWorkers,
    ...activeWorkers,
    ...terminatingWorkers,
  ]) {
    if (seen.has(worker) || worker.exited) {
      continue;
    }
    seen.add(worker);
    if (typeof worker.child.pid === "number") {
      pids.push(worker.child.pid);
    }
  }
  return {
    maxWorkers: MAX_CONCURRENT_WORKERS,
    activeWorkers: activeWorkers.size,
    idleWorkers: idleWorkers.length,
    terminatingWorkers: terminatingWorkers.size,
    totalWorkers:
      idleWorkers.length + bootingWorkers.size + activeWorkers.size + terminatingWorkers.size,
    workerPids: pids,
    snapshotRoot: poolSnapshotRoot,
    activeSnapshotDirs: trackedSnapshotDirs.size,
  };
}

function totalWorkerCount(): number {
  return idleWorkers.length + bootingWorkers.size + activeWorkers.size + terminatingWorkers.size;
}

function removeIdleWorker(worker: ReaderWorker): void {
  const index = idleWorkers.indexOf(worker);
  if (index >= 0) {
    idleWorkers.splice(index, 1);
  }
}

function terminateTrackedWorker(worker: ReaderWorker): void {
  worker.activeRequest = null;
  worker.queryDispatched = false;
  removeIdleWorker(worker);
  bootingWorkers.delete(worker);
  activeWorkers.delete(worker);
  if (worker.exited) {
    clearTerminationUnrefTimer(worker);
    unrefChild(worker);
    cleanupWorkerSnapshotDirs(worker);
    terminatingWorkers.delete(worker);
    notifyTerminationDrainIfEmpty();
    return;
  }
  if (terminatingWorkers.has(worker)) {
    return;
  }
  terminatingWorkers.add(worker);
  try {
    worker.child.stdin?.destroy();
  } catch {
    // ignore stream teardown failure
  }
  try {
    worker.child.stdout?.destroy();
  } catch {
    // ignore stream teardown failure
  }
  (worker.child.stdin as RefableStream | null)?.unref?.();
  (worker.child.stdout as RefableStream | null)?.unref?.();

  let signaled = false;
  try {
    signaled = worker.child.kill("SIGKILL");
  } catch {
    signaled = false;
  }
  if (
    !signaled &&
    (worker.child.exitCode !== null ||
      worker.child.signalCode !== null ||
      worker.child.pid === undefined)
  ) {
    worker.exited = true;
    clearTerminationUnrefTimer(worker);
    unrefChild(worker);
    cleanupWorkerSnapshotDirs(worker);
    terminatingWorkers.delete(worker);
    notifyTerminationDrainIfEmpty();
    return;
  }

  if (worker.pendingSnapshotDirs.size > 0) {
    // Briefly keep the child handle ref'd so the SIGKILL'd worker finishes exiting (< 20 ms)
    // and onChildClosed removes its snapshotDir race-free before parent exit.
    // The 60 ms unref safety timer keeps parent exit well under 100 ms even if reaping stalls.
    worker.child.ref();
    // @effect-diagnostics-next-line globalTimers:off - Unref'd OS child-reap safety guard outside Effect runtime.
    worker.terminationUnrefTimer = setTimeout(() => {
      worker.terminationUnrefTimer = null;
      unrefChild(worker);
    }, WORKER_SIGKILL_REAP_UNREF_MS);
    worker.terminationUnrefTimer.unref();
  } else {
    unrefChild(worker);
  }
}

function spawnWorker(): ReaderWorker {
  ensureProcessExitCleanup();
  const isSea = isRunningInsideSea();
  const childEnv: NodeJS.ProcessEnv = { ...process.env };
  delete childEnv.NODE_OPTIONS;
  if (isSea) {
    childEnv[ANTIGRAVITY_COMPACTION_READER_WORKER_ENV] = "1";
  } else {
    childEnv.ELECTRON_RUN_AS_NODE = "1";
    delete childEnv[ANTIGRAVITY_COMPACTION_READER_WORKER_ENV];
  }

  const child = NodeChildProcess.spawn(
    process.execPath,
    isSea ? [] : ["-e", compactionReaderChildSource],
    {
      stdio: ["pipe", "pipe", "ignore"],
      windowsHide: true,
      env: childEnv,
    },
  );

  const worker: ReaderWorker = {
    child,
    stdoutBuffer: "",
    activeRequest: null,
    pendingSnapshotDirs: new Set<string>(),
    terminationUnrefTimer: null,
    ready: false,
    queryDispatched: false,
    spawnedAtNs: process.hrtime.bigint(),
    exited: false,
  };

  child.stdin?.on("error", () => {
    // Broken pipe errors during SIGKILL teardown are expected.
  });
  child.stdout?.on("error", () => {
    // Broken pipe errors during SIGKILL teardown are expected.
  });

  if (child.stdout !== null) {
    child.stdout.setEncoding("utf8");
    child.stdout.on("data", (chunk: string) => {
      worker.stdoutBuffer += chunk;
      let newlineIndex = worker.stdoutBuffer.indexOf("\n");
      while (newlineIndex >= 0) {
        const line = worker.stdoutBuffer.slice(0, newlineIndex).trim();
        worker.stdoutBuffer = worker.stdoutBuffer.slice(newlineIndex + 1);
        if (line.length > 0) {
          let parsed: CompactionWorkerWireReply;
          try {
            parsed = JSON.parse(line) as CompactionWorkerWireReply;
          } catch (cause) {
            const pending = worker.activeRequest;
            terminateTrackedWorker(worker);
            pending?.onFailure(cause);
            return;
          }
          if ("ready" in parsed && parsed.ready === true) {
            worker.ready = true;
            bootingWorkers.delete(worker);
            const pending = worker.activeRequest;
            if (pending !== null) {
              dispatchRequestToWorker(worker, pending);
            } else if (!activeWorkers.has(worker)) {
              releaseIdleWorker(worker);
            }
            newlineIndex = worker.stdoutBuffer.indexOf("\n");
            continue;
          }
          const pending = worker.activeRequest;
          if (pending !== null && "id" in parsed && parsed.id === pending.requestId) {
            worker.queryDispatched = false;
            pending.onReply(parsed);
          }
        }
        newlineIndex = worker.stdoutBuffer.indexOf("\n");
      }
    });
  }

  const onChildClosed = (cause: unknown) => {
    worker.exited = true;
    worker.queryDispatched = false;
    clearTerminationUnrefTimer(worker);
    removeIdleWorker(worker);
    bootingWorkers.delete(worker);
    activeWorkers.delete(worker);
    terminatingWorkers.delete(worker);
    cleanupWorkerSnapshotDirs(worker);
    notifyTerminationDrainIfEmpty();
    const pending = worker.activeRequest;
    worker.activeRequest = null;
    pending?.onFailure(cause);
  };

  child.on("exit", (code, signal) => {
    onChildClosed(
      new Error(
        `Antigravity compaction reader child exited (code=${String(code)}, signal=${String(signal)})`,
      ),
    );
  });
  child.on("error", (cause) => {
    onChildClosed(cause);
  });

  unrefChild(worker);
  return worker;
}

function dispatchRequestToWorker(worker: ReaderWorker, request: ActiveWorkerRequest): void {
  if (worker.exited || worker.activeRequest?.requestId !== request.requestId) {
    return;
  }
  refChild(worker);
  try {
    const stdin = worker.child.stdin;
    if (stdin === null || stdin.destroyed) {
      request.onFailure(new Error("Antigravity compaction reader child stdin unavailable"));
      return;
    }
    worker.queryDispatched = true;
    stdin.write(request.payloadLine);
  } catch (cause) {
    request.onFailure(cause);
  }
}

function releaseIdleWorker(worker: ReaderWorker): void {
  worker.activeRequest = null;
  worker.queryDispatched = false;
  bootingWorkers.delete(worker);
  activeWorkers.delete(worker);
  if (worker.exited || worker.child.killed || worker.child.exitCode !== null) {
    return;
  }
  unrefChild(worker);
  if (idleWorkers.length < MAX_IDLE_WORKERS && totalWorkerCount() < MAX_CONCURRENT_WORKERS) {
    idleWorkers.push(worker);
    return;
  }
  terminateTrackedWorker(worker);
}

function parkBootingWorker(worker: ReaderWorker): void {
  worker.activeRequest = null;
  worker.queryDispatched = false;
  activeWorkers.delete(worker);
  if (worker.exited || worker.child.killed || worker.child.exitCode !== null) {
    bootingWorkers.delete(worker);
    return;
  }
  unrefChild(worker);
  if (worker.ready) {
    releaseIdleWorker(worker);
    return;
  }
  if (
    process.hrtime.bigint() - worker.spawnedAtNs <= WORKER_STARTUP_TIMEOUT_NS &&
    totalWorkerCount() < MAX_CONCURRENT_WORKERS
  ) {
    bootingWorkers.add(worker);
    return;
  }
  terminateTrackedWorker(worker);
}

function isWorkerUsable(worker: ReaderWorker): boolean {
  return (
    !worker.exited &&
    !worker.child.killed &&
    worker.child.exitCode === null &&
    worker.child.signalCode === null &&
    worker.child.stdin !== null &&
    !worker.child.stdin.destroyed
  );
}

function acquireWorker(): ReaderWorker | null {
  while (idleWorkers.length > 0) {
    const recycled = idleWorkers.pop()!;
    if (isWorkerUsable(recycled)) {
      activeWorkers.add(recycled);
      return recycled;
    }
  }
  const nowNs = process.hrtime.bigint();
  for (const booting of Array.from(bootingWorkers)) {
    bootingWorkers.delete(booting);
    if (!isWorkerUsable(booting)) {
      continue;
    }
    if (!booting.ready && nowNs - booting.spawnedAtNs > WORKER_STARTUP_TIMEOUT_NS) {
      terminateTrackedWorker(booting);
      continue;
    }
    activeWorkers.add(booting);
    return booting;
  }
  if (totalWorkerCount() >= MAX_CONCURRENT_WORKERS) {
    return null;
  }
  const worker = spawnWorker();
  activeWorkers.add(worker);
  return worker;
}

export function prewarmAntigravityCompactionReader(): void {
  ensureStalePoolSnapshotSweepStarted();
  if (!isRunningInsideSea() || totalWorkerCount() > 0) {
    return;
  }
  try {
    const worker = spawnWorker();
    bootingWorkers.add(worker);
  } catch {
    // Best-effort warmup; reads will lazily spawn and classify any failure.
  }
}

const CompactionWorkerRequestJson = Schema.fromJsonString(
  Schema.Struct({
    id: Schema.Number,
    dbPath: Schema.String,
    afterStepIndex: Schema.Number,
    snapshotDir: Schema.optional(Schema.String),
  }),
);
const encodeCompactionWorkerRequest = Schema.encodeSync(CompactionWorkerRequestJson);

function deserializeWireRows(
  wireRows: ReadonlyArray<SerializedCheckpointRow>,
): ReadonlyArray<RawCheckpointRow> {
  return wireRows.map((row) => ({
    idx: row.idx,
    status: row.status,
    metadata:
      row.metadataKind === "null"
        ? null
        : row.metadataKind === "bytes" && typeof row.metadataBase64 === "string"
          ? Buffer.from(row.metadataBase64, "base64")
          : "corrupt-step-metadata",
    error_details: row.errorDetailsIsNull ? null : NON_NULL_ERROR_DETAILS,
  }));
}

const queryCheckpointRowsOffThread = (
  dbPath: string,
  afterStepIndex: number,
): Effect.Effect<ReadonlyArray<RawCheckpointRow>, AntigravityCompactionReaderFailure> =>
  Effect.callback<ReadonlyArray<RawCheckpointRow>, AntigravityCompactionReaderFailure>((resume) => {
    let worker: ReaderWorker | null;
    try {
      worker = acquireWorker();
    } catch (cause) {
      resume(
        Effect.fail(
          new AntigravityCompactionReaderFailure({
            reason: classifySqliteFailure(cause),
            cause,
          }),
        ),
      );
      return;
    }

    if (worker === null) {
      resume(
        Effect.fail(
          new AntigravityCompactionReaderFailure({
            reason: "pool-saturated",
          }),
        ),
      );
      return;
    }

    const leasedWorker = worker;
    const requestId = nextWorkerRequestId++;
    const snapshotDir = NodePath.join(getPoolSnapshotRoot(), `req-${requestId}`);
    trackedSnapshotDirs.add(snapshotDir);
    leasedWorker.pendingSnapshotDirs.add(snapshotDir);
    let settled = false;

    const failRequest = (cause: unknown) => {
      if (settled) return;
      settled = true;
      if (leasedWorker.activeRequest?.requestId === requestId) {
        leasedWorker.activeRequest = null;
      }
      terminateTrackedWorker(leasedWorker);
      resume(
        Effect.fail(
          new AntigravityCompactionReaderFailure({
            reason: classifySqliteFailure(cause),
            cause,
          }),
        ),
      );
    };

    const payloadLine = `${encodeCompactionWorkerRequest({
      id: requestId,
      dbPath,
      afterStepIndex,
      snapshotDir,
    })}\n`;
    const activeRequest: ActiveWorkerRequest = {
      requestId,
      snapshotDir,
      payloadLine,
      onReply: (reply) => {
        if (settled) return;
        settled = true;
        leasedWorker.activeRequest = null;
        leasedWorker.pendingSnapshotDirs.delete(snapshotDir);
        cleanupSnapshotDir(snapshotDir);
        releaseIdleWorker(leasedWorker);
        cleanupPoolSnapshotRootIfIdle();
        if ("rows" in reply) {
          resume(Effect.succeed(deserializeWireRows(reply.rows)));
          return;
        }
        if ("corruptRow" in reply && reply.corruptRow) {
          resume(
            Effect.fail(
              new AntigravityCompactionReaderFailure({
                reason: "corrupt-step-row",
              }),
            ),
          );
          return;
        }
        if ("busy" in reply && reply.busy) {
          resume(
            Effect.fail(
              new AntigravityCompactionReaderFailure({
                reason: "busy",
              }),
            ),
          );
          return;
        }
        const errCause = "error" in reply ? reply.error : undefined;
        resume(
          Effect.fail(
            new AntigravityCompactionReaderFailure({
              reason: classifySqliteFailure(errCause),
              cause: errCause,
            }),
          ),
        );
      },
      onFailure: failRequest,
    };
    leasedWorker.activeRequest = activeRequest;

    if (leasedWorker.ready) {
      dispatchRequestToWorker(leasedWorker, activeRequest);
    } else {
      refChild(leasedWorker);
    }

    // SIGKILL immediately once a SQLite query was dispatched so stalled sqlite3_step() exits
    // in < 15 ms (and parent cleans up snapshotDir right after child exit); if the child is still
    // completing its one-time ready handshake with no query dispatched yet, release snapshotDir
    // immediately and detach it unref'd into bootingWorkers so cold SEA boot warms cleanly.
    return Effect.sync(() => {
      if (settled) return;
      settled = true;
      if (leasedWorker.activeRequest?.requestId === requestId) {
        leasedWorker.activeRequest = null;
      }
      if (leasedWorker.queryDispatched) {
        terminateTrackedWorker(leasedWorker);
      } else {
        leasedWorker.pendingSnapshotDirs.delete(snapshotDir);
        cleanupSnapshotDir(snapshotDir);
        parkBootingWorker(leasedWorker);
        cleanupPoolSnapshotRootIfIdle();
      }
    });
  });

const readCheckpointRowsFromFile = Effect.fn("AntigravityCompactionReader.readCheckpointRows")(
  function* (dbPath: string, sessionId: string, afterStepIndex: number) {
    const rows = yield* queryCheckpointRowsOffThread(dbPath, afterStepIndex);
    const observationNow = yield* DateTime.now;
    const compactions: Array<AntigravityNativeCompaction> = [];
    let minNonTerminalIdx = Number.POSITIVE_INFINITY;
    let highestTerminalBelowNonTerminal = afterStepIndex;

    for (const row of rows) {
      const idx = typeof row.idx === "bigint" ? Number(row.idx) : row.idx;
      const status = typeof row.status === "bigint" ? Number(row.status) : row.status;
      if (
        typeof idx !== "number" ||
        !Number.isSafeInteger(idx) ||
        idx < 0 ||
        typeof status !== "number" ||
        !Number.isSafeInteger(status)
      ) {
        return yield* new AntigravityCompactionReaderFailure({
          reason: "corrupt-step-row",
        });
      }

      const isTerminalStatus =
        status === STATUS_DONE ||
        status === STATUS_INVALID ||
        status === STATUS_CLEARED ||
        status === STATUS_CANCELED ||
        status === STATUS_ERROR ||
        status === STATUS_INTERRUPTED;

      if (!isTerminalStatus) {
        // Non-terminal (UNSPECIFIED=0, PENDING=1, RUNNING=2, or unknown status):
        // unconditionally hold the watermark strictly below this idx — regardless of
        // whether error_details is null or non-null — so it will be re-inspected once
        // settled into a terminal status.
        if (idx < minNonTerminalIdx) {
          minNonTerminalIdx = idx;
        }
        continue;
      }

      // Strict SQL `error_details IS NULL` semantics: empty non-null blobs
      // (Uint8Array(0), Buffer.alloc(0), "") MUST be rejected as non-null.
      const isCompleted =
        (status === STATUS_DONE || status === STATUS_CLEARED) && row.error_details === null;

      if (idx < minNonTerminalIdx && idx > highestTerminalBelowNonTerminal) {
        highestTerminalBelowNonTerminal = idx;
      }

      if (isCompleted) {
        const decoded = yield* Effect.try({
          try: () => decodeCheckpointMetadata(row.metadata, observationNow),
          catch: (cause) =>
            isReaderFailure(cause)
              ? cause
              : new AntigravityCompactionReaderFailure({
                  reason: "corrupt-step-metadata",
                  cause,
                }),
        });
        compactions.push({
          stepIndex: idx,
          nativeItemId: `${sessionId}:checkpoint:${idx}`,
          startedAt: decoded.startedAt,
          completedAt: decoded.completedAt,
          ...(decoded.beforeTokenCount === undefined
            ? {}
            : { beforeTokenCount: decoded.beforeTokenCount }),
        });
      }
    }

    return {
      state: "ok" as const,
      compactions,
      nextTerminalStepIndex: highestTerminalBelowNonTerminal,
    } satisfies AntigravityCompactionReadResult;
  },
);

export function readAntigravityCompactions(input: {
  readonly profileDirectory: string;
  readonly sessionId: string;
  readonly afterStepIndex: number;
}): Effect.Effect<AntigravityCompactionReadResult> {
  if (!isNativeSessionId(input.sessionId)) {
    return Effect.succeed({
      state: "unknown",
      reason: "invalid-session-uuid",
    });
  }

  const normalizedAfterStepIndex = Number.isSafeInteger(input.afterStepIndex)
    ? input.afterStepIndex
    : -1;
  const dbPath = NodePath.join(
    input.profileDirectory,
    "antigravity-acp",
    "conversations",
    `${input.sessionId}.db`,
  );
  const lockKey = `${input.profileDirectory} ${input.sessionId}`;

  return withSessionLock(
    lockKey,
    Effect.gen(function* () {
      const stat = yield* Effect.tryPromise({
        try: () => NodeFS.promises.lstat(dbPath),
        catch: (cause) => {
          const code =
            typeof cause === "object" && cause !== null && "code" in cause
              ? String((cause as { code?: unknown }).code)
              : "";
          return new AntigravityCompactionReaderFailure({
            reason: code === "ENOENT" ? "db-not-found" : "sqlite-read-failed",
            cause,
          });
        },
      });
      if (!stat.isFile()) {
        return yield* new AntigravityCompactionReaderFailure({
          reason: "invalid-db-path",
        });
      }

      return yield* readCheckpointRowsFromFile(dbPath, input.sessionId, normalizedAfterStepIndex);
    }).pipe(
      Effect.catch((cause) => {
        const reason = classifySqliteFailure(cause);
        return Effect.logWarning("Failed to read Antigravity native compactions", {
          sessionId: input.sessionId,
          reason,
          cause,
        }).pipe(
          Effect.as({
            state: "unknown" as const,
            reason,
          }),
        );
      }),
    ),
  );
}
