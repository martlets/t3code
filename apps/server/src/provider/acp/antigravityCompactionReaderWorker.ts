// @effect-diagnostics nodeBuiltinImport:off -- Runs in an isolated read-only SQLite child process before Effect/server initialization.
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";
import * as NodeSqlite from "node:sqlite";

export const ANTIGRAVITY_COMPACTION_READER_WORKER_ENV = "T3_ANTIGRAVITY_COMPACTION_READER_WORKER";

const STEP_TYPE_CHECKPOINT = 23;
const COMPACTION_PAGE_ROWS = 128;
const MAX_READ_ATTEMPTS = 4;
const MAX_SNAPSHOT_COPY_RETRIES = 2;
const SQLITE_LOCK_RANGE_START = 0x40000000n;
const SQLITE_LOCK_RANGE_END = 0x400001ffn;
const ROLLBACK_JOURNAL_HEADER_CHECK_BYTES = 28;

export interface CompactionWorkerRequest {
  readonly id: number;
  readonly dbPath: string;
  readonly afterStepIndex: number;
  readonly snapshotDir?: string;
}

export interface SerializedCheckpointRow {
  readonly idx: unknown;
  readonly status: unknown;
  readonly metadataKind: "null" | "bytes" | "invalid";
  readonly metadataBase64: string | null;
  readonly errorDetailsIsNull: boolean;
}

export type CompactionWorkerWireReply =
  | { readonly ready: true }
  | { readonly id: number; readonly rows: ReadonlyArray<SerializedCheckpointRow> }
  | { readonly id: number; readonly corruptRow: true }
  | { readonly id: number; readonly busy: true }
  | {
      readonly id: number;
      readonly error: {
        readonly message: string;
        readonly code?: unknown;
        readonly errcode?: unknown;
        readonly errstr?: unknown;
      };
    };

type QueryRowsOutcome =
  | { readonly kind: "rows"; readonly rows: ReadonlyArray<SerializedCheckpointRow> }
  | { readonly kind: "corruptRow" }
  | { readonly kind: "busy" };

type SnapshotReadOutcome = QueryRowsOutcome | { readonly kind: "walVanished" };

interface CompactionWorkerReadHooks {
  readonly onBeforeWalSnapshot?: () => void;
  readonly onBetweenDbAndWalCopy?: () => void;
  readonly onBeforeSnapshotOpen?: () => void;
  readonly onBeforeImmutableOpen?: () => void;
}

function encodeSqliteUriPath(filePath: string): string {
  let normalized = filePath.replace(/\\/g, "/");
  if (!normalized.startsWith("/")) {
    normalized = `/${normalized}`;
  }
  return normalized.replace(/%/g, "%25").replace(/\?/g, "%3F").replace(/#/g, "%23");
}

function safeStatBigInt(filePath: string): NodeFS.BigIntStats | null {
  try {
    return NodeFS.statSync(filePath, { bigint: true });
  } catch {
    return null;
  }
}

function isEnoentError(error: unknown): boolean {
  return (
    typeof error === "object" &&
    error !== null &&
    (error as { readonly code?: unknown }).code === "ENOENT"
  );
}

function createSqliteBusyError(): Error & {
  readonly code: string;
  readonly errcode: number;
  readonly errstr: string;
} {
  return Object.assign(new Error("database is locked"), {
    code: "ERR_SQLITE_ERROR",
    errcode: 5,
    errstr: "database is locked",
  });
}

function formatLinuxProcLocksDevIno(stat: NodeFS.BigIntStats): string {
  const dev = stat.dev;
  const major = ((dev & 0x00000000000fff00n) >> 8n) | ((dev & 0xfffff00000000000n) >> 32n);
  const minor = (dev & 0x00000000000000ffn) | ((dev & 0x00000ffffff00000n) >> 12n);
  return `${major.toString(16).padStart(2, "0")}:${minor.toString(16).padStart(2, "0")}:${stat.ino.toString(10)}`;
}

let procLocksUnavailable = false;

function hasLinuxSqliteWriteLock(dbStat: NodeFS.BigIntStats): boolean {
  if (procLocksUnavailable) {
    return false;
  }
  let locksText: string;
  try {
    locksText = NodeFS.readFileSync("/proc/locks", "utf8");
  } catch (error) {
    const code =
      typeof error === "object" && error !== null
        ? (error as { readonly code?: unknown }).code
        : undefined;
    if (code === "ENOENT" || code === "ENOTDIR") {
      procLocksUnavailable = true;
    }
    return false;
  }
  const devIno = formatLinuxProcLocksDevIno(dbStat);
  if (!locksText.includes(devIno)) {
    return false;
  }
  for (const rawLine of locksText.split("\n")) {
    if (!rawLine.includes(devIno)) {
      continue;
    }
    const fields = rawLine.trim().split(/\s+/);
    // Format: "<n>: <type> <mode> <access> <pid> <major:minor:ino> <start> <end>"
    // Blocked waiters have "->" at fields[1]; skip non-held locks.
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
    const startStr = fields[6]!;
    const endStr = fields[7]!;
    if (!/^\d+$/.test(startStr)) {
      continue;
    }
    const start = BigInt(startStr);
    if (start > SQLITE_LOCK_RANGE_END) {
      continue;
    }
    if (endStr === "EOF") {
      return true;
    }
    if (/^\d+$/.test(endStr) && BigInt(endStr) >= SQLITE_LOCK_RANGE_START) {
      return true;
    }
  }
  return false;
}

interface RollbackJournalState {
  readonly active: boolean;
  readonly stat: NodeFS.BigIntStats | null;
}

function hasActiveRollbackJournal(journalPath: string): RollbackJournalState {
  let journalStat: NodeFS.BigIntStats;
  try {
    journalStat = NodeFS.statSync(journalPath, { bigint: true });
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
  let fd: number | undefined;
  try {
    fd = NodeFS.openSync(journalPath, NodeFS.constants.O_RDONLY);
    let totalRead = 0;
    while (totalRead < bytesToRead) {
      const n = NodeFS.readSync(fd, header, totalRead, bytesToRead - totalRead, totalRead);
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
        NodeFS.closeSync(fd);
      } catch {
        // ignore close error on release
      }
    }
  }
}

function statsChanged(before: NodeFS.BigIntStats, after: NodeFS.BigIntStats | null): boolean {
  return (
    after === null ||
    after.mtimeNs !== before.mtimeNs ||
    after.size !== before.size ||
    after.ino !== before.ino ||
    after.dev !== before.dev
  );
}

function optionalStatsChanged(
  before: NodeFS.BigIntStats | null,
  after: NodeFS.BigIntStats | null,
): boolean {
  if (before === null && after === null) {
    return false;
  }
  if (before === null || after === null) {
    return true;
  }
  return statsChanged(before, after);
}

function queryRowsFromDatabase(
  db: NodeSqlite.DatabaseSync,
  afterStepIndex: number,
  setBusyTimeout: boolean,
): QueryRowsOutcome {
  db.exec(
    setBusyTimeout
      ? "PRAGMA query_only = ON; PRAGMA busy_timeout = 100;"
      : "PRAGMA query_only = ON;",
  );
  const stmt = db.prepare(
    "SELECT idx, status, metadata, error_details FROM steps WHERE step_type = ? AND idx > ? ORDER BY idx ASC LIMIT ?",
  );
  const allRows: Array<SerializedCheckpointRow> = [];
  let cursorIdx = afterStepIndex;
  while (true) {
    const rows = stmt.all(STEP_TYPE_CHECKPOINT, cursorIdx, COMPACTION_PAGE_ROWS) as Array<{
      readonly idx: unknown;
      readonly status: unknown;
      readonly metadata: unknown;
      readonly error_details: unknown;
    }>;
    if (rows.length === 0) {
      break;
    }
    for (const row of rows) {
      const idx = typeof row.idx === "bigint" ? Number(row.idx) : row.idx;
      const status = typeof row.status === "bigint" ? Number(row.status) : row.status;
      const metadataKind =
        row.metadata === null || row.metadata === undefined
          ? ("null" as const)
          : row.metadata instanceof Uint8Array
            ? ("bytes" as const)
            : ("invalid" as const);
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
    const lastRow = rows[rows.length - 1]!;
    const lastIdx = typeof lastRow.idx === "bigint" ? Number(lastRow.idx) : lastRow.idx;
    if (typeof lastIdx !== "number" || !Number.isSafeInteger(lastIdx) || lastIdx <= cursorIdx) {
      return { kind: "corruptRow" };
    }
    cursorIdx = lastIdx;
  }
  return { kind: "rows", rows: allRows };
}

function readRowsFromImmutableUri(uri: string, afterStepIndex: number): QueryRowsOutcome {
  let db: NodeSqlite.DatabaseSync | undefined;
  try {
    db = new NodeSqlite.DatabaseSync(uri, { readOnly: true, timeout: 100 });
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

function ensureSnapshotDirectory(assignedSnapshotDir: string): void {
  const parentDir = NodePath.dirname(assignedSnapshotDir);
  const resolvedTmp = NodePath.resolve(NodeOS.tmpdir());
  if (parentDir !== assignedSnapshotDir && NodePath.resolve(parentDir) !== resolvedTmp) {
    let createdParent = false;
    try {
      NodeFS.mkdirSync(parentDir, { mode: 0o700 });
      createdParent = true;
    } catch (error) {
      const code =
        typeof error === "object" && error !== null
          ? (error as { readonly code?: unknown }).code
          : undefined;
      if (code === "EEXIST") {
        const parentStat = NodeFS.lstatSync(parentDir);
        if (!parentStat.isDirectory() || parentStat.isSymbolicLink()) {
          throw new Error(`Refusing non-directory snapshot parent: ${parentDir}`, { cause: error });
        }
      } else if (code === "ENOENT") {
        NodeFS.mkdirSync(parentDir, { recursive: true, mode: 0o700 });
        createdParent = true;
      } else {
        throw error;
      }
    }
    if (createdParent) {
      NodeFS.chmodSync(parentDir, 0o700);
    }
  }

  try {
    NodeFS.mkdirSync(assignedSnapshotDir, { mode: 0o700 });
  } catch (error) {
    const code =
      typeof error === "object" && error !== null
        ? (error as { readonly code?: unknown }).code
        : undefined;
    if (code === "EEXIST") {
      const stat = NodeFS.lstatSync(assignedSnapshotDir);
      if (!stat.isDirectory() || stat.isSymbolicLink()) {
        throw new Error(`Refusing non-directory snapshot path: ${assignedSnapshotDir}`, {
          cause: error,
        });
      }
    } else {
      throw error;
    }
  }
  NodeFS.chmodSync(assignedSnapshotDir, 0o700);
}

function cleanSnapshotFiles(tmpDb: string): void {
  for (const filePath of [tmpDb, `${tmpDb}-wal`, `${tmpDb}-shm`]) {
    try {
      NodeFS.rmSync(filePath, { force: true });
    } catch {
      // ignore cleanup error between retries
    }
  }
}

function readRowsFromWalSnapshot(
  dbPath: string,
  walPath: string,
  afterStepIndex: number,
  assignedSnapshotDir?: string,
  hooks?: CompactionWorkerReadHooks,
): SnapshotReadOutcome {
  let targetDir: string;
  if (typeof assignedSnapshotDir === "string" && assignedSnapshotDir.length > 0) {
    ensureSnapshotDirectory(assignedSnapshotDir);
    targetDir = assignedSnapshotDir;
  } else {
    targetDir = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t3-ag-wal-"));
    NodeFS.chmodSync(targetDir, 0o700);
  }

  const tmpDb = NodePath.join(targetDir, "session.db");
  const tmpWal = `${tmpDb}-wal`;

  try {
    let copyStable = false;
    for (let copyAttempt = 0; copyAttempt <= MAX_SNAPSHOT_COPY_RETRIES; copyAttempt += 1) {
      if (copyAttempt > 0) {
        cleanSnapshotFiles(tmpDb);
      }

      // Let ENOENT on dbPath propagate directly as db-not-found.
      const dbBefore = NodeFS.statSync(dbPath, { bigint: true });
      const walBefore = safeStatBigInt(walPath);
      if (walBefore === null || walBefore.size === 0n) {
        return { kind: "walVanished" };
      }

      NodeFS.copyFileSync(dbPath, tmpDb);
      hooks?.onBetweenDbAndWalCopy?.();
      try {
        NodeFS.copyFileSync(walPath, tmpWal);
      } catch (error) {
        if (isEnoentError(error)) {
          return { kind: "walVanished" };
        }
        throw error;
      }

      NodeFS.chmodSync(tmpDb, 0o600);
      NodeFS.chmodSync(tmpWal, 0o600);

      const dbAfter = safeStatBigInt(dbPath);
      const walAfter = safeStatBigInt(walPath);
      if (walAfter === null || walAfter.size === 0n) {
        return { kind: "walVanished" };
      }
      if (dbAfter === null) {
        NodeFS.statSync(dbPath);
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

    hooks?.onBeforeSnapshotOpen?.();
    let db: NodeSqlite.DatabaseSync | undefined;
    try {
      db = new NodeSqlite.DatabaseSync(tmpDb, { readOnly: true, timeout: 100 });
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
      NodeFS.rmSync(targetDir, { recursive: true, force: true });
    } catch {
      // ignore temp cleanup error
    }
  }
}

function readCheckpointRowsNoDirMutation(
  dbPath: string,
  afterStepIndex: number,
  snapshotDir?: string,
  hooks?: CompactionWorkerReadHooks,
): QueryRowsOutcome {
  const encodedPath = encodeSqliteUriPath(dbPath);
  const walPath = `${dbPath}-wal`;
  const journalPath = `${dbPath}-journal`;

  for (let attempt = 0; attempt < MAX_READ_ATTEMPTS; attempt += 1) {
    // Let ENOENT propagate as db-not-found without invoking SQLite.
    const dbStatBefore = NodeFS.statSync(dbPath, { bigint: true });
    const walStat = safeStatBigInt(walPath);

    if (walStat !== null && walStat.size > 0n) {
      // Non-empty -wal present (whether -shm exists or not):
      // NEVER open the live DB directly via SQLite without ?immutable=1 so we eliminate both
      // mid-read writer-close companion recreation and live -shm byte mutations while keeping
      // 100% WAL visibility via the private 0700 snapshot copy.
      hooks?.onBeforeWalSnapshot?.();
      const snapshotOutcome = readRowsFromWalSnapshot(
        dbPath,
        walPath,
        afterStepIndex,
        snapshotDir,
        hooks,
      );
      if (snapshotOutcome.kind === "walVanished") {
        if (attempt + 1 < MAX_READ_ATTEMPTS) {
          continue;
        }
        throw createSqliteBusyError();
      }
      return snapshotOutcome;
    }

    // No non-empty -wal: check active rollback-journal header (SQLite hasHotJournal() semantics so
    // idle PERSIST zeroed headers are not busy) and Linux /proc/locks instead of live ?mode=ro.
    const journalBefore = hasActiveRollbackJournal(journalPath);
    if (journalBefore.active || hasLinuxSqliteWriteLock(dbStatBefore)) {
      throw createSqliteBusyError();
    }

    // Open strictly with ?immutable=1 so SQLite NEVER creates -wal/-shm, NEVER touches -shm bytes,
    // works even in 0500 read-only directories, and remains safe even if the DB switches from
    // rollback-journal mode to WAL mode at the exact nanosecond before DatabaseSync().
    hooks?.onBeforeImmutableOpen?.();
    let outcome: QueryRowsOutcome | undefined;
    let readError: unknown = null;
    let hasError = false;
    try {
      outcome = readRowsFromImmutableUri(`file://${encodedPath}?immutable=1`, afterStepIndex);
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
    return outcome!;
  }

  throw createSqliteBusyError();
}

export function executeCompactionWorkerRequest(
  request: CompactionWorkerRequest,
  hooks?: CompactionWorkerReadHooks,
): Exclude<CompactionWorkerWireReply, { readonly ready: true }> {
  const { id, dbPath, afterStepIndex, snapshotDir } = request;
  try {
    const outcome = readCheckpointRowsNoDirMutation(dbPath, afterStepIndex, snapshotDir, hooks);
    if (outcome.kind === "corruptRow") {
      return { id, corruptRow: true };
    }
    if (outcome.kind === "busy") {
      return { id, busy: true };
    }
    return { id, rows: outcome.rows };
  } catch (error) {
    const err =
      typeof error === "object" && error !== null
        ? (error as {
            readonly message?: unknown;
            readonly code?: unknown;
            readonly errcode?: unknown;
            readonly errstr?: unknown;
          })
        : null;
    return {
      id,
      error: {
        message: String(err && err.message ? err.message : error),
        code: err?.code,
        errcode: err?.errcode,
        errstr: err?.errstr,
      },
    };
  }
}

function writeReply(reply: CompactionWorkerWireReply): void {
  try {
    process.stdout.write(`${JSON.stringify(reply)}\n`);
  } catch {
    process.exit(0);
  }
}

export function runAntigravityCompactionReaderWorkerLoop(): void {
  process.stdout.on("error", () => {
    process.exit(0);
  });
  process.stdin.setEncoding("utf8");
  let buffer = "";
  process.stdin.on("data", (chunk: string) => {
    buffer += chunk;
    let newlineIndex = buffer.indexOf("\n");
    while (newlineIndex >= 0) {
      const line = buffer.slice(0, newlineIndex).trim();
      buffer = buffer.slice(newlineIndex + 1);
      if (line.length > 0) {
        let parsed: CompactionWorkerRequest;
        try {
          parsed = JSON.parse(line) as CompactionWorkerRequest;
        } catch {
          newlineIndex = buffer.indexOf("\n");
          continue;
        }
        writeReply(executeCompactionWorkerRequest(parsed));
      }
      newlineIndex = buffer.indexOf("\n");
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
}
