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
  | { readonly kind: "corruptRow" };

type SnapshotReadOutcome = QueryRowsOutcome | { readonly kind: "walVanished" };

interface CompactionWorkerReadHooks {
  readonly onBeforeWalSnapshot?: () => void;
  readonly onBetweenDbAndWalCopy?: () => void;
}

function encodeSqliteUriPath(filePath: string): string {
  let normalized = filePath.replace(/\\/g, "/");
  if (!normalized.startsWith("/")) {
    normalized = `/${normalized}`;
  }
  return normalized.replace(/%/g, "%25").replace(/\?/g, "%3F").replace(/#/g, "%23");
}

function safeStat(filePath: string): NodeFS.Stats | null {
  try {
    return NodeFS.statSync(filePath);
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

function isWalModeDatabase(dbPath: string): boolean {
  let fd: number | undefined;
  try {
    fd = NodeFS.openSync(dbPath, "r");
    const header = Buffer.alloc(20);
    const bytesRead = NodeFS.readSync(fd, header, 0, 20, 0);
    if (bytesRead < 20) {
      return false;
    }
    if (header.subarray(0, 16).toString("ascii") !== "SQLite format 3\0") {
      return false;
    }
    return header[18] === 2 || header[19] === 2;
  } finally {
    if (fd !== undefined) {
      try {
        NodeFS.closeSync(fd);
      } catch {
        // ignore close error
      }
    }
  }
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

function readRowsFromUri(
  uri: string,
  afterStepIndex: number,
  setBusyTimeout: boolean,
): QueryRowsOutcome {
  let db: NodeSqlite.DatabaseSync | undefined;
  try {
    db = new NodeSqlite.DatabaseSync(uri, { readOnly: true, timeout: 100 });
    return queryRowsFromDatabase(db, afterStepIndex, setBusyTimeout);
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
    for (let copyAttempt = 0; copyAttempt <= MAX_SNAPSHOT_COPY_RETRIES; copyAttempt += 1) {
      if (copyAttempt > 0) {
        cleanSnapshotFiles(tmpDb);
      }

      // Let ENOENT on dbPath propagate directly as db-not-found.
      const dbBefore = NodeFS.statSync(dbPath);
      const walBefore = safeStat(walPath);
      if (walBefore === null || walBefore.size === 0) {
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

      const dbAfter = safeStat(dbPath);
      const walAfter = safeStat(walPath);
      if (walAfter === null || walAfter.size === 0) {
        return { kind: "walVanished" };
      }
      if (dbAfter === null) {
        NodeFS.statSync(dbPath);
      }

      const dbChanged =
        dbAfter !== null &&
        (dbAfter.mtimeMs !== dbBefore.mtimeMs || dbAfter.size !== dbBefore.size);
      const walChanged = walAfter.mtimeMs !== walBefore.mtimeMs || walAfter.size !== walBefore.size;
      if (!dbChanged && !walChanged) {
        break;
      }
    }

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

  for (let attempt = 0; attempt < MAX_READ_ATTEMPTS; attempt += 1) {
    // Let ENOENT propagate as db-not-found without invoking SQLite.
    const dbStatBefore = NodeFS.statSync(dbPath);
    const walMode = isWalModeDatabase(dbPath);

    if (!walMode) {
      // Rollback-journal or non-SQLite file: mode=ro never creates -wal/-shm and respects SQLite locks.
      return readRowsFromUri(`file://${encodedPath}?mode=ro`, afterStepIndex, true);
    }

    const walStat = safeStat(walPath);
    if (walStat !== null && walStat.size > 0) {
      // WAL DB with non-empty -wal (whether -shm exists or not):
      // NEVER open the live DB directly with ?mode=ro so we eliminate both mid-read writer-close
      // companion recreation and live -shm byte mutations while keeping 100% WAL visibility.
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
        return readRowsFromUri(`file://${encodedPath}?immutable=1`, afterStepIndex, false);
      }
      return snapshotOutcome;
    }

    // WAL DB with no non-empty -wal (-wal missing or size === 0):
    // ?immutable=1 guarantees SQLite never creates -wal/-shm, never touches -shm bytes,
    // works even in 0500 read-only directories, and runs in < 1 ms.
    let outcome: QueryRowsOutcome | undefined;
    let readError: unknown = null;
    let hasError = false;
    try {
      outcome = readRowsFromUri(`file://${encodedPath}?immutable=1`, afterStepIndex, false);
    } catch (error) {
      readError = error;
      hasError = true;
    }
    const walAfter = safeStat(walPath);
    const dbStatAfter = safeStat(dbPath);
    const concurrentWrite =
      (walAfter !== null && walAfter.size > 0) ||
      (dbStatAfter !== null &&
        (dbStatAfter.mtimeMs !== dbStatBefore.mtimeMs || dbStatAfter.size !== dbStatBefore.size));
    if (concurrentWrite && attempt + 1 < MAX_READ_ATTEMPTS) {
      continue;
    }
    if (hasError) {
      throw readError;
    }
    return outcome!;
  }

  return readRowsFromUri(`file://${encodedPath}?immutable=1`, afterStepIndex, false);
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
