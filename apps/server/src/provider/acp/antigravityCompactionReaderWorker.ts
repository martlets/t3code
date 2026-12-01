// @effect-diagnostics nodeBuiltinImport:off -- Runs in an isolated read-only SQLite child process before Effect/server initialization.
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";
import * as NodeSqlite from "node:sqlite";

export const ANTIGRAVITY_COMPACTION_READER_WORKER_ENV = "T3_ANTIGRAVITY_COMPACTION_READER_WORKER";

const STEP_TYPE_CHECKPOINT = 23;
const COMPACTION_PAGE_ROWS = 128;
const MAX_READ_ATTEMPTS = 3;

export interface CompactionWorkerRequest {
  readonly id: number;
  readonly dbPath: string;
  readonly afterStepIndex: number;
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

function isReadOnlyOpenError(error: unknown): boolean {
  if (typeof error !== "object" || error === null) {
    return false;
  }
  const err = error as {
    readonly errcode?: unknown;
    readonly errstr?: unknown;
    readonly message?: unknown;
  };
  if (typeof err.errcode === "number") {
    const base = err.errcode & 0xff;
    if (base === 8 || base === 14) {
      return true;
    }
  }
  const text = `${String(err.errstr ?? "")} ${String(err.message ?? "")}`.toLowerCase();
  return text.includes("readonly") || text.includes("unable to open");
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

function readRowsFromTempWalSnapshot(
  dbPath: string,
  walPath: string,
  afterStepIndex: number,
): QueryRowsOutcome {
  const tmpDir = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t3-ag-wal-"));
  try {
    NodeFS.chmodSync(tmpDir, 0o700);
    const tmpDb = NodePath.join(tmpDir, "session.db");
    NodeFS.copyFileSync(dbPath, tmpDb);
    NodeFS.copyFileSync(walPath, `${tmpDb}-wal`);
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
      NodeFS.rmSync(tmpDir, { recursive: true, force: true });
    } catch {
      // ignore temp cleanup error
    }
  }
}

function readCheckpointRowsNoDirMutation(dbPath: string, afterStepIndex: number): QueryRowsOutcome {
  const encodedPath = encodeSqliteUriPath(dbPath);
  const walPath = `${dbPath}-wal`;
  const shmPath = `${dbPath}-shm`;

  for (let attempt = 0; attempt < MAX_READ_ATTEMPTS; attempt += 1) {
    // Let ENOENT propagate as db-not-found without invoking SQLite.
    const dbStatBefore = NodeFS.statSync(dbPath);
    const walStat = safeStat(walPath);
    const shmStat = safeStat(shmPath);
    const walSize = walStat === null ? -1 : walStat.size;
    const walExists = walStat !== null;
    const shmExists = shmStat !== null;
    const walMode = isWalModeDatabase(dbPath);

    if (!walMode) {
      // Rollback-journal or non-SQLite file: mode=ro never creates -wal/-shm and respects SQLite locks.
      return readRowsFromUri(`file://${encodedPath}?mode=ro`, afterStepIndex, true);
    }

    if (walExists && shmExists) {
      // Case B: live WAL database with both -wal and -shm already present on disk.
      // mode=ro sees all uncheckpointed WAL frames immediately and creates zero new files.
      try {
        return readRowsFromUri(`file://${encodedPath}?mode=ro`, afterStepIndex, true);
      } catch (error) {
        if (isReadOnlyOpenError(error)) {
          if (walSize > 0) {
            return readRowsFromTempWalSnapshot(dbPath, walPath, afterStepIndex);
          }
          return readRowsFromUri(`file://${encodedPath}?immutable=1`, afterStepIndex, false);
        }
        throw error;
      }
    }

    if (walSize > 0 && !shmExists) {
      // Case C: uncheckpointed WAL without -shm. Read from a private 0700 temp copy so SQLite
      // can index the WAL frames without creating -shm in the original database directory.
      try {
        return readRowsFromTempWalSnapshot(dbPath, walPath, afterStepIndex);
      } catch (error) {
        if (
          typeof error === "object" &&
          error !== null &&
          (error as { readonly code?: unknown }).code === "ENOENT" &&
          attempt + 1 < MAX_READ_ATTEMPTS
        ) {
          continue;
        }
        throw error;
      }
    }

    // Case A: cleanly closed WAL-mode DB (no non-empty -wal, no -shm).
    // immutable=1 guarantees SQLite creates zero -wal/-shm files and mutates zero directory state.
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
    const shmAfter = safeStat(shmPath);
    const dbStatAfter = safeStat(dbPath);
    const concurrentWrite =
      (walAfter !== null && walAfter.size > 0) ||
      shmAfter !== null ||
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
): Exclude<CompactionWorkerWireReply, { readonly ready: true }> {
  const { id, dbPath, afterStepIndex } = request;
  try {
    const outcome = readCheckpointRowsNoDirMutation(dbPath, afterStepIndex);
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
