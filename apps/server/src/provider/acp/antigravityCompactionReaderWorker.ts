// @effect-diagnostics nodeBuiltinImport:off -- Runs in an isolated read-only SQLite child process before Effect/server initialization.
import * as NodeSqlite from "node:sqlite";

export const ANTIGRAVITY_COMPACTION_READER_WORKER_ENV = "T3_ANTIGRAVITY_COMPACTION_READER_WORKER";

const STEP_TYPE_CHECKPOINT = 23;
const COMPACTION_PAGE_ROWS = 128;

interface CompactionWorkerRequest {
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

function writeReply(reply: CompactionWorkerWireReply): void {
  try {
    process.stdout.write(`${JSON.stringify(reply)}\n`);
  } catch {
    process.exit(0);
  }
}

function handleRequest(request: CompactionWorkerRequest): void {
  const { id, dbPath, afterStepIndex } = request;
  let db: NodeSqlite.DatabaseSync | undefined;
  try {
    // Strictly read-only without immutable=1 so WAL frames written by the live
    // Antigravity process are always visible to the reader.
    db = new NodeSqlite.DatabaseSync(dbPath, { readOnly: true, timeout: 100 });
    db.exec("PRAGMA query_only = ON; PRAGMA busy_timeout = 100;");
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
        writeReply({ id, corruptRow: true });
        return;
      }
      cursorIdx = lastIdx;
    }
    writeReply({ id, rows: allRows });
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
    writeReply({
      id,
      error: {
        message: String(err && err.message ? err.message : error),
        code: err?.code,
        errcode: err?.errcode,
        errstr: err?.errstr,
      },
    });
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
        handleRequest(parsed);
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
