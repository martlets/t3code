// @effect-diagnostics-next-line nodeBuiltinImport:off - Direct read-only lstat avoids Effect FileSystem overhead and keeps symlink checks exact.
import * as NodeFSP from "node:fs/promises";
// @effect-diagnostics-next-line nodeBuiltinImport:off - Path join for profile-local conversation DB path without requiring Path service.
import * as NodePath from "node:path";
import * as NodeSqlite from "node:sqlite";

import * as Data from "effect/Data";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import * as Semaphore from "effect/Semaphore";

import { fields, nested, numberAt, timestamp } from "../Drivers/antigravityProtobuf.ts";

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

const yieldToEventLoop: Effect.Effect<void> = Effect.callback<void>((resume) => {
  const handle = setImmediate(() => {
    resume(Effect.void);
  });
  return Effect.sync(() => {
    clearImmediate(handle);
  });
});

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

const readCheckpointRowsFromFile = Effect.fn("AntigravityCompactionReader.readCheckpointRows")(
  function* (dbPath: string, sessionId: string, afterStepIndex: number) {
    return yield* Effect.acquireUseRelease(
      Effect.try({
        try: () => {
          // Strictly read-only without `immutable=1` so WAL frames written by the live
          // Antigravity process are always visible to the reader.
          const db = new NodeSqlite.DatabaseSync(dbPath, { readOnly: true, timeout: 100 });
          try {
            db.exec("PRAGMA query_only = ON; PRAGMA busy_timeout = 100;");
            return db;
          } catch (error) {
            try {
              db.close();
            } catch {
              // ignore close error on failed init
            }
            throw error;
          }
        },
        catch: (cause) =>
          isReaderFailure(cause)
            ? cause
            : new AntigravityCompactionReaderFailure({
                reason: classifySqliteFailure(cause),
                cause,
              }),
      }),
      (db) =>
        Effect.gen(function* () {
          const stmt = yield* Effect.try({
            try: () =>
              db.prepare(
                `SELECT idx, status, metadata, error_details
                 FROM steps
                 WHERE step_type = ? AND idx > ?
                 ORDER BY idx ASC
                 LIMIT ?`,
              ),
            catch: (cause) =>
              new AntigravityCompactionReaderFailure({
                reason: classifySqliteFailure(cause),
                cause,
              }),
          });

          const observationNow = yield* DateTime.now;
          const compactions: Array<AntigravityNativeCompaction> = [];
          let minNonTerminalIdx = Number.POSITIVE_INFINITY;
          let highestTerminalBelowNonTerminal = afterStepIndex;
          let cursorIdx = afterStepIndex;

          while (true) {
            const rows = yield* Effect.try({
              try: () =>
                stmt.all(
                  STEP_TYPE_CHECKPOINT,
                  cursorIdx,
                  COMPACTION_PAGE_ROWS,
                ) as unknown as ReadonlyArray<RawCheckpointRow>,
              catch: (cause) =>
                new AntigravityCompactionReaderFailure({
                  reason: classifySqliteFailure(cause),
                  cause,
                }),
            });

            if (rows.length === 0) {
              break;
            }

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

            if (rows.length < COMPACTION_PAGE_ROWS) {
              break;
            }
            const lastRow = rows[rows.length - 1]!;
            const lastIdx = typeof lastRow.idx === "bigint" ? Number(lastRow.idx) : lastRow.idx;
            if (
              typeof lastIdx !== "number" ||
              !Number.isSafeInteger(lastIdx) ||
              lastIdx <= cursorIdx
            ) {
              return yield* new AntigravityCompactionReaderFailure({ reason: "corrupt-step-row" });
            }
            cursorIdx = lastIdx;
            yield* yieldToEventLoop;
          }

          return {
            state: "ok" as const,
            compactions,
            nextTerminalStepIndex: highestTerminalBelowNonTerminal,
          } satisfies AntigravityCompactionReadResult;
        }),
      (db) =>
        Effect.sync(() => {
          try {
            db.close();
          } catch {
            // ignore close error on release
          }
        }),
    );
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
        try: () => NodeFSP.lstat(dbPath),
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
