// @effect-diagnostics-next-line nodeBuiltinImport:off - Direct read-only lstat avoids Effect FileSystem overhead and keeps symlink checks exact.
import * as NodeFSP from "node:fs/promises";
// @effect-diagnostics-next-line nodeBuiltinImport:off - Path join for profile-local conversation DB path without requiring Path service.
import * as NodePath from "node:path";
import * as NodeWorkerThreads from "node:worker_threads";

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

type CompactionWorkerReply =
  | { readonly id: number; readonly rows: ReadonlyArray<RawCheckpointRow> }
  | { readonly id: number; readonly corruptRow: true }
  | { readonly id: number; readonly cancelled: true }
  | {
      readonly id: number;
      readonly error: {
        readonly message: string;
        readonly code?: unknown;
        readonly errcode?: unknown;
        readonly errstr?: unknown;
      };
    };

// Inline worker source also runs in bundles and single-executable builds without module files.
const compactionReaderWorkerSource = `
const { parentPort } = require("node:worker_threads");
const { DatabaseSync } = require("node:sqlite");

const STEP_TYPE_CHECKPOINT = ${STEP_TYPE_CHECKPOINT};
const COMPACTION_PAGE_ROWS = ${COMPACTION_PAGE_ROWS};

parentPort.on("message", ({ id, dbPath, afterStepIndex, cancelFlag }) => {
  const cancel = cancelFlag ? new Int32Array(cancelFlag) : null;
  let db;
  try {
    if (cancel && Atomics.load(cancel, 0) !== 0) {
      parentPort.postMessage({ id, cancelled: true });
      return;
    }
    // Strictly read-only without immutable=1 so WAL frames written by the live
    // Antigravity process are always visible to the reader.
    db = new DatabaseSync(dbPath, { readOnly: true, timeout: 100 });
    db.exec("PRAGMA query_only = ON; PRAGMA busy_timeout = 100;");
    const stmt = db.prepare(
      "SELECT idx, status, metadata, error_details FROM steps WHERE step_type = ? AND idx > ? ORDER BY idx ASC LIMIT ?",
    );
    const allRows = [];
    let cursorIdx = afterStepIndex;
    while (true) {
      if (cancel && Atomics.load(cancel, 0) !== 0) {
        parentPort.postMessage({ id, cancelled: true });
        return;
      }
      const rows = stmt.all(STEP_TYPE_CHECKPOINT, cursorIdx, COMPACTION_PAGE_ROWS);
      if (rows.length === 0) {
        break;
      }
      for (let i = 0; i < rows.length; i += 1) {
        allRows.push(rows[i]);
      }
      if (rows.length < COMPACTION_PAGE_ROWS) {
        break;
      }
      const lastRow = rows[rows.length - 1];
      const lastIdx = typeof lastRow.idx === "bigint" ? Number(lastRow.idx) : lastRow.idx;
      if (typeof lastIdx !== "number" || !Number.isSafeInteger(lastIdx) || lastIdx <= cursorIdx) {
        parentPort.postMessage({ id, corruptRow: true });
        return;
      }
      cursorIdx = lastIdx;
    }
    parentPort.postMessage({ id, rows: allRows });
  } catch (error) {
    parentPort.postMessage({
      id,
      error: {
        message: String(error && error.message ? error.message : error),
        code: error && error.code,
        errcode: error && error.errcode,
        errstr: error && error.errstr,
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
});
`;

const idleWorkers: Array<NodeWorkerThreads.Worker> = [];
const activeWorkers = new Set<NodeWorkerThreads.Worker>();
const terminatingWorkers = new Set<NodeWorkerThreads.Worker>();
const terminationDrainWaiters = new Set<() => void>();
let nextWorkerRequestId = 1;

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
}

export function getAntigravityCompactionWorkerPoolStats(): AntigravityCompactionWorkerPoolStats {
  return {
    maxWorkers: MAX_CONCURRENT_WORKERS,
    activeWorkers: activeWorkers.size,
    idleWorkers: idleWorkers.length,
    terminatingWorkers: terminatingWorkers.size,
    totalWorkers: idleWorkers.length + activeWorkers.size + terminatingWorkers.size,
  };
}

function totalWorkerCount(): number {
  return idleWorkers.length + activeWorkers.size + terminatingWorkers.size;
}

function removeIdleWorker(worker: NodeWorkerThreads.Worker): void {
  const index = idleWorkers.indexOf(worker);
  if (index >= 0) {
    idleWorkers.splice(index, 1);
  }
}

function spawnWorker(): NodeWorkerThreads.Worker {
  const worker = new NodeWorkerThreads.Worker(compactionReaderWorkerSource, { eval: true });
  worker.unref();
  worker.on("exit", () => {
    removeIdleWorker(worker);
    activeWorkers.delete(worker);
    terminatingWorkers.delete(worker);
    notifyTerminationDrainIfEmpty();
  });
  worker.on("error", () => {
    removeIdleWorker(worker);
  });
  return worker;
}

function terminateTrackedWorker(worker: NodeWorkerThreads.Worker): void {
  removeIdleWorker(worker);
  activeWorkers.delete(worker);
  if (terminatingWorkers.has(worker)) {
    worker.unref();
    return;
  }
  terminatingWorkers.add(worker);
  const releaseTerminatingSlot = () => {
    terminatingWorkers.delete(worker);
    notifyTerminationDrainIfEmpty();
  };
  worker.once("exit", releaseTerminatingSlot);
  const termination = worker.terminate();
  // Node 26's worker.terminate() calls ref() internally; immediately unref() after
  // initiating termination so stalled workers never keep the Node event loop alive on exit.
  worker.unref();
  void termination.then(releaseTerminatingSlot, releaseTerminatingSlot);
}

function releaseIdleWorker(worker: NodeWorkerThreads.Worker): void {
  activeWorkers.delete(worker);
  worker.unref();
  if (idleWorkers.length < MAX_IDLE_WORKERS && totalWorkerCount() < MAX_CONCURRENT_WORKERS) {
    idleWorkers.push(worker);
    return;
  }
  terminateTrackedWorker(worker);
}

function acquireWorker(): NodeWorkerThreads.Worker | null {
  if (activeWorkers.size + terminatingWorkers.size >= MAX_CONCURRENT_WORKERS) {
    return null;
  }
  const recycled = idleWorkers.pop();
  if (recycled !== undefined) {
    activeWorkers.add(recycled);
    return recycled;
  }
  if (totalWorkerCount() >= MAX_CONCURRENT_WORKERS) {
    return null;
  }
  const worker = spawnWorker();
  activeWorkers.add(worker);
  return worker;
}

const queryCheckpointRowsOffThread = (
  dbPath: string,
  afterStepIndex: number,
): Effect.Effect<ReadonlyArray<RawCheckpointRow>, AntigravityCompactionReaderFailure> =>
  Effect.callback<ReadonlyArray<RawCheckpointRow>, AntigravityCompactionReaderFailure>((resume) => {
    let worker: NodeWorkerThreads.Worker | null;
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
    const cancelBuffer = new SharedArrayBuffer(4);
    const cancelFlag = new Int32Array(cancelBuffer);
    let settled = false;

    const detachListeners = () => {
      leasedWorker.off("message", onMessage);
      leasedWorker.off("error", onError);
      leasedWorker.off("exit", onExit);
    };

    const onMessage = (reply: CompactionWorkerReply) => {
      if (reply.id !== requestId || settled) {
        return;
      }
      settled = true;
      detachListeners();
      releaseIdleWorker(leasedWorker);
      if ("rows" in reply) {
        resume(Effect.succeed(reply.rows));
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
      if ("cancelled" in reply && reply.cancelled) {
        resume(
          Effect.fail(
            new AntigravityCompactionReaderFailure({
              reason: "read-cancelled",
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
    };

    const onError = (cause: Error) => {
      if (settled) return;
      settled = true;
      detachListeners();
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

    const onExit = (code: number) => {
      if (settled) return;
      settled = true;
      detachListeners();
      removeIdleWorker(leasedWorker);
      activeWorkers.delete(leasedWorker);
      terminatingWorkers.delete(leasedWorker);
      notifyTerminationDrainIfEmpty();
      resume(
        Effect.fail(
          new AntigravityCompactionReaderFailure({
            reason: "sqlite-read-failed",
            cause: new Error(`Antigravity compaction reader worker exited with code ${code}`),
          }),
        ),
      );
    };

    leasedWorker.on("message", onMessage);
    leasedWorker.on("error", onError);
    leasedWorker.on("exit", onExit);
    leasedWorker.ref();

    try {
      const message = {
        id: requestId,
        dbPath,
        afterStepIndex,
        cancelFlag: cancelBuffer,
      };
      // oxlint-disable-next-line unicorn/require-post-message-target-origin -- Node workers do not accept a target origin.
      leasedWorker.postMessage(message);
    } catch (cause) {
      if (!settled) {
        settled = true;
        detachListeners();
        terminateTrackedWorker(leasedWorker);
        resume(
          Effect.fail(
            new AntigravityCompactionReaderFailure({
              reason: classifySqliteFailure(cause),
              cause,
            }),
          ),
        );
      }
    }

    // On fiber interruption/timeout, detach and initiate termination without releasing
    // the pool slot until the worker exits or terminate() settles.
    return Effect.sync(() => {
      if (settled) return;
      settled = true;
      Atomics.store(cancelFlag, 0, 1);
      detachListeners();
      terminateTrackedWorker(leasedWorker);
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
