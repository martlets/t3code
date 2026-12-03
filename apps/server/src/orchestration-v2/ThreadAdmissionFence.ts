import type {
  OrchestrationV2DomainEvent,
  OrchestrationV2SetThreadAdmissionFenceInput,
  OrchestrationV2ThreadAdmissionFence,
  OrchestrationV2ThreadAdmissionFenceReadback,
  ThreadId,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import type * as SqlClient from "effect/sql/SqlClient";

import type { PendingOrchestrationEffectV2 } from "./EffectOutbox.ts";

// One row per fenced root. A fence blocks only its own thread, so a damaged or fenced
// record for one seat never blocks another seat's starts.
const FENCES_TABLE = "orchestration_v2_thread_fences";

const TERMINAL_RUN_STATUSES = ["completed", "failed", "cancelled", "interrupted", "rolled_back"];

type FenceRow = {
  readonly thread_id: string;
  readonly seat: string;
  readonly generation: number;
  readonly fence_id: string;
  readonly state: "drain_only" | "retired";
  readonly created_at: string;
  readonly updated_at: string;
};

export class ThreadAdmissionFencedError extends Schema.TaggedError<ThreadAdmissionFencedError>()(
  "ThreadAdmissionFencedError",
  {
    threadId: Schema.String,
    state: Schema.String,
  },
) {}

export class ThreadAdmissionFenceRefusedError extends Schema.TaggedError<ThreadAdmissionFenceRefusedError>()(
  "ThreadAdmissionFenceRefusedError",
  {
    threadId: Schema.String,
    reason: Schema.Literals(["thread-missing", "conflict", "retired", "unsettled"]),
  },
) {}

const hasFencesTable = (sql: SqlClient.SqlClient) =>
  sql<{ readonly present: number }>`
    SELECT 1 AS present
    FROM sqlite_master
    WHERE type = 'table' AND name = ${FENCES_TABLE}
    LIMIT 1
  `.pipe(Effect.map((rows) => rows.length > 0));

const ensureFencesTable = (sql: SqlClient.SqlClient) => sql`
  CREATE TABLE IF NOT EXISTS orchestration_v2_thread_fences (
    thread_id TEXT PRIMARY KEY,
    seat TEXT NOT NULL,
    generation INTEGER NOT NULL,
    fence_id TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('drain_only', 'retired')),
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
  )
`;

const readFenceRow = Effect.fnUntraced(function* (sql: SqlClient.SqlClient, threadId: string) {
  if (!(yield* hasFencesTable(sql))) return undefined;
  const rows = yield* sql<FenceRow>`
    SELECT thread_id, seat, generation, fence_id, state, created_at, updated_at
    FROM orchestration_v2_thread_fences
    WHERE thread_id = ${threadId}
    LIMIT 1
  `;
  return rows[0];
});

const toFence = (row: FenceRow): OrchestrationV2ThreadAdmissionFence =>
  ({
    threadId: row.thread_id,
    seat: row.seat,
    generation: row.generation,
    fenceId: row.fence_id,
    state: row.state,
    createdAt: row.created_at,
    updatedAt: row.updated_at,
  }) as OrchestrationV2ThreadAdmissionFence;

// Called inside T3's SQLite writer transaction, before it can publish any start. The targets are
// guardSupervisorStarts' (new runs, provider turn starts and restarts, queue controls) plus
// steers, which add input to a running turn. Other threads, including running delegated
// children of a fenced root, are untouched.
export const guardThreadAdmissionFences = Effect.fn("ThreadAdmissionFence.guardStarts")(function* (
  sql: SqlClient.SqlClient,
  events: ReadonlyArray<OrchestrationV2DomainEvent>,
  effects: ReadonlyArray<PendingOrchestrationEffectV2>,
  queueControlThreadId?: ThreadId,
) {
  const targets = new Set<string>();
  for (const event of events) {
    if (event.type === "run.created") targets.add(event.threadId);
  }
  for (const effect of effects) {
    if (
      effect.request.type === "provider-turn.start" ||
      effect.request.type === "provider-turn.restart" ||
      effect.request.type === "provider-turn.steer"
    ) {
      targets.add(effect.threadId);
    }
  }
  if (queueControlThreadId !== undefined) targets.add(queueControlThreadId);
  if (targets.size === 0) return;
  if (!(yield* hasFencesTable(sql))) return;

  const rows = yield* sql<{ readonly thread_id: string; readonly state: string }>`
    SELECT thread_id, state
    FROM orchestration_v2_thread_fences
    WHERE ${sql.in("thread_id", Array.from(targets))}
    LIMIT 1
  `;
  const fenced = rows[0];
  if (fenced === undefined) return;
  yield* Effect.logWarning("Thread admission fence refused a start", {
    threadId: fenced.thread_id,
    state: fenced.state,
  });
  return yield* new ThreadAdmissionFencedError({
    threadId: fenced.thread_id,
    state: fenced.state,
  });
});

// The caller runs this in a write transaction, so the readback is ordered against every start.
export const readThreadAdmissionFence = Effect.fn("ThreadAdmissionFence.read")(function* (
  sql: SqlClient.SqlClient,
  threadId: ThreadId,
) {
  const row = yield* readFenceRow(sql, threadId);
  const runs = yield* sql<{ readonly count: number }>`
    SELECT COUNT(*) AS count
    FROM orchestration_v2_projection_runs
    WHERE thread_id = ${threadId}
      AND (completed_at IS NULL OR NOT (${sql.in("status", TERMINAL_RUN_STATUSES)}))
  `;
  const requests = yield* sql<{ readonly count: number }>`
    SELECT COUNT(*) AS count
    FROM orchestration_v2_projection_runtime_requests
    WHERE thread_id = ${threadId}
      AND status = 'pending'
  `;
  return {
    threadId,
    fence: row === undefined ? null : toFence(row),
    activeRunCount: runs[0]?.count ?? 0,
    pendingRequestCount: requests[0]?.count ?? 0,
  } satisfies OrchestrationV2ThreadAdmissionFenceReadback;
});

// drain_only -> retired is the only state change. One fence id owns a thread until it is
// cleared, which only a drain_only fence allows. Replays with the same id and state succeed,
// and clearing a thread with no fence is a no-op. With requireSettled, a new fence is refused
// while the thread has a running or queued run or a pending request, checked in this transaction.
export const setThreadAdmissionFence = Effect.fn("ThreadAdmissionFence.set")(function* (
  sql: SqlClient.SqlClient,
  input: OrchestrationV2SetThreadAdmissionFenceInput,
) {
  const refuse = (reason: ThreadAdmissionFenceRefusedError["reason"]) =>
    new ThreadAdmissionFenceRefusedError({ threadId: input.threadId, reason });
  const threads = yield* sql<{ readonly deleted_at: string | null }>`
    SELECT deleted_at
    FROM orchestration_v2_projection_threads
    WHERE thread_id = ${input.threadId}
    LIMIT 1
  `;
  if (threads[0] === undefined || threads[0].deleted_at !== null) {
    return yield* refuse("thread-missing");
  }

  const existing = yield* readFenceRow(sql, input.threadId);
  const now = DateTime.formatIso(yield* DateTime.now);
  const sameOwner =
    existing !== undefined &&
    existing.fence_id === input.fenceId &&
    existing.seat === input.seat &&
    existing.generation === input.generation;

  if (input.state === "cleared") {
    if (existing === undefined) return yield* readThreadAdmissionFence(sql, input.threadId);
    if (!sameOwner) return yield* refuse("conflict");
    if (existing.state === "retired") return yield* refuse("retired");
    yield* sql`DELETE FROM orchestration_v2_thread_fences WHERE thread_id = ${input.threadId}`;
  } else if (existing === undefined) {
    if (input.requireSettled === true) {
      const current = yield* readThreadAdmissionFence(sql, input.threadId);
      if (current.activeRunCount > 0 || current.pendingRequestCount > 0) {
        return yield* refuse("unsettled");
      }
    }
    yield* ensureFencesTable(sql);
    yield* sql`
      INSERT INTO orchestration_v2_thread_fences (
        thread_id, seat, generation, fence_id, state, created_at, updated_at
      )
      VALUES (
        ${input.threadId}, ${input.seat}, ${input.generation}, ${input.fenceId},
        ${input.state}, ${now}, ${now}
      )
    `;
  } else if (!sameOwner) {
    return yield* refuse("conflict");
  } else if (existing.state === "retired" && input.state === "drain_only") {
    return yield* refuse("retired");
  } else if (existing.state !== input.state) {
    yield* sql`
      UPDATE orchestration_v2_thread_fences
      SET state = ${input.state}, updated_at = ${now}
      WHERE thread_id = ${input.threadId}
    `;
  }
  yield* Effect.logInfo("Thread admission fence updated", {
    threadId: input.threadId,
    seat: input.seat,
    generation: input.generation,
    state: input.state,
  });
  return yield* readThreadAdmissionFence(sql, input.threadId);
});
