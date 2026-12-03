import type {
  OrchestrationV2DomainEvent,
  OrchestrationV2SetThreadAdmissionFenceInput,
  OrchestrationV2ThreadAdmissionFence,
  OrchestrationV2ThreadAdmissionFenceReadback,
  RunId,
  ThreadId,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import type * as SqlClient from "effect/sql/SqlClient";
import type * as SqlError from "effect/sql/SqlError";

import type { PendingOrchestrationEffectV2 } from "./EffectOutbox.ts";

// One row per fenced root. A fence blocks only its own thread, so a damaged or fenced
// record for one seat never blocks another seat's starts.
const FENCES_TABLE = "orchestration_v2_thread_fences";

const TERMINAL_RUN_STATUSES = ["completed", "failed", "cancelled", "interrupted", "rolled_back"];
const TERMINAL_TASK_STATUSES = ["completed", "failed", "cancelled", "interrupted"];

// Provider work a fence holds in the outbox instead of failing: it stays pending until the fence
// clears. Interrupts, responses, rollbacks, checkpoints and cleanup are not held, so Stop and
// completion bookkeeping keep running on a fenced thread.
export const FENCE_HELD_EFFECT_TYPES = [
  "provider-turn.start",
  "provider-turn.restart",
  "provider-turn.steer",
  "provider-runtime.continue",
] as const satisfies ReadonlyArray<PendingOrchestrationEffectV2["request"]["type"]>;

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
    reason: Schema.Literals([
      "thread-missing",
      "conflict",
      "retired",
      "unsettled",
      "cleared",
      "in-flight",
    ]),
  },
) {}

// A linked launch whose parent run ended or was stopped before its reservation was written. It
// was never sent, so nothing is owed for it.
export class LinkedDelegationParentStoppedError extends Schema.TaggedError<LinkedDelegationParentStoppedError>()(
  "LinkedDelegationParentStoppedError",
  {
    threadId: Schema.String,
    runId: Schema.String,
  },
) {}

// A retry whose command already has an unresolved reservation under another parent run, link
// generation, namespace or launch key. The saved reservation stays owed and is resolved through
// its own link; the retry sends nothing.
export class LinkedDelegationPendingError extends Schema.TaggedError<LinkedDelegationPendingError>()(
  "LinkedDelegationPendingError",
  {
    commandId: Schema.String,
    parentThreadId: Schema.String,
    parentRunId: Schema.String,
    environmentId: Schema.String,
    linkGeneration: Schema.String,
    requestNamespace: Schema.String,
    launchJson: Schema.String,
  },
) {}

const RESERVATIONS_TABLE = "orchestration_v2_linked_delegation_reservations";

const hasTable = (sql: SqlClient.SqlClient, name: string) =>
  sql<{ readonly present: number }>`
    SELECT 1 AS present
    FROM sqlite_master
    WHERE type = 'table' AND name = ${name}
    LIMIT 1
  `.pipe(Effect.map((rows) => rows.length > 0));

const hasFencesTable = (sql: SqlClient.SqlClient) => hasTable(sql, FENCES_TABLE);

// Created at outbox startup, since its claim reads the fences. A clear row refuses a delayed set
// of that fence id, even after a restart. A reservation row marks a linked launch the parent owes
// until a task here owns its thread there, or that thread is stopped, or the launch is withdrawn
// there. Older builds ignore all three, so none needs a migration.
export const ensureThreadAdmissionFenceTables = (sql: SqlClient.SqlClient) =>
  Effect.all(
    [
      sql`
        CREATE TABLE IF NOT EXISTS orchestration_v2_thread_fences (
          thread_id TEXT PRIMARY KEY,
          seat TEXT NOT NULL,
          generation INTEGER NOT NULL,
          fence_id TEXT NOT NULL,
          state TEXT NOT NULL CHECK (state IN ('drain_only', 'retired')),
          created_at TEXT NOT NULL,
          updated_at TEXT NOT NULL
        )
      `,
      sql`
        CREATE TABLE IF NOT EXISTS orchestration_v2_thread_fence_clears (
          thread_id TEXT NOT NULL,
          fence_id TEXT NOT NULL,
          seat TEXT NOT NULL,
          generation INTEGER NOT NULL,
          cleared_at TEXT NOT NULL,
          PRIMARY KEY (thread_id, fence_id)
        )
      `,
      sql`
        CREATE TABLE IF NOT EXISTS orchestration_v2_linked_delegation_reservations (
          command_id TEXT PRIMARY KEY,
          parent_thread_id TEXT NOT NULL,
          parent_run_id TEXT NOT NULL,
          environment_id TEXT NOT NULL,
          link_generation TEXT NOT NULL,
          request_namespace TEXT NOT NULL,
          launch_json TEXT NOT NULL,
          created_at TEXT NOT NULL,
          launched_thread_id TEXT
        )
      `,
      sql`
        CREATE INDEX IF NOT EXISTS orchestration_v2_linked_delegation_reservations_parent
        ON orchestration_v2_linked_delegation_reservations (parent_thread_id)
      `,
    ],
    { discard: true },
  ).pipe(Effect.andThen(ensureLaunchedThreadColumn(sql)));

// A table an earlier build of this change created has no launched thread column.
const ensureLaunchedThreadColumn = (sql: SqlClient.SqlClient) =>
  sql<{ readonly present: number }>`
    SELECT 1 AS present
    FROM pragma_table_info('orchestration_v2_linked_delegation_reservations')
    WHERE name = 'launched_thread_id'
  `.pipe(
    Effect.flatMap((rows) =>
      rows.length > 0
        ? Effect.void
        : sql`
            ALTER TABLE orchestration_v2_linked_delegation_reservations
            ADD COLUMN launched_thread_id TEXT
          `.pipe(Effect.asVoid),
    ),
  );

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

// The fence a thread carries, read in the caller's transaction, or undefined.
export const readThreadAdmissionFenceState = Effect.fn("ThreadAdmissionFence.readState")(function* (
  sql: SqlClient.SqlClient,
  threadId: string,
) {
  return (yield* readFenceRow(sql, threadId))?.state;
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

const refuseStart = Effect.fn("ThreadAdmissionFence.refuseStart")(function* (
  threadId: string,
  state: string,
) {
  yield* Effect.logWarning("Thread admission fence refused a start", { threadId, state });
  return yield* new ThreadAdmissionFencedError({ threadId, state });
});

// Tasks it owes, and linked delegations reserved but not yet recorded or stopped there.
const countOutstandingTasks = Effect.fnUntraced(function* (
  sql: SqlClient.SqlClient,
  threadId: string,
) {
  const tasks = yield* sql<{ readonly count: number }>`
    SELECT COUNT(*) AS count
    FROM orchestration_v2_projection_subagents
    WHERE thread_id = ${threadId}
      AND origin = 'app_owned'
      AND (
        NOT (${sql.in("status", TERMINAL_TASK_STATUSES)})
        OR COALESCE(completion_delivery_state, '') IN ('pending', 'claimed')
      )
  `;
  if (!(yield* hasTable(sql, RESERVATIONS_TABLE))) return tasks[0]?.count ?? 0;
  const reserved = yield* sql<{ readonly count: number }>`
    SELECT COUNT(*) AS count
    FROM orchestration_v2_linked_delegation_reservations
    WHERE parent_thread_id = ${threadId}
  `;
  return (tasks[0]?.count ?? 0) + (reserved[0]?.count ?? 0);
});

type ReservationRow = {
  readonly command_id: string;
  readonly parent_thread_id: string;
  readonly parent_run_id: string;
  readonly environment_id: string;
  readonly link_generation: string;
  readonly request_namespace: string;
  readonly launch_json: string;
};

const toReservation = (row: ReservationRow): LinkedDelegationReservation => ({
  commandId: row.command_id,
  parentThreadId: row.parent_thread_id as ThreadId,
  parentRunId: row.parent_run_id as RunId,
  environmentId: row.environment_id,
  linkGeneration: row.link_generation,
  requestNamespace: row.request_namespace,
  launchJson: row.launch_json,
});

const hasLinkedDelegationReservation = (
  sql: SqlClient.SqlClient,
  threadId: string,
  commandId: string,
) =>
  sql<{ readonly present: number }>`
    SELECT 1 AS present
    FROM orchestration_v2_linked_delegation_reservations
    WHERE command_id = ${commandId} AND parent_thread_id = ${threadId}
    LIMIT 1
  `.pipe(Effect.map((rows) => rows.length > 0));

const readLinkedDelegationReservation = (sql: SqlClient.SqlClient, commandId: string) =>
  sql<ReservationRow>`
    SELECT command_id, parent_thread_id, parent_run_id, environment_id, link_generation,
      request_namespace, launch_json
    FROM orchestration_v2_linked_delegation_reservations
    WHERE command_id = ${commandId}
    LIMIT 1
  `.pipe(Effect.map((rows) => (rows[0] === undefined ? undefined : toReservation(rows[0]))));

export interface LinkedDelegationReservation {
  readonly commandId: string;
  readonly parentThreadId: ThreadId;
  /** The parent run that sent it. Once that run ends, the launch is withdrawn there. */
  readonly parentRunId: RunId;
  readonly environmentId: string;
  /** The link generation it went through: only that link's session there can name it. */
  readonly linkGeneration: string;
  readonly requestNamespace: string;
  /** The launch's parameters, including the key that names it there. */
  readonly launchJson: string;
}

// The key that names the launch there. A launch without one is never sent.
const launchKey = (launchJson: string): string | undefined => {
  try {
    const key = (JSON.parse(launchJson) as { readonly clientRequestId?: unknown }).clientRequestId;
    return typeof key === "string" ? key : undefined;
  } catch {
    return undefined;
  }
};

/**
 * Whether two reservations name the same launch: the same command from the same parent run and
 * thread, through the same link generation and namespace, with the same key there. Only such a
 * retry may send again or release the saved one.
 */
export const sameLinkedDelegation = (
  left: LinkedDelegationReservation,
  right: LinkedDelegationReservation,
) => {
  const key = launchKey(left.launchJson);
  return (
    left.commandId === right.commandId &&
    left.parentThreadId === right.parentThreadId &&
    left.parentRunId === right.parentRunId &&
    left.environmentId === right.environmentId &&
    left.linkGeneration === right.linkGeneration &&
    left.requestNamespace === right.requestNamespace &&
    key !== undefined &&
    key === launchKey(right.launchJson)
  );
};

// Whether the exact parent run still authorizes new work: it is this thread's, active, has its
// root, is the thread's current run (no newer run is active, even while it stays active), and no
// Stop reached it. Read in the writer transaction, so a Stop either commits first and
// is seen here, or commits after the reservation and its withdrawal path finds the reservation.
const parentRunAdmits = Effect.fnUntraced(function* (
  sql: SqlClient.SqlClient,
  threadId: string,
  runId: string,
) {
  const runs = yield* sql<{ readonly admits: number }>`
    SELECT 1 AS admits
    FROM orchestration_v2_projection_runs AS run
    WHERE run.run_id = ${runId}
      AND run.thread_id = ${threadId}
      AND run.status IN ('preparing', 'starting', 'running', 'waiting')
      AND json_extract(run.payload_json, '$.rootNodeId') IS NOT NULL
      AND NOT EXISTS (
        SELECT 1
        FROM orchestration_v2_projection_runs AS newer
        WHERE newer.thread_id = run.thread_id
          AND newer.ordinal > run.ordinal
          AND newer.status IN ('preparing', 'starting', 'running', 'waiting')
      )
      AND NOT EXISTS (
        SELECT 1
        FROM orchestration_v2_projection_turn_items AS request
        WHERE request.thread_id = run.thread_id
          AND request.run_id = run.run_id
          AND request.type = 'run_interrupt_request'
      )
    LIMIT 1
  `;
  if (runs.length === 0) return false;
  // A Stop that could not interrupt the run leaves it active and queues the delegated-task stop.
  // One queued since this run started means Stop reached this thread during the run.
  const stops = yield* sql<{ readonly stopped: number }>`
    SELECT 1 AS stopped
    FROM orchestration_v2_effect_outbox AS effect
    JOIN orchestration_v2_projection_runs AS run
      ON run.run_id = ${runId} AND run.thread_id = effect.thread_id
    WHERE effect.thread_id = ${threadId}
      AND effect.effect_type = 'delegated-tasks.stop'
      AND effect.created_at >= COALESCE(json_extract(run.payload_json, '$.startedAt'), run.requested_at)
    LIMIT 1
  `;
  return stops.length === 0;
});

/** The task a linked launch's command already recorded on its parent, as the parent holds it. */
export interface LinkedDelegationRecordedTask {
  readonly taskId: string;
  readonly environmentId: string | undefined;
  readonly threadId: string | undefined;
  readonly prompt: string | undefined;
  readonly title: string | null;
  readonly requestedCompletionWake: string | undefined;
  readonly status: string;
}

export type LinkedDelegationAdmission =
  | { readonly status: "reserved" }
  | { readonly status: "existing" }
  | {
      readonly status: "recorded";
      readonly task: LinkedDelegationRecordedTask;
      /** A reservation still saved for this command, which stays owed until it is resolved. */
      readonly saved: LinkedDelegationReservation | undefined;
    };

// The creation event keeps the requested wake policy after a timeout updates the task.
const readRecordedTask = Effect.fnUntraced(function* (
  sql: SqlClient.SqlClient,
  commandId: string,
  threadId: string,
  taskId: string,
) {
  const rows = yield* sql<{
    readonly status: string;
    readonly environment_id: string | null;
    readonly remote_thread_id: string | null;
    readonly prompt: string | null;
    readonly title: string | null;
    readonly completion_wake: string | null;
  }>`
    SELECT
      status,
      json_extract(payload_json, '$.remoteChild.environmentId') AS environment_id,
      json_extract(payload_json, '$.remoteChild.threadId') AS remote_thread_id,
      json_extract(payload_json, '$.prompt') AS prompt,
      json_extract(payload_json, '$.title') AS title,
      (
        SELECT json_extract(event.payload_json, '$.completionWake')
        FROM orchestration_events AS event
        WHERE event.command_id = ${commandId}
          AND event.aggregate_kind = 'thread'
          AND event.stream_id = ${threadId}
          AND event.application_event_version = 2
          AND event.event_type = 'subagent.updated'
          AND json_extract(event.payload_json, '$.id') = ${taskId}
        ORDER BY event.sequence
        LIMIT 1
      ) AS completion_wake
    FROM orchestration_v2_projection_subagents
    WHERE subagent_id = ${taskId} AND thread_id = ${threadId}
    LIMIT 1
  `;
  const row = rows[0];
  if (row === undefined) return undefined;
  return {
    taskId,
    environmentId: row.environment_id ?? undefined,
    threadId: row.remote_thread_id ?? undefined,
    prompt: row.prompt ?? undefined,
    title: row.title,
    requestedCompletionWake: row.completion_wake ?? undefined,
    status: row.status,
  } satisfies LinkedDelegationRecordedTask;
});

/**
 * The task a linked launch's command already recorded, with any reservation still saved for the
 * command. Read before anything is asked there, so a recorded retry needs no peer call; a new start
 * still goes through `reserveLinkedDelegation`, which reads the task again in its own transaction.
 */
export const readLinkedDelegationRecord = Effect.fn(
  "ThreadAdmissionFence.readLinkedDelegationRecord",
)(function* (
  sql: SqlClient.SqlClient,
  input: { readonly commandId: string; readonly parentThreadId: string; readonly taskId: string },
) {
  const task = yield* readRecordedTask(sql, input.commandId, input.parentThreadId, input.taskId);
  if (task === undefined) return undefined;
  const saved = (yield* hasTable(sql, RESERVATIONS_TABLE))
    ? yield* readLinkedDelegationReservation(sql, input.commandId)
    : undefined;
  return { task, saved };
});

// One write transaction, ordered with fence sets, Stop and the task's record. A task the command
// recorded answers the retry and nothing is sent. Otherwise an earlier fence or Stop refuses; a
// later one counts or withdraws the reservation. Only the same launch may retry a saved one.
export const reserveLinkedDelegation = Effect.fn("ThreadAdmissionFence.reserveLinkedDelegation")(
  function* (
    sql: SqlClient.SqlClient,
    reservation: LinkedDelegationReservation,
    options: { readonly recordedTaskId?: string | undefined } = {},
  ): Effect.fn.Return<
    LinkedDelegationAdmission,
    | ThreadAdmissionFencedError
    | LinkedDelegationParentStoppedError
    | LinkedDelegationPendingError
    | SqlError.SqlError
  > {
    yield* ensureThreadAdmissionFenceTables(sql);
    const existing = yield* readLinkedDelegationReservation(sql, reservation.commandId);
    if (options.recordedTaskId !== undefined) {
      const task = yield* readRecordedTask(
        sql,
        reservation.commandId,
        reservation.parentThreadId,
        options.recordedTaskId,
      );
      if (task !== undefined) return { status: "recorded", task, saved: existing };
    }
    if (existing !== undefined && !sameLinkedDelegation(existing, reservation)) {
      yield* Effect.logWarning("A linked launch retry differs from its unresolved reservation", {
        commandId: reservation.commandId,
        parentThreadId: reservation.parentThreadId,
      });
      return yield* new LinkedDelegationPendingError(existing);
    }
    if (existing === undefined) {
      const fence = yield* readFenceRow(sql, reservation.parentThreadId);
      if (fence !== undefined) return yield* refuseStart(reservation.parentThreadId, fence.state);
    }
    if (!(yield* parentRunAdmits(sql, reservation.parentThreadId, reservation.parentRunId))) {
      return yield* new LinkedDelegationParentStoppedError({
        threadId: reservation.parentThreadId,
        runId: reservation.parentRunId,
      });
    }
    if (existing !== undefined) return { status: "existing" };
    const now = DateTime.formatIso(yield* DateTime.now);
    yield* sql`
      INSERT INTO orchestration_v2_linked_delegation_reservations (
        command_id, parent_thread_id, parent_run_id, environment_id, link_generation,
        request_namespace, launch_json, created_at
      )
      VALUES (
        ${reservation.commandId}, ${reservation.parentThreadId}, ${reservation.parentRunId},
        ${reservation.environmentId}, ${reservation.linkGeneration}, ${reservation.requestNamespace},
        ${reservation.launchJson}, ${now}
      )
    `;
    return { status: "reserved" };
  },
);

export const canSendLinkedDelegation = Effect.fn("ThreadAdmissionFence.canSendLinkedDelegation")(
  function* (sql: SqlClient.SqlClient, reservation: LinkedDelegationReservation) {
    const saved = yield* readLinkedDelegationReservation(sql, reservation.commandId);
    return (
      saved !== undefined &&
      sameLinkedDelegation(saved, reservation) &&
      (yield* parentRunAdmits(sql, reservation.parentThreadId, reservation.parentRunId))
    );
  },
);

// Records the thread the launch created there on its own reservation, once: the first answer is
// kept, so a later answer cannot replace the evidence of which thread this launch owns.
export const noteLinkedDelegationLaunch = (
  sql: SqlClient.SqlClient,
  reservation: LinkedDelegationReservation,
  threadId: string,
) =>
  sql`
    UPDATE orchestration_v2_linked_delegation_reservations
    SET launched_thread_id = ${threadId}
    WHERE command_id = ${reservation.commandId}
      AND parent_thread_id = ${reservation.parentThreadId}
      AND parent_run_id = ${reservation.parentRunId}
      AND environment_id = ${reservation.environmentId}
      AND link_generation = ${reservation.linkGeneration}
      AND request_namespace = ${reservation.requestNamespace}
      AND launched_thread_id IS NULL
  `.pipe(Effect.asVoid);

/**
 * The thread this exact reservation's launch is known to have created there: `null` while that is
 * unknown, `undefined` once the reservation is gone.
 */
export const readLinkedDelegationLaunch = (
  sql: SqlClient.SqlClient,
  reservation: LinkedDelegationReservation,
) =>
  sql<{ readonly launched_thread_id: string | null }>`
    SELECT launched_thread_id
    FROM orchestration_v2_linked_delegation_reservations
    WHERE command_id = ${reservation.commandId}
      AND parent_thread_id = ${reservation.parentThreadId}
      AND parent_run_id = ${reservation.parentRunId}
      AND environment_id = ${reservation.environmentId}
      AND link_generation = ${reservation.linkGeneration}
      AND request_namespace = ${reservation.requestNamespace}
    LIMIT 1
  `.pipe(Effect.map((rows) => (rows[0] === undefined ? undefined : rows[0].launched_thread_id)));

// Deletes only the reservation it names: a row a later retry or another run wrote is kept.
export const releaseLinkedDelegation = (
  sql: SqlClient.SqlClient,
  reservation: LinkedDelegationReservation,
) =>
  sql`
    DELETE FROM orchestration_v2_linked_delegation_reservations
    WHERE command_id = ${reservation.commandId}
      AND parent_thread_id = ${reservation.parentThreadId}
      AND parent_run_id = ${reservation.parentRunId}
      AND environment_id = ${reservation.environmentId}
      AND link_generation = ${reservation.linkGeneration}
      AND request_namespace = ${reservation.requestNamespace}
  `.pipe(Effect.asVoid);

export const listLinkedDelegationReservations = (sql: SqlClient.SqlClient) =>
  sql<ReservationRow>`
    SELECT command_id, parent_thread_id, parent_run_id, environment_id, link_generation,
      request_namespace, launch_json
    FROM orchestration_v2_linked_delegation_reservations
    ORDER BY created_at ASC
  `.pipe(Effect.map((rows) => rows.map(toReservation)));

export interface ThreadAdmissionFenceGuardOptions {
  /** The parent of a `delegated_task.request` or `delegated_task.remote.request`. */
  readonly delegationOwnerThreadId?: ThreadId | undefined;
  /** The command of a `delegated_task.remote.request`, which may own a launch reservation. */
  readonly remoteDelegationCommandId?: string | undefined;
  /** The thread a `thread.archive` closes. */
  readonly archiveThreadId?: ThreadId | undefined;
}

// Saved selection changes. Every path that changes a thread's model or provider (the selection
// and switch commands, queued and steered turns, provider reports) writes one of these.
const MODEL_SELECTION_EVENT_TYPES: ReadonlySet<string> = new Set([
  "thread.model-selection-updated",
  "thread.provider-switched",
]);

// Runs in T3's writer transaction. A fenced thread takes no new run, turn start, steer, queue
// control or saved model change, and owns no new work: no delegated task it requests or follows
// up, no first run it sends to a thread without runs, no archive while it owes delegated results.
// Its running children, their own wakes and their results are untouched.
export const guardThreadAdmissionFences = Effect.fn("ThreadAdmissionFence.guardStarts")(function* (
  sql: SqlClient.SqlClient,
  events: ReadonlyArray<OrchestrationV2DomainEvent>,
  effects: ReadonlyArray<PendingOrchestrationEffectV2>,
  queueControlThreadId?: ThreadId,
  options?: ThreadAdmissionFenceGuardOptions,
) {
  const archiveThreadId = options?.archiveThreadId;
  const targets = new Set<string>();
  const runThreads = new Set<string>();
  const newTaskIds = new Map<string, Array<string>>();
  const sentRuns = new Map<string, Set<string>>();
  for (const event of events) {
    if (event.type === "run.created") {
      targets.add(event.threadId);
      runThreads.add(event.threadId);
    } else if (MODEL_SELECTION_EVENT_TYPES.has(event.type)) {
      targets.add(event.threadId);
    } else if (event.type === "subagent.updated" && event.payload.origin === "app_owned") {
      const ids = newTaskIds.get(event.threadId) ?? [];
      ids.push(event.payload.id);
      newTaskIds.set(event.threadId, ids);
    }
  }
  for (const event of events) {
    if (
      event.type === "message.updated" &&
      event.payload.senderThreadId !== undefined &&
      event.payload.senderThreadId !== event.threadId &&
      runThreads.has(event.threadId)
    ) {
      const sent = sentRuns.get(event.payload.senderThreadId) ?? new Set<string>();
      sent.add(event.threadId);
      sentRuns.set(event.payload.senderThreadId, sent);
    }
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
  const owners = new Set<string>([...newTaskIds.keys(), ...sentRuns.keys()]);
  if (archiveThreadId !== undefined) owners.add(archiveThreadId);
  if (targets.size === 0 && owners.size === 0) return;
  if (!(yield* hasFencesTable(sql))) return;

  const rows = yield* sql<{ readonly thread_id: string; readonly state: string }>`
    SELECT thread_id, state
    FROM orchestration_v2_thread_fences
    WHERE ${sql.in("thread_id", [...new Set([...targets, ...owners])])}
  `;
  if (rows.length === 0) return;
  const fences = new Map(rows.map((row) => [row.thread_id, row.state]));

  for (const threadId of targets) {
    const state = fences.get(threadId);
    if (state !== undefined) return yield* refuseStart(threadId, state);
  }
  for (const [threadId, ids] of newTaskIds) {
    const state = fences.get(threadId);
    // A task a child's own wake records stays owed to the root and keeps retirement pending.
    if (
      state === undefined ||
      (threadId !== options?.delegationOwnerThreadId && !sentRuns.has(threadId))
    ) {
      continue;
    }
    // A linked launch reserved before the fence records the task it launched there.
    if (
      options?.remoteDelegationCommandId !== undefined &&
      (yield* hasLinkedDelegationReservation(sql, threadId, options.remoteDelegationCommandId))
    ) {
      continue;
    }
    // Updates to tasks it already owns, such as a child's result, are bookkeeping.
    const existing = yield* sql<{ readonly subagent_id: string }>`
      SELECT subagent_id
      FROM orchestration_v2_projection_subagents
      WHERE ${sql.in("subagent_id", ids)}
    `;
    const known = new Set(existing.map((row) => row.subagent_id));
    if (ids.some((id) => !known.has(id))) return yield* refuseStart(threadId, state);
  }
  for (const [senderThreadId, threadIds] of sentRuns) {
    const state = fences.get(senderThreadId);
    if (state === undefined) continue;
    const started = yield* sql<{ readonly thread_id: string }>`
      SELECT DISTINCT thread_id
      FROM orchestration_v2_projection_runs
      WHERE ${sql.in("thread_id", Array.from(threadIds))}
    `;
    if (started.length < threadIds.size) return yield* refuseStart(senderThreadId, state);
  }
  if (archiveThreadId !== undefined) {
    const state = fences.get(archiveThreadId);
    if (state !== undefined && (yield* countOutstandingTasks(sql, archiveThreadId)) > 0) {
      return yield* refuseStart(archiveThreadId, state);
    }
  }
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
  const effects = yield* sql<{ readonly count: number }>`
    SELECT COUNT(*) AS count
    FROM orchestration_v2_effect_outbox
    WHERE thread_id = ${threadId}
      AND status IN ('pending', 'running')
      AND ${sql.in("effect_type", FENCE_HELD_EFFECT_TYPES)}
  `;
  const readback: OrchestrationV2ThreadAdmissionFenceReadback = {
    threadId,
    fence: row === undefined ? null : toFence(row),
    activeRunCount: runs[0]?.count ?? 0,
    pendingRequestCount: requests[0]?.count ?? 0,
    unsettledEffectCount: effects[0]?.count ?? 0,
    outstandingTaskCount: yield* countOutstandingTasks(sql, threadId),
  };
  // guardThreadAdmissionFences refuses every selection event on a fenced thread, and the schedule
  // save checks the same row in its transaction.
  return row === undefined ? readback : { ...readback, modelSelectionPinned: true as const };
});

// Provider turn work the outbox already claimed, which a fence can no longer hold.
const countClaimedProviderWork = (sql: SqlClient.SqlClient, threadId: string) =>
  sql<{ readonly count: number }>`
    SELECT COUNT(*) AS count
    FROM orchestration_v2_effect_outbox
    WHERE thread_id = ${threadId}
      AND status = 'running'
      AND ${sql.in("effect_type", FENCE_HELD_EFFECT_TYPES)}
  `.pipe(Effect.map((rows) => rows[0]?.count ?? 0));

const isSettled = (readback: OrchestrationV2ThreadAdmissionFenceReadback) =>
  readback.activeRunCount === 0 &&
  readback.pendingRequestCount === 0 &&
  readback.unsettledEffectCount === 0 &&
  readback.outstandingTaskCount === 0;

// drain_only -> retired is the only change; same-owner replays are no-ops. A clear cancels its
// fence id for good and lifts only its own drain_only fence. Retiring, or requireSettled, needs
// settled work. Any new fence is refused while a claimed provider turn effect is still running.
export const setThreadAdmissionFence = Effect.fn("ThreadAdmissionFence.set")(function* (
  sql: SqlClient.SqlClient,
  input: OrchestrationV2SetThreadAdmissionFenceInput,
) {
  const refuse = (reason: ThreadAdmissionFenceRefusedError["reason"]) =>
    new ThreadAdmissionFenceRefusedError({ threadId: input.threadId, reason });
  if (input.state === "cleared") return yield* cancelThreadAdmissionFence(sql, input);
  const threads = yield* sql<{ readonly deleted_at: string | null }>`
    SELECT deleted_at
    FROM orchestration_v2_projection_threads
    WHERE thread_id = ${input.threadId}
    LIMIT 1
  `;
  if (threads[0] === undefined || threads[0].deleted_at !== null) {
    return yield* refuse("thread-missing");
  }

  yield* ensureThreadAdmissionFenceTables(sql);
  const existing = yield* readFenceRow(sql, input.threadId);
  const now = DateTime.formatIso(yield* DateTime.now);
  const sameOwner =
    existing !== undefined &&
    existing.fence_id === input.fenceId &&
    existing.seat === input.seat &&
    existing.generation === input.generation;
  const requireSettledWork = Effect.gen(function* () {
    if (!isSettled(yield* readThreadAdmissionFence(sql, input.threadId))) {
      return yield* refuse("unsettled");
    }
  });

  if (existing === undefined) {
    const cleared = yield* sql<{ readonly present: number }>`
      SELECT 1 AS present
      FROM orchestration_v2_thread_fence_clears
      WHERE thread_id = ${input.threadId} AND fence_id = ${input.fenceId}
      LIMIT 1
    `;
    if (cleared.length > 0) return yield* refuse("cleared");
    if (input.requireSettled === true || input.state === "retired") {
      yield* requireSettledWork;
    } else if ((yield* countClaimedProviderWork(sql, input.threadId)) > 0) {
      // The outbox holds what it has not claimed, but a claimed start may not have reached the
      // provider yet. Installing now would report a drain over a start still to come.
      return yield* refuse("in-flight");
    }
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
    yield* requireSettledWork;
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

// The clear half of setThreadAdmissionFence. The cancellation row is written for any thread, even
// one not projected yet, because the set it cancels may still arrive. The proof is returned only
// after the row is in this transaction, and installing a fence checks that row first.
const cancelThreadAdmissionFence = Effect.fnUntraced(function* (
  sql: SqlClient.SqlClient,
  input: OrchestrationV2SetThreadAdmissionFenceInput,
) {
  yield* ensureThreadAdmissionFenceTables(sql);
  const existing = yield* readFenceRow(sql, input.threadId);
  const exact =
    existing !== undefined &&
    existing.fence_id === input.fenceId &&
    existing.seat === input.seat &&
    existing.generation === input.generation;
  if (exact && existing.state === "retired") {
    return yield* new ThreadAdmissionFenceRefusedError({
      threadId: input.threadId,
      reason: "retired",
    });
  }
  const now = DateTime.formatIso(yield* DateTime.now);
  if (exact) {
    yield* sql`
      DELETE FROM orchestration_v2_thread_fences
      WHERE thread_id = ${input.threadId}
        AND fence_id = ${input.fenceId}
        AND seat = ${input.seat}
        AND generation = ${input.generation}
    `;
  }
  yield* sql`
    INSERT OR IGNORE INTO orchestration_v2_thread_fence_clears (
      thread_id, fence_id, seat, generation, cleared_at
    )
    VALUES (${input.threadId}, ${input.fenceId}, ${input.seat}, ${input.generation}, ${now})
  `;
  const recorded = yield* sql<{ readonly present: number }>`
    SELECT 1 AS present
    FROM orchestration_v2_thread_fence_clears
    WHERE thread_id = ${input.threadId} AND fence_id = ${input.fenceId}
    LIMIT 1
  `;
  if (recorded.length === 0) {
    return yield* Effect.die(new Error("Thread admission fence cancellation was not recorded."));
  }
  yield* Effect.logInfo("Thread admission fence cancelled", {
    threadId: input.threadId,
    seat: input.seat,
    generation: input.generation,
    lifted: exact,
    otherOwner: existing !== undefined && !exact,
  });
  return {
    ...(yield* readThreadAdmissionFence(sql, input.threadId)),
    clearedFenceId: input.fenceId,
  } satisfies OrchestrationV2ThreadAdmissionFenceReadback;
});
