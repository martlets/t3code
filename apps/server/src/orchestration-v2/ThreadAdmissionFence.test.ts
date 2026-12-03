import { assert, describe, it } from "@effect/vitest";
import {
  CommandId,
  EventId,
  MessageId,
  NodeId,
  ProjectId,
  ProviderInstanceId,
  ProviderSessionId,
  ProviderThreadId,
  ProviderTurnId,
  RunAttemptId,
  RunId,
  ThreadId,
  type OrchestrationV2DomainEvent,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as SqlClient from "effect/sql/SqlClient";

import * as Option from "effect/Option";

import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as EffectOutbox from "./EffectOutbox.ts";
import type { PendingOrchestrationEffectV2 } from "./EffectOutbox.ts";
import * as EventSink from "./EventSink.ts";
import * as EventStore from "./EventStore.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import {
  guardThreadAdmissionFences,
  readThreadAdmissionFence,
  setThreadAdmissionFence,
  ThreadAdmissionFencedError,
  ThreadAdmissionFenceRefusedError,
} from "./ThreadAdmissionFence.ts";

const PROJECT_ID = ProjectId.make("project:thread-fence-test");
const PROVIDER_ID = ProviderInstanceId.make("codex");
const MODEL_SELECTION = { instanceId: PROVIDER_ID, model: "gpt-5.4", options: [] } as const;

const ENGINEER = ThreadId.make("engineer:fence-test-epoch15");
const SUCCESSOR = ThreadId.make("engineer:fence-test-epoch16");
const WORKER = ThreadId.make("thread:delegated-worker-of-engineer");
const SUPERVISOR = ThreadId.make("supervisor:fence-test-gen4");
const MISSING = ThreadId.make("engineer:never-created");

const FENCE = {
  threadId: ENGINEER,
  seat: "System Engineer",
  generation: 15,
  fenceId: "engineer-fence:epoch15:a",
} as const;

let counter = 0;
const nextId = (prefix: string) => {
  counter += 1;
  return `${prefix}:${counter}`;
};

function runCreated(
  threadId: ThreadId,
  now: DateTime.Utc,
  ordinal = 1,
): OrchestrationV2DomainEvent {
  const runId = RunId.make(nextId(`run:${threadId}`));
  return {
    id: EventId.make(nextId(`evt:run:${threadId}`)),
    threadId,
    occurredAt: now,
    type: "run.created",
    payload: {
      id: runId,
      threadId,
      ordinal,
      providerInstanceId: PROVIDER_ID,
      modelSelection: MODEL_SELECTION,
      providerThreadId: null,
      userMessageId: MessageId.make(nextId(`msg:${threadId}`)),
      rootNodeId: NodeId.make(`node:${runId}`),
      activeAttemptId: null,
      status: "starting",
      requestedAt: now,
      startedAt: now,
      completedAt: null,
      checkpointId: null,
      contextHandoffId: null,
    },
  };
}

function startEffect(
  threadId: ThreadId,
  type: "provider-turn.start" | "provider-turn.restart",
): PendingOrchestrationEffectV2 {
  const runId = RunId.make(`run:${threadId}:effect`);
  return {
    id: nextId(`effect:${type}:${threadId}`),
    commandId: CommandId.make(nextId(`cmd:${type}`)),
    threadId,
    request:
      type === "provider-turn.start"
        ? { type, runId }
        : {
            type,
            providerSessionId: ProviderSessionId.make(`session:${threadId}`),
            providerThreadId: ProviderThreadId.make(`provider-thread:${threadId}`),
            providerTurnId: ProviderTurnId.make(`provider-turn:${threadId}`),
            interruptedAttemptId: RunAttemptId.make(`attempt:${threadId}`),
            runId,
          },
  };
}

const seedThread = (
  sql: SqlClient.SqlClient,
  threadId: ThreadId,
  deletedAt: string | null = null,
) =>
  sql`
    INSERT INTO orchestration_v2_projection_threads (
      thread_id, project_id, title, default_provider, runtime_mode, interaction_mode,
      active_provider_thread_id, created_at, updated_at, archived_at, deleted_at, payload_json
    )
    VALUES (
      ${threadId}, ${PROJECT_ID}, 'seat', ${PROVIDER_ID}, 'full-access', 'default',
      NULL, '2026-12-03T00:00:00.000Z', '2026-12-03T00:00:00.000Z', NULL, ${deletedAt}, '{}'
    )
  `;

const fencesTableCount = (sql: SqlClient.SqlClient) =>
  sql<{ readonly count: number }>`
    SELECT COUNT(*) AS count FROM sqlite_master
    WHERE type = 'table' AND name = 'orchestration_v2_thread_fences'
  `.pipe(Effect.map((rows) => rows[0]?.count ?? 0));

const refusal = <A, E, R>(effect: Effect.Effect<A, E, R>) =>
  effect.pipe(
    Effect.flip,
    Effect.map((error) => {
      assert.instanceOf(error, ThreadAdmissionFenceRefusedError);
      return (error as ThreadAdmissionFenceRefusedError).reason;
    }),
  );

const fenced = <A, E, R>(effect: Effect.Effect<A, E, R>) =>
  effect.pipe(
    Effect.flip,
    Effect.map((error) => {
      assert.instanceOf(error, ThreadAdmissionFencedError);
      return (error as ThreadAdmissionFencedError).threadId;
    }),
  );

const insertEffect = (
  sql: SqlClient.SqlClient,
  id: string,
  threadId: ThreadId,
  type: string,
  status = "pending",
) =>
  sql`
    INSERT INTO orchestration_v2_effect_outbox (
      effect_id, command_id, thread_id, effect_type, payload_json, status, attempt_count,
      available_at, created_at, updated_at
    )
    VALUES (${id}, ${`cmd:${id}`}, ${threadId}, ${type}, '{}', ${status}, 0,
      '2026-12-03T00:00:00.000Z', '2026-12-03T00:00:00.000Z', '2026-12-03T00:00:00.000Z')
  `;

const upsertTask = (
  sql: SqlClient.SqlClient,
  id: string,
  threadId: ThreadId,
  status: string,
  delivery: string | null,
  origin = "app_owned",
) =>
  sql`
    INSERT INTO orchestration_v2_projection_subagents (
      subagent_id, thread_id, run_id, parent_node_id, provider, provider_thread_id,
      child_thread_id, origin, status, started_at, completed_at, updated_at, payload_json,
      completion_delivery_state
    )
    VALUES (${id}, ${threadId}, NULL, 'node:parent', 'codex', NULL, ${WORKER}, ${origin},
      ${status}, NULL, NULL, '2026-12-03T00:00:00.000Z', '{}', ${delivery})
    ON CONFLICT(subagent_id) DO UPDATE SET
      status = excluded.status,
      completion_delivery_state = excluded.completion_delivery_state
  `;

const insertPriorRun = (sql: SqlClient.SqlClient, threadId: ThreadId) =>
  sql`
    INSERT INTO orchestration_v2_projection_runs (
      run_id, thread_id, ordinal, provider, provider_thread_id, status, requested_at,
      completed_at, payload_json
    )
    VALUES (${nextId(`run:prior:${threadId}`)}, ${threadId}, 1, 'codex', NULL, 'completed',
      '2026-12-03T00:00:00.000Z', '2026-12-03T00:01:00.000Z', '{}')
  `;

const taskEvent = (threadId: ThreadId, id: string, origin = "app_owned") =>
  ({
    id: EventId.make(nextId("evt:task")),
    threadId,
    type: "subagent.updated",
    payload: { id: NodeId.make(id), origin },
  }) as unknown as OrchestrationV2DomainEvent;

const messageEvent = (threadId: ThreadId, senderThreadId?: ThreadId) =>
  ({
    id: EventId.make(nextId("evt:message")),
    threadId,
    type: "message.updated",
    payload: senderThreadId === undefined ? {} : { senderThreadId },
  }) as unknown as OrchestrationV2DomainEvent;

describe("ThreadAdmissionFence", () => {
  it.effect("admits every start, and creates nothing, while no thread is fenced", () =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      const now = yield* DateTime.now;
      yield* guardThreadAdmissionFences(
        sql,
        [runCreated(ENGINEER, now)],
        [startEffect(ENGINEER, "provider-turn.start")],
        ENGINEER,
      );
      assert.strictEqual(yield* fencesTableCount(sql), 0);
      const readback = yield* readThreadAdmissionFence(sql, ENGINEER);
      assert.deepStrictEqual(readback, {
        threadId: ENGINEER,
        fence: null,
        activeRunCount: 0,
        pendingRequestCount: 0,
        unsettledEffectCount: 0,
        outstandingTaskCount: 0,
      });
      assert.strictEqual(yield* fencesTableCount(sql), 0);
    }).pipe(Effect.provide(SqlitePersistence.layerMemory)),
  );

  it.effect("refuses every start path on the fenced root and nowhere else", () =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      const now = yield* DateTime.now;
      yield* seedThread(sql, ENGINEER);
      const set = yield* setThreadAdmissionFence(sql, { ...FENCE, state: "drain_only" });
      assert.strictEqual(set.fence?.state, "drain_only");
      assert.strictEqual(set.fence?.generation, 15);
      assert.strictEqual(set.fence?.fenceId, FENCE.fenceId);

      assert.strictEqual(
        yield* fenced(guardThreadAdmissionFences(sql, [runCreated(ENGINEER, now)], [])),
        ENGINEER,
      );
      assert.strictEqual(
        yield* fenced(
          guardThreadAdmissionFences(sql, [], [startEffect(ENGINEER, "provider-turn.start")]),
        ),
        ENGINEER,
      );
      assert.strictEqual(
        yield* fenced(
          guardThreadAdmissionFences(sql, [], [startEffect(ENGINEER, "provider-turn.restart")]),
        ),
        ENGINEER,
      );
      assert.strictEqual(
        yield* fenced(guardThreadAdmissionFences(sql, [], [], ENGINEER)),
        ENGINEER,
      );
      const steer = {
        id: nextId("effect:steer"),
        commandId: CommandId.make(nextId("cmd:steer")),
        threadId: ENGINEER,
        request: { type: "provider-turn.steer" },
      } as unknown as PendingOrchestrationEffectV2;
      assert.strictEqual(yield* fenced(guardThreadAdmissionFences(sql, [], [steer])), ENGINEER);
      // A batch that touches the fenced root is refused whole.
      assert.strictEqual(
        yield* fenced(
          guardThreadAdmissionFences(sql, [runCreated(WORKER, now), runCreated(ENGINEER, now)], []),
        ),
        ENGINEER,
      );

      // The root's running delegated worker, the successor and other seats keep starting.
      yield* guardThreadAdmissionFences(
        sql,
        [runCreated(WORKER, now), runCreated(SUCCESSOR, now), runCreated(SUPERVISOR, now)],
        [startEffect(WORKER, "provider-turn.start")],
        SUPERVISOR,
      );
    }).pipe(Effect.provide(SqlitePersistence.layerMemory)),
  );

  it.effect("keeps one owner, moves only drain_only to retired, and lifts only drain_only", () =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      const now = yield* DateTime.now;
      yield* seedThread(sql, ENGINEER);
      yield* seedThread(sql, SUPERVISOR, "2026-12-02T00:00:00.000Z");

      assert.strictEqual(
        yield* refusal(
          setThreadAdmissionFence(sql, { ...FENCE, threadId: MISSING, state: "drain_only" }),
        ),
        "thread-missing",
      );
      assert.strictEqual(
        yield* refusal(
          setThreadAdmissionFence(sql, { ...FENCE, threadId: SUPERVISOR, state: "drain_only" }),
        ),
        "thread-missing",
      );
      // Clearing a fence that is not there cancels that id, so a retried lift succeeds.
      const never = { ...FENCE, fenceId: "engineer-fence:epoch15:never-set" };
      const cancelled = yield* setThreadAdmissionFence(sql, { ...never, state: "cleared" });
      assert.isNull(cancelled.fence);
      assert.strictEqual(cancelled.clearedFenceId, never.fenceId);

      const first = yield* setThreadAdmissionFence(sql, { ...FENCE, state: "drain_only" });
      const replay = yield* setThreadAdmissionFence(sql, { ...FENCE, state: "drain_only" });
      assert.deepStrictEqual(replay, first);

      for (const other of [
        { ...FENCE, fenceId: "engineer-fence:epoch15:b" },
        { ...FENCE, generation: 16 },
        { ...FENCE, seat: "Bookkeeper" },
      ]) {
        assert.strictEqual(
          yield* refusal(setThreadAdmissionFence(sql, { ...other, state: "drain_only" })),
          "conflict",
        );
        // Another tuple's clear records its own cancellation and leaves this fence installed.
        const kept = yield* setThreadAdmissionFence(sql, { ...other, state: "cleared" });
        assert.strictEqual(kept.clearedFenceId, other.fenceId);
        assert.deepStrictEqual(kept.fence, first.fence);
      }

      const cleared = yield* setThreadAdmissionFence(sql, { ...FENCE, state: "cleared" });
      assert.isNull(cleared.fence);
      yield* guardThreadAdmissionFences(sql, [runCreated(ENGINEER, now)], []);
      // A repeated clear is still a no-op, and a delayed replay of the cleared fence's set
      // cannot reinstall it.
      assert.isNull((yield* setThreadAdmissionFence(sql, { ...FENCE, state: "cleared" })).fence);
      for (const state of ["drain_only", "retired"] as const) {
        assert.strictEqual(
          yield* refusal(setThreadAdmissionFence(sql, { ...FENCE, state })),
          "cleared",
        );
      }
      assert.isNull((yield* readThreadAdmissionFence(sql, ENGINEER)).fence);

      const next = { ...FENCE, fenceId: "engineer-fence:epoch15:c" };
      yield* setThreadAdmissionFence(sql, { ...next, state: "drain_only" });
      const retired = yield* setThreadAdmissionFence(sql, { ...next, state: "retired" });
      assert.strictEqual(retired.fence?.state, "retired");
      assert.strictEqual(
        (yield* setThreadAdmissionFence(sql, { ...next, state: "retired" })).fence?.state,
        "retired",
      );
      assert.strictEqual(
        yield* refusal(setThreadAdmissionFence(sql, { ...next, state: "drain_only" })),
        "retired",
      );
      assert.strictEqual(
        yield* refusal(setThreadAdmissionFence(sql, { ...next, state: "cleared" })),
        "retired",
      );
      assert.strictEqual(
        yield* fenced(guardThreadAdmissionFences(sql, [runCreated(ENGINEER, now)], [])),
        ENGINEER,
      );
    }).pipe(Effect.provide(SqlitePersistence.layerMemory)),
  );

  it.effect("reads back the fenced root's unsettled runs and pending requests", () =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      yield* seedThread(sql, ENGINEER);
      const insertRun = (id: string, ordinal: number, status: string, completedAt: string | null) =>
        sql`
          INSERT INTO orchestration_v2_projection_runs (
            run_id, thread_id, ordinal, provider, provider_thread_id, status, requested_at,
            completed_at, payload_json
          )
          VALUES (${id}, ${ENGINEER}, ${ordinal}, 'codex', NULL, ${status},
            '2026-12-03T00:00:00.000Z', ${completedAt}, '{}')
        `;
      yield* insertRun("run:done", 1, "completed", "2026-12-03T00:01:00.000Z");
      yield* insertRun("run:running", 2, "running", null);
      yield* insertRun("run:queued", 3, "queued", null);
      yield* sql`
        INSERT INTO orchestration_v2_projection_runtime_requests (
          runtime_request_id, thread_id, node_id, provider_turn_id, kind, status, created_at,
          resolved_at, payload_json
        )
        VALUES ('req:1', ${ENGINEER}, 'node:1', NULL, 'approval', 'pending',
          '2026-12-03T00:00:00.000Z', NULL, '{}')
      `;
      assert.strictEqual(
        yield* refusal(
          setThreadAdmissionFence(sql, { ...FENCE, state: "drain_only", requireSettled: true }),
        ),
        "unsettled",
      );
      assert.isNull((yield* readThreadAdmissionFence(sql, ENGINEER)).fence);
      const readback = yield* setThreadAdmissionFence(sql, { ...FENCE, state: "drain_only" });
      assert.strictEqual(readback.activeRunCount, 2);
      assert.strictEqual(readback.pendingRequestCount, 1);
      // A replay of the existing fence is not re-checked against the root's unsettled work.
      const replay = yield* setThreadAdmissionFence(sql, {
        ...FENCE,
        state: "drain_only",
        requireSettled: true,
      });
      assert.strictEqual(replay.fence?.fenceId, FENCE.fenceId);
    }).pipe(Effect.provide(SqlitePersistence.layerMemory)),
  );

  it.effect("rolls back a fenced command in T3's writer lane and still commits other threads", () =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      const eventSink = yield* EventSink.EventSinkV2;
      const now = yield* DateTime.now;
      yield* seedThread(sql, ENGINEER);
      yield* sql.withTransaction(setThreadAdmissionFence(sql, { ...FENCE, state: "drain_only" }));

      const eventCount = () =>
        sql<{ readonly count: number }>`SELECT COUNT(*) AS count FROM orchestration_events`.pipe(
          Effect.map((rows) => rows[0]?.count ?? 0),
        );
      const before = yield* eventCount();
      const commandId = CommandId.make("cmd:send-to-fenced-engineer");
      const refused = yield* eventSink
        .commitCommand({
          commandId,
          commandType: "message.dispatch",
          threadId: ENGINEER,
          acceptedAt: now,
          events: [runCreated(ENGINEER, now)],
          effects: [startEffect(ENGINEER, "provider-turn.start")],
        })
        .pipe(Effect.flip);
      assert.strictEqual(refused._tag, "EventSinkWriteError");
      assert.instanceOf(refused.cause, ThreadAdmissionFencedError);
      assert.strictEqual(yield* eventCount(), before);
      const receipts = yield* sql`
        SELECT 1 FROM orchestration_v2_command_receipts WHERE command_id = ${commandId}
      `;
      assert.strictEqual(receipts.length, 0);

      const completionOffer = yield* eventSink
        .writeWithEffects({ events: [runCreated(ENGINEER, now)], effects: [] })
        .pipe(Effect.flip);
      assert.instanceOf(completionOffer.cause, ThreadAdmissionFencedError);
      assert.strictEqual(yield* eventCount(), before);

      yield* eventSink.writeWithEffects({ events: [runCreated(WORKER, now)], effects: [] });
      assert.strictEqual(yield* eventCount(), before + 1);
    }).pipe(
      Effect.provide(
        (() => {
          const db = SqlitePersistence.layerMemory;
          const stores = Layer.merge(EventStore.layer, ProjectionStore.layer).pipe(
            Layer.provide(db),
          );
          const sink = EventSink.layer.pipe(Layer.provide(Layer.mergeAll(stores, db)));
          return Layer.mergeAll(db, stores, sink);
        })(),
      ),
    ),
  );
  it.effect("counts held turns and owed delegated results, and retires only when settled", () =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      yield* seedThread(sql, ENGINEER);
      yield* insertEffect(sql, "effect:held-start", ENGINEER, "provider-turn.start");
      // Other effect types are not provider turns and do not count.
      yield* insertEffect(sql, "effect:interrupt", ENGINEER, "provider-turn.interrupt");
      assert.strictEqual(
        yield* refusal(
          setThreadAdmissionFence(sql, { ...FENCE, state: "drain_only", requireSettled: true }),
        ),
        "unsettled",
      );
      assert.strictEqual((yield* readThreadAdmissionFence(sql, ENGINEER)).unsettledEffectCount, 1);
      yield* sql`
        UPDATE orchestration_v2_effect_outbox SET status = 'succeeded'
        WHERE effect_id = 'effect:held-start'
      `;

      yield* upsertTask(sql, "task:running", ENGINEER, "running", null);
      // A provider's own subagents end with their turn, which the run counts already.
      yield* upsertTask(sql, "task:native", ENGINEER, "running", null, "provider_native");
      assert.strictEqual(
        yield* refusal(
          setThreadAdmissionFence(sql, { ...FENCE, state: "drain_only", requireSettled: true }),
        ),
        "unsettled",
      );
      const drained = yield* setThreadAdmissionFence(sql, { ...FENCE, state: "drain_only" });
      assert.strictEqual(drained.outstandingTaskCount, 1);
      assert.strictEqual(drained.unsettledEffectCount, 0);

      for (const delivery of [null, "pending", "claimed"] as const) {
        yield* upsertTask(
          sql,
          "task:running",
          ENGINEER,
          delivery === null ? "running" : "completed",
          delivery,
        );
        assert.strictEqual(
          yield* refusal(setThreadAdmissionFence(sql, { ...FENCE, state: "retired" })),
          "unsettled",
        );
        assert.strictEqual(
          (yield* readThreadAdmissionFence(sql, ENGINEER)).fence?.state,
          "drain_only",
        );
      }
      yield* upsertTask(sql, "task:running", ENGINEER, "completed", "delivered");
      const retired = yield* setThreadAdmissionFence(sql, { ...FENCE, state: "retired" });
      assert.strictEqual(retired.fence?.state, "retired");
      assert.strictEqual(retired.outstandingTaskCount, 0);
    }).pipe(Effect.provide(SqlitePersistence.layerMemory)),
  );

  it.effect("refuses new work a fenced root would own and leaves its children's work alone", () =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      const now = yield* DateTime.now;
      const launched = ThreadId.make("thread:launched-by-engineer");
      yield* seedThread(sql, ENGINEER);
      yield* setThreadAdmissionFence(sql, { ...FENCE, state: "drain_only" });
      const owner = { delegationOwnerThreadId: ENGINEER };

      // A delegated task it requests, here or in a linked environment.
      assert.strictEqual(
        yield* fenced(
          guardThreadAdmissionFences(sql, [taskEvent(ENGINEER, "task:new")], [], undefined, owner),
        ),
        ENGINEER,
      );
      // A follow-up it sends to its existing child, which records a new task on the root.
      assert.strictEqual(
        yield* fenced(
          guardThreadAdmissionFences(
            sql,
            [
              runCreated(WORKER, now, 2),
              messageEvent(WORKER, ENGINEER),
              taskEvent(ENGINEER, "task:followup"),
            ],
            [],
          ),
        ),
        ENGINEER,
      );
      // A first run it sends to a thread it launched.
      assert.strictEqual(
        yield* fenced(
          guardThreadAdmissionFences(
            sql,
            [runCreated(launched, now), messageEvent(launched, ENGINEER)],
            [],
          ),
        ),
        ENGINEER,
      );

      // Its child's own wake records a task the root still owes, and the child keeps running.
      yield* guardThreadAdmissionFences(
        sql,
        [runCreated(WORKER, now, 3), messageEvent(WORKER), taskEvent(ENGINEER, "task:wake")],
        [],
      );
      // Results and other updates to tasks it already owns are bookkeeping.
      yield* upsertTask(sql, "task:existing", ENGINEER, "running", null);
      yield* guardThreadAdmissionFences(
        sql,
        [taskEvent(ENGINEER, "task:existing")],
        [],
        undefined,
        owner,
      );
      // Provider-native subagents belong to the run that is already draining.
      yield* guardThreadAdmissionFences(
        sql,
        [taskEvent(ENGINEER, "task:native", "provider_native")],
        [],
        undefined,
        owner,
      );
      // A message it sends to a thread that already ran is not an admission it owns.
      yield* insertPriorRun(sql, SUPERVISOR);
      yield* guardThreadAdmissionFences(
        sql,
        [runCreated(SUPERVISOR, now, 2), messageEvent(SUPERVISOR, ENGINEER)],
        [],
      );

      // Archiving closes its cohorts, so it waits while the root owes a delegated result.
      assert.strictEqual(
        yield* fenced(
          guardThreadAdmissionFences(sql, [], [], undefined, { archiveThreadId: ENGINEER }),
        ),
        ENGINEER,
      );
      yield* upsertTask(sql, "task:existing", ENGINEER, "completed", "delivered");
      yield* guardThreadAdmissionFences(sql, [], [], undefined, { archiveThreadId: ENGINEER });
      // Archiving an unfenced thread is untouched.
      yield* upsertTask(sql, "task:worker-owned", WORKER, "running", null);
      yield* guardThreadAdmissionFences(sql, [], [], undefined, { archiveThreadId: WORKER });
    }).pipe(Effect.provide(SqlitePersistence.layerMemory)),
  );

  it.effect("holds a fenced root's provider turns in the outbox without blocking its Stop", () =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      const outbox = yield* EffectOutbox.EffectOutboxV2;
      yield* seedThread(sql, ENGINEER);
      const enqueue = (
        id: string,
        threadId: ThreadId,
        request: PendingOrchestrationEffectV2["request"],
      ) => outbox.enqueue([{ id, commandId: CommandId.make(`cmd:${id}`), threadId, request }]);
      yield* sql.withTransaction(setThreadAdmissionFence(sql, { ...FENCE, state: "drain_only" }));
      yield* enqueue("effect:a-start", ENGINEER, {
        type: "provider-turn.start",
        runId: RunId.make("run:held"),
      });
      yield* enqueue("effect:b-continue", ENGINEER, {
        type: "provider-runtime.continue",
        sourceRunId: RunId.make("run:held"),
      });
      yield* enqueue("effect:c-interrupt", ENGINEER, {
        type: "provider-turn.interrupt",
        providerSessionId: ProviderSessionId.make("session:engineer"),
        providerThreadId: ProviderThreadId.make("provider-thread:engineer"),
        providerTurnId: ProviderTurnId.make("provider-turn:engineer"),
      });
      yield* enqueue("effect:d-worker-start", WORKER, {
        type: "provider-turn.start",
        runId: RunId.make("run:worker"),
      });

      const claimAll = Effect.gen(function* () {
        const claimed: Array<string> = [];
        while (true) {
          const next = yield* outbox.claimNext({ workerId: "worker:test" });
          if (Option.isNone(next)) return claimed;
          claimed.push(next.value.id);
          yield* outbox.succeed({ effectId: next.value.id, workerId: "worker:test" });
        }
      });
      assert.deepStrictEqual((yield* claimAll).toSorted(), [
        "effect:c-interrupt",
        "effect:d-worker-start",
      ]);
      assert.isTrue(Option.isNone(yield* outbox.nextClaimableAt));
      assert.strictEqual((yield* readThreadAdmissionFence(sql, ENGINEER)).unsettledEffectCount, 2);

      yield* sql.withTransaction(setThreadAdmissionFence(sql, { ...FENCE, state: "cleared" }));
      assert.deepStrictEqual(yield* claimAll, ["effect:a-start", "effect:b-continue"]);
    }).pipe(
      Effect.provide(EffectOutbox.layer.pipe(Layer.provideMerge(SqlitePersistence.layerMemory))),
    ),
  );
});
