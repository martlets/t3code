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

import * as SqlitePersistence from "../persistence/Sqlite.ts";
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
      // Lifting a fence that is not there is a no-op, so a retried lift succeeds.
      assert.isNull((yield* setThreadAdmissionFence(sql, { ...FENCE, state: "cleared" })).fence);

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
        assert.strictEqual(
          yield* refusal(setThreadAdmissionFence(sql, { ...other, state: "cleared" })),
          "conflict",
        );
      }

      const cleared = yield* setThreadAdmissionFence(sql, { ...FENCE, state: "cleared" });
      assert.isNull(cleared.fence);
      yield* guardThreadAdmissionFences(sql, [runCreated(ENGINEER, now)], []);

      yield* setThreadAdmissionFence(sql, { ...FENCE, state: "drain_only" });
      const retired = yield* setThreadAdmissionFence(sql, { ...FENCE, state: "retired" });
      assert.strictEqual(retired.fence?.state, "retired");
      assert.strictEqual(
        (yield* setThreadAdmissionFence(sql, { ...FENCE, state: "retired" })).fence?.state,
        "retired",
      );
      assert.strictEqual(
        yield* refusal(setThreadAdmissionFence(sql, { ...FENCE, state: "drain_only" })),
        "retired",
      );
      assert.strictEqual(
        yield* refusal(setThreadAdmissionFence(sql, { ...FENCE, state: "cleared" })),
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
});
