import { assert, it } from "@effect/vitest";
import {
  CommandId,
  ContextTransferId,
  EventId,
  MessageId,
  NodeId,
  type OrchestrationV2AppThread,
  type OrchestrationV2Run,
  ProjectId,
  ProviderDriverKind,
  ProviderInstanceId,
  ProviderSessionId,
  ProviderThreadId,
  ProviderTurnId,
  RunAttemptId,
  RunId,
  RuntimeRequestId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as SqlClient from "effect/sql/SqlClient";
import * as Tracer from "effect/Tracer";

import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ServerSettings from "../serverSettings.ts";
import { CodexProviderCapabilitiesV2 } from "./Adapters/CodexAdapterV2.ts";
import * as EffectOutbox from "./EffectOutbox.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as EventSink from "./EventSink.ts";
import * as EventStore from "./EventStore.ts";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as ProviderRuntimeRecovery from "./ProviderRuntimeRecoveryService.ts";
import { restartContinuationRun } from "./RestartContinuation.ts";

const layerTest = Layer.mergeAll(ProjectionStore.layer, EffectOutbox.layer).pipe(
  Layer.provideMerge(SqlitePersistence.layerMemory),
);
const layerRecoveryTest = ProviderRuntimeRecovery.layer.pipe(
  Layer.provideMerge(
    EventSink.layer.pipe(
      Layer.provideMerge(
        Layer.mergeAll(
          EventStore.layer,
          ProjectionStore.layer,
          EffectOutbox.layer,
          IdAllocator.layer,
        ).pipe(Layer.provideMerge(SqlitePersistence.layerMemory)),
      ),
    ),
  ),
  Layer.provide(ServerSettings.layerTest()),
);
const providerInstanceId = ProviderInstanceId.make("codex");
const modelSelection = { instanceId: providerInstanceId, model: "gpt-5.4" };
const driver = ProviderDriverKind.make("codex");

const createThread = Effect.fn(function* (
  name: string,
  overrides: Partial<OrchestrationV2AppThread> = {},
) {
  const projections = yield* ProjectionStore.ProjectionStoreV2;
  const now = yield* DateTime.now;
  const threadId = ThreadId.make(`thread:recovery:${name}`);
  const thread: OrchestrationV2AppThread = {
    createdBy: "user",
    creationSource: "web",
    id: threadId,
    projectId: ProjectId.make("project:recovery"),
    title: name,
    providerInstanceId,
    modelSelection,
    runtimeMode: "full-access",
    interactionMode: "default",
    branch: null,
    worktreePath: null,
    activeProviderThreadId: null,
    lineage: { parentThreadId: null, relationshipToParent: null, rootThreadId: threadId },
    forkedFrom: null,
    createdAt: now,
    updatedAt: now,
    archivedAt: null,
    settledOverride: null,
    settledAt: null,
    lastVisitedAt: null,
    deletedAt: null,
    ...overrides,
  };
  yield* projections.apply({
    id: EventId.make(`event:${threadId}:created`),
    type: "thread.created",
    threadId,
    occurredAt: now,
    payload: thread,
  });
  return threadId;
});

const createRun = Effect.fn(function* (
  threadId: ThreadId,
  status: OrchestrationV2Run["status"],
  overrides: Partial<OrchestrationV2Run> = {},
) {
  const projections = yield* ProjectionStore.ProjectionStoreV2;
  const now = yield* DateTime.now;
  const ordinal = overrides.ordinal ?? 1;
  const runId = RunId.make(`run:${threadId}:${ordinal}`);
  yield* projections.apply({
    id: EventId.make(`event:${runId}:created`),
    type: "run.created",
    threadId,
    runId,
    occurredAt: now,
    payload: {
      id: runId,
      threadId,
      ordinal,
      providerInstanceId,
      modelSelection,
      providerThreadId: null,
      userMessageId: MessageId.make(`message:${runId}`),
      rootNodeId: null,
      activeAttemptId: null,
      status,
      requestedAt: now,
      startedAt: now,
      completedAt: status === "completed" ? now : null,
      checkpointId: null,
      contextHandoffId: null,
      ...overrides,
    },
  });
  return runId;
});

it.effect.each(["startup", "shutdown"] as const)(
  "%s cancels queued buffered wakes and holds durable messages",
  (trigger) =>
    Effect.gen(function* () {
      const projections = yield* ProjectionStore.ProjectionStoreV2;
      const recovery = yield* ProviderRuntimeRecovery.ProviderRuntimeRecoveryService;
      const now = yield* DateTime.now;
      const bufferedThreads = [] as ThreadId[];
      const durableThreads = [] as ThreadId[];
      for (const kind of ["buffered", "user", "notification", "delegated"] as const) {
        const threadId = yield* createThread(`wake:${trigger}:${kind}`);
        const buffered = kind === "buffered";
        (buffered ? bufferedThreads : durableThreads).push(threadId);
        const messageId = MessageId.make(`message:${threadId}`);
        const runId = yield* createRun(threadId, "queued", {
          userMessageId: messageId,
          startedAt: null,
          queuePosition: 1,
        });
        yield* createRun(threadId, "completed", { ordinal: 2 });
        yield* projections.apply({
          id: EventId.make(`message:${threadId}`),
          type: "message.updated",
          threadId,
          runId,
          occurredAt: now,
          payload: {
            id: messageId,
            threadId,
            runId,
            nodeId: null,
            role: "user",
            text: "Queued work",
            attachments: [],
            streaming: false,
            createdAt: now,
            updatedAt: now,
            createdBy: kind === "user" ? "user" : "agent",
            creationSource: buffered ? "provider" : "server",
            ...(kind === "user" || kind === "delegated"
              ? {}
              : {
                  notification: {
                    source: { kind: "background_task" as const },
                    outcome: "updated" as const,
                    summary: "Background activity updated",
                  },
                }),
            ...(kind === "delegated"
              ? { delegatedCompletion: { parentRunId: runId, generation: 1, taskIds: [] } }
              : {}),
          },
        });
      }
      assert.deepEqual(
        new Set(yield* projections.getRecoveryThreadIds("runtime")),
        new Set([...bufferedThreads, ...durableThreads]),
      );
      const summary = yield* recovery.reconcile(trigger);
      assert.equal(summary.terminalizedRuns, 1);
      for (const threadId of bufferedThreads) {
        const projection = yield* projections.getThreadProjection(threadId);
        assert.equal(projection.runs[0]?.status, "cancelled");
        assert.isNotNull(projection.runs[0]?.completedAt);
        assert.isNull(projection.runs[0]?.queuePosition);
        assert.equal(projection.runs[1]?.status, "completed");
      }
      for (const threadId of durableThreads) {
        const projection = yield* projections.getThreadProjection(threadId);
        assert.equal(projection.runs[0]?.status, "queued");
        assert.isTrue(projection.runs[0]?.queueHeld);
      }
      assert.deepEqual(yield* projections.getRecoveryThreadIds("runtime"), []);
    }).pipe(Effect.provide(layerRecoveryTest)),
);

it.effect("stops a session its thread detached, which kept its live status", () =>
  Effect.gen(function* () {
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    const recovery = yield* ProviderRuntimeRecovery.ProviderRuntimeRecoveryService;
    const now = yield* DateTime.now;
    const threadId = yield* createThread("detached-session");
    const providerSessionId = ProviderSessionId.make("session:recovery:detached");
    yield* projections.apply({
      id: EventId.make("event:recovery:detached-session:attached"),
      type: "provider-session.attached",
      threadId,
      driver,
      providerInstanceId,
      occurredAt: now,
      payload: {
        id: providerSessionId,
        driver,
        providerInstanceId,
        status: "ready",
        cwd: "/workspace",
        model: modelSelection.model,
        capabilities: CodexProviderCapabilitiesV2,
        createdAt: now,
        updatedAt: now,
        lastError: null,
      },
    });
    yield* projections.apply({
      id: EventId.make("event:recovery:detached-session:detached"),
      type: "provider-session.detached",
      threadId,
      driver,
      providerInstanceId,
      occurredAt: now,
      payload: { providerSessionId, detachedAt: now, reason: "Thread settled." },
    });
    assert.deepEqual(yield* projections.getRecoveryThreadIds("runtime"), [threadId]);

    const summary = yield* recovery.reconcile("startup");

    assert.equal(summary.stoppedSessions, 1);
    const sql = yield* SqlClient.SqlClient;
    const rows = yield* sql<{ readonly status: string }>`
      SELECT status FROM orchestration_v2_projection_provider_sessions
      WHERE provider_session_id = ${providerSessionId}
    `;
    assert.deepEqual(rows, [{ status: "stopped" }]);
    assert.deepEqual(yield* projections.getRecoveryThreadIds("runtime"), []);
  }).pipe(Effect.provide(layerRecoveryTest)),
);

it.effect("selects unfinished recovery work without reading settled thread histories", () =>
  Effect.gen(function* () {
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    const outbox = yield* EffectOutbox.EffectOutboxV2;
    const sql = yield* SqlClient.SqlClient;
    const now = yield* DateTime.now;
    for (let index = 0; index < 600; index += 1) {
      yield* createRun(yield* createThread(`settled-${index}`), "completed");
    }
    const queued = yield* createThread("queued");
    const archived = yield* createThread("archived", { archivedAt: now });
    const deleted = yield* createThread("deleted", { deletedAt: now });
    const blocked = yield* createThread("blocked");
    yield* createRun(queued, "completed");
    for (const threadId of [queued, archived, deleted, blocked]) {
      yield* createRun(threadId, "queued", threadId === queued ? { ordinal: 2 } : {});
    }
    yield* createRun(blocked, "waiting", { ordinal: 2 });
    const background = yield* createThread("background");
    yield* createRun(background, "completed");
    yield* projections.apply({
      id: EventId.make("event:recovery:background"),
      type: "turn-item.updated",
      threadId: background,
      occurredAt: now,
      payload: {
        id: TurnItemId.make("item:recovery:background"),
        threadId: background,
        runId: null,
        nodeId: null,
        providerThreadId: null,
        providerTurnId: null,
        nativeItemRef: null,
        parentItemId: null,
        ordinal: 1,
        type: "dynamic_tool",
        status: "waiting",
        title: null,
        startedAt: now,
        completedAt: null,
        updatedAt: now,
        toolName: "background",
        input: null,
        output: null,
      },
    });
    const outboxOnly = yield* createThread("outbox-only");
    yield* outbox.enqueue([
      {
        id: "effect:recovery:outbox-only",
        commandId: CommandId.make("command:recovery:outbox-only"),
        threadId: outboxOnly,
        request: { type: "provider-turn.start", runId: RunId.make("run:outbox-only") },
      },
    ]);
    const requestOnly = yield* createThread("request-only");
    yield* projections.apply({
      id: EventId.make("event:recovery:request-only"),
      type: "runtime-request.updated",
      threadId: requestOnly,
      occurredAt: now,
      payload: {
        id: RuntimeRequestId.make("request:recovery:pending"),
        nodeId: NodeId.make("node:recovery:request"),
        providerTurnId: null,
        nativeRequestRef: null,
        kind: "user_input",
        status: "pending",
        responseCapability: { type: "not_resumable", reason: "Process stopped" },
        createdAt: now,
        resolvedAt: null,
      },
    });
    const delivery = yield* createThread("delivery", { archivedAt: now });
    yield* createRun(delivery, "completed", {
      delegatedCompletion: {
        disposition: "open",
        nextGeneration: 2,
        delivery: { generation: 1, messageId: MessageId.make("message:delivery"), taskIds: [] },
      },
    });

    yield* sql`
      UPDATE orchestration_v2_projection_runs SET payload_json = '{broken'
      WHERE thread_id = ${ThreadId.make("thread:recovery:settled-599")}
    `;
    yield* sql`
      UPDATE orchestration_v2_projection_runs SET payload_json = '{broken'
      WHERE thread_id = ${queued} AND ordinal = 1
    `;
    assert.deepEqual(yield* projections.getRecoveryThreadIds("queued-runs"), [queued]);
    assert.deepEqual(
      new Set(yield* projections.getRecoveryThreadIds("runtime")),
      new Set([queued, archived, blocked, background, outboxOnly, requestOnly]),
    );
    assert.deepEqual(yield* projections.getRecoveryThreadIds("delegated-completions"), [delivery]);
    assert.deepEqual(yield* projections.getRecoveryThreadIds("subagent-results"), []);
    const recoveryState = yield* projections.getRuntimeRecoveryProjection(queued);
    assert.deepEqual(
      recoveryState.runs.map((run) => run.id),
      [RunId.make(`run:${queued}:2`)],
    );
    assert.deepEqual(yield* projections.getUnreadableThreadIds(), [
      queued,
      ThreadId.make("thread:recovery:settled-599"),
    ]);
  }).pipe(Effect.provide(layerTest)),
);

it.effect("recovers terminal subagent results until their cross-thread transfer exists", () =>
  Effect.gen(function* () {
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    const sql = yield* SqlClient.SqlClient;
    const now = yield* DateTime.now;
    const parent = yield* createThread("subagent-parent");
    const children: Array<ThreadId> = [];
    for (const name of ["terminal", "archived", "deleted", "running", "held", "queued"]) {
      const child = yield* createThread(`subagent-${name}`, {
        lineage: { parentThreadId: parent, relationshipToParent: "subagent", rootThreadId: parent },
        forkedFrom: { type: "node", nodeId: NodeId.make(`node:${name}`) },
        archivedAt: name === "archived" ? now : null,
        deletedAt: name === "deleted" ? now : null,
      });
      yield* createRun(child, name === "running" ? "running" : "completed");
      if (name === "held" || name === "queued") {
        yield* createRun(child, "queued", {
          ordinal: 2,
          startedAt: null,
          ...(name === "held" ? { queueHeld: true } : {}),
        });
      }
      children.push(child);
    }
    const terminalChildren = new Set([children[0]!, children[1]!, children[4]!]);
    assert.deepEqual(
      new Set(yield* projections.getRecoveryThreadIds("subagent-results")),
      terminalChildren,
    );

    const completed = children[0]!;
    const transferId = ContextTransferId.make("transfer:recovery:subagent-result");
    yield* projections.apply({
      id: EventId.make("event:recovery:subagent-result"),
      type: "context-transfer.created",
      threadId: parent,
      occurredAt: now,
      payload: {
        id: transferId,
        type: "subagent_result",
        sourceThreadId: completed,
        targetThreadId: parent,
        sourcePoint: { threadId: completed },
        basePoint: null,
        sourceProviderInstanceId: providerInstanceId,
        targetProviderInstanceId: providerInstanceId,
        targetRunId: null,
        status: "pending",
        resolution: null,
        createdBy: "system",
        error: null,
        createdAt: now,
        updatedAt: now,
        consumedAt: null,
      },
    });
    const archivedChild = children[1];
    assert.isDefined(archivedChild);
    assert.deepEqual(
      new Set(yield* projections.getRecoveryThreadIds("subagent-results")),
      new Set([archivedChild, children[4]!]),
    );
    assert.deepEqual(yield* projections.getUnreadableThreadIds(), []);
    yield* sql`
      UPDATE orchestration_v2_projection_context_transfers SET payload_json = '{}'
      WHERE context_transfer_id = ${transferId}
    `;
    assert.deepEqual(
      new Set(yield* projections.getUnreadableThreadIds()),
      new Set([parent, completed]),
    );
  }).pipe(Effect.provide(layerTest)),
);

it.effect("recovers only recorded follow-up results with SQLite projections", () =>
  Effect.gen(function* () {
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    const now = yield* DateTime.now;
    const parent = yield* createThread("followup-parent");
    const child = yield* createThread("followup-child", {
      lineage: { parentThreadId: parent, relationshipToParent: "subagent", rootThreadId: parent },
      forkedFrom: { type: "node", nodeId: NodeId.make("node:original") },
    });
    const originalRunId = yield* createRun(child, "completed");
    yield* projections.apply({
      id: EventId.make("event:original-result"),
      type: "context-transfer.created",
      threadId: parent,
      occurredAt: now,
      payload: {
        id: ContextTransferId.make("transfer:original-result"),
        type: "subagent_result",
        sourceThreadId: child,
        targetThreadId: parent,
        sourcePoint: { threadId: child, runId: originalRunId },
        basePoint: null,
        sourceProviderInstanceId: providerInstanceId,
        targetProviderInstanceId: providerInstanceId,
        targetRunId: null,
        status: "pending",
        resolution: null,
        createdBy: "system",
        error: null,
        createdAt: now,
        updatedAt: now,
        consumedAt: null,
      },
    });
    yield* createRun(child, "completed", { ordinal: 2 });
    assert.deepEqual(yield* projections.getRecoveryThreadIds("subagent-results"), []);
    const taskId = NodeId.make("node:followup");
    yield* createRun(child, "completed", { ordinal: 3, delegatedTaskId: taskId });
    yield* createRun(child, "running", { ordinal: 4 });
    const task = {
      id: taskId,
      threadId: parent,
      runId: null,
      parentNodeId: NodeId.make("node:parent"),
      origin: "app_owned" as const,
      createdBy: "agent" as const,
      driver,
      providerInstanceId,
      providerThreadId: null,
      childThreadId: child,
      nativeTaskRef: null,
      prompt: "Check the follow-up.",
      title: null,
      model: null,
      status: "running" as const,
      result: null,
      startedAt: now,
      completedAt: null,
      updatedAt: now,
    };
    yield* projections.apply({
      id: EventId.make("event:followup-task"),
      type: "subagent.updated",
      threadId: parent,
      occurredAt: now,
      payload: task,
    });
    assert.deepEqual(yield* projections.getRecoveryThreadIds("subagent-results"), [child]);
    yield* projections.apply({
      id: EventId.make("event:followup-settled"),
      type: "subagent.updated",
      threadId: parent,
      occurredAt: now,
      payload: { ...task, status: "completed", result: "Follow-up result.", completedAt: now },
    });
    assert.deepEqual(yield* projections.getRecoveryThreadIds("subagent-results"), []);
  }).pipe(Effect.provide(layerTest)),
);

it.effect("includes shared sessions and provider-owned background rosters in recovery", () =>
  Effect.gen(function* () {
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    const now = yield* DateTime.now;
    const first = yield* createThread("shared-first");
    const second = yield* createThread("shared-second", { archivedAt: now });
    const providerSessionId = ProviderSessionId.make("session:recovery:shared");
    for (const threadId of [first, second]) {
      yield* projections.apply({
        id: EventId.make(`event:${threadId}:session`),
        type: "provider-session.attached",
        threadId,
        driver,
        providerInstanceId,
        occurredAt: now,
        payload: {
          id: providerSessionId,
          driver,
          providerInstanceId,
          status: "ready",
          cwd: "/workspace",
          model: modelSelection.model,
          capabilities: CodexProviderCapabilitiesV2,
          createdAt: now,
          updatedAt: now,
          lastError: null,
        },
      });
    }
    const roster = yield* createThread("roster");
    yield* projections.apply({
      id: EventId.make("event:recovery:roster"),
      type: "provider-thread.updated",
      threadId: roster,
      driver,
      providerInstanceId,
      occurredAt: now,
      payload: {
        id: ProviderThreadId.make("provider-thread:recovery:roster"),
        appThreadId: roster,
        ownerNodeId: null,
        driver,
        providerInstanceId,
        providerSessionId: null,
        nativeThreadRef: null,
        nativeConversationHeadRef: null,
        status: "idle",
        firstRunOrdinal: null,
        lastRunOrdinal: null,
        handoffIds: [],
        forkedFrom: null,
        createdAt: now,
        updatedAt: now,
        pendingBackgroundTasks: [
          { taskId: "background", description: "Still running", kind: "command" },
        ],
      },
    });
    const prepared = yield* createThread("prepared-continuation");
    const preparedSessionId = ProviderSessionId.make("session:recovery:prepared");
    const preparedProviderThreadId = ProviderThreadId.make("provider-thread:recovery:prepared");
    yield* projections.apply({
      id: EventId.make("event:recovery:prepared-session"),
      type: "provider-session.attached",
      threadId: prepared,
      driver,
      providerInstanceId,
      occurredAt: now,
      payload: {
        id: preparedSessionId,
        driver,
        providerInstanceId,
        status: "stopped",
        cwd: "/workspace",
        model: modelSelection.model,
        capabilities: CodexProviderCapabilitiesV2,
        createdAt: now,
        updatedAt: now,
        lastError: null,
      },
    });
    yield* projections.apply({
      id: EventId.make("event:recovery:prepared-thread"),
      type: "provider-thread.updated",
      threadId: prepared,
      driver,
      providerInstanceId,
      occurredAt: now,
      payload: {
        id: preparedProviderThreadId,
        appThreadId: prepared,
        ownerNodeId: null,
        driver,
        providerInstanceId,
        providerSessionId: preparedSessionId,
        nativeThreadRef: { driver, nativeId: "native:prepared", strength: "strong" },
        nativeConversationHeadRef: null,
        status: "idle",
        firstRunOrdinal: 1,
        lastRunOrdinal: 1,
        handoffIds: [],
        forkedFrom: null,
        createdAt: now,
        updatedAt: now,
        pendingBackgroundTasks: [],
      },
    });
    const preparedRunId = yield* createRun(prepared, "starting", {
      providerThreadId: preparedProviderThreadId,
      restartContinuationOfRunId: RunId.make("run:recovery:source"),
    });
    assert.deepEqual(
      new Set(yield* projections.getRecoveryThreadIds("runtime")),
      new Set([first, second, roster, prepared]),
    );
    const preparedState = yield* projections.getRuntimeRecoveryProjection(prepared);
    assert.deepEqual(
      preparedState.providerSessions.map((session) => session.id),
      [preparedSessionId],
    );
    assert.equal(restartContinuationRun(preparedState, yield* DateTime.now)?.id, preparedRunId);
    assert.deepEqual(yield* projections.getUnreadableThreadIds(), []);
    const sql = yield* SqlClient.SqlClient;
    yield* sql`
      UPDATE orchestration_v2_projection_provider_sessions SET payload_json = '{}'
      WHERE provider_session_id = ${providerSessionId}
    `;
    assert.deepEqual(
      new Set(yield* projections.getUnreadableThreadIds()),
      new Set([first, second]),
    );
  }).pipe(Effect.provide(layerTest)),
);

it.effect("reads the run that owns a background roster, not a queued or resumed one", () =>
  Effect.gen(function* () {
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    const now = yield* DateTime.now;
    const withRoster = Effect.fn(function* (threadId: ThreadId) {
      yield* projections.apply({
        id: EventId.make(`event:${threadId}:roster`),
        type: "provider-thread.updated",
        threadId,
        driver,
        providerInstanceId,
        occurredAt: now,
        payload: {
          id: ProviderThreadId.make(`provider-thread:${threadId}`),
          appThreadId: threadId,
          ownerNodeId: null,
          driver,
          providerInstanceId,
          providerSessionId: null,
          nativeThreadRef: null,
          nativeConversationHeadRef: null,
          status: "idle",
          firstRunOrdinal: null,
          lastRunOrdinal: null,
          handoffIds: [],
          forkedFrom: null,
          createdAt: now,
          updatedAt: now,
          pendingBackgroundTasks: [
            { taskId: "background", description: "Still running", kind: "command" },
          ],
        },
      });
    });
    const runIds = (threadId: ThreadId) =>
      projections
        .getRuntimeRecoveryProjection(threadId)
        .pipe(Effect.map((state) => state.runs.map((run) => run.id)));
    const settled = yield* createThread("roster-before-queue");
    const settledRun = yield* createRun(settled, "completed", {
      providerThreadId: ProviderThreadId.make(`provider-thread:${settled}`),
    });
    const queuedRun = yield* createRun(settled, "queued", { ordinal: 2, completedAt: null });
    yield* withRoster(settled);
    assert.deepEqual(yield* runIds(settled), [settledRun, queuedRun]);
    const resumed = yield* createThread("roster-after-resume");
    const resumedRun = yield* createRun(resumed, "completed", {
      providerThreadId: ProviderThreadId.make(`provider-thread:${resumed}`),
      completedAt: DateTime.makeUnsafe("2026-10-03T10:05:00.000Z"),
    });
    const continuationRun = yield* createRun(resumed, "completed", {
      providerThreadId: ProviderThreadId.make(`provider-thread:${resumed}`),
      ordinal: 2,
      completedAt: DateTime.makeUnsafe("2026-10-03T10:00:00.000Z"),
    });
    yield* withRoster(resumed);
    assert.deepEqual(yield* runIds(resumed), [resumedRun, continuationRun]);
    const quiet = yield* createThread("no-roster-before-queue");
    yield* createRun(quiet, "completed");
    const quietQueued = yield* createRun(quiet, "queued", { ordinal: 2, completedAt: null });
    assert.deepEqual(yield* runIds(quiet), [quietQueued]);
  }).pipe(Effect.provide(layerTest)),
);

it.effect("wakes the run whose subagent lost its shell, past a wake cut before it started", () =>
  Effect.gen(function* () {
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    const recovery = yield* ProviderRuntimeRecovery.ProviderRuntimeRecoveryService;
    const sql = yield* SqlClient.SqlClient;
    const now = yield* DateTime.now;
    const threadId = yield* createThread("subagent-shell");
    const providerThreadId = ProviderThreadId.make(`provider-thread:${threadId}`);
    const providerSessionId = ProviderSessionId.make(`session:${threadId}`);
    yield* projections.apply({
      id: EventId.make(`event:${threadId}:session`),
      type: "provider-session.attached",
      threadId,
      driver,
      providerInstanceId,
      occurredAt: now,
      payload: {
        id: providerSessionId,
        driver,
        providerInstanceId,
        status: "ready",
        cwd: "/workspace",
        model: modelSelection.model,
        capabilities: CodexProviderCapabilitiesV2,
        createdAt: now,
        updatedAt: now,
        lastError: null,
      },
    });
    const settledRun = yield* createRun(threadId, "completed", { providerThreadId });
    yield* createRun(threadId, "starting", {
      ordinal: 2,
      providerThreadId,
      startedAt: null,
      completedAt: null,
    });
    yield* projections.apply({
      id: EventId.make(`event:${threadId}:roster`),
      type: "provider-thread.updated",
      threadId,
      driver,
      providerInstanceId,
      occurredAt: now,
      payload: {
        id: providerThreadId,
        appThreadId: threadId,
        ownerNodeId: null,
        driver,
        providerInstanceId,
        providerSessionId,
        nativeThreadRef: { driver, nativeId: "native-thread", strength: "strong" },
        nativeConversationHeadRef: null,
        status: "idle",
        firstRunOrdinal: 1,
        lastRunOrdinal: 2,
        handoffIds: [],
        forkedFrom: null,
        createdAt: now,
        updatedAt: now,
        pendingBackgroundTasks: [
          { taskId: "shell", description: "sleep 150", kind: "command", parentTaskId: "agent" },
        ],
      },
    });

    yield* recovery.reconcile("startup");

    const effects = yield* sql<{ readonly effect_id: string }>`
      SELECT effect_id FROM orchestration_v2_effect_outbox WHERE thread_id = ${threadId}
    `;
    assert.deepEqual(effects, [{ effect_id: `effect:restart-continuation:${settledRun}` }]);
    const projection = yield* projections.getThreadProjection(threadId);
    assert.deepEqual(projection.runs[0]?.restartCancelledBackgroundWork, [
      { kind: "subagent", label: "sleep 150 (subagent agent)", id: "agent" },
    ]);
  }).pipe(Effect.provide(layerRecoveryTest)),
);

it.effect("wakes a settled run whose native subagent ran on its own provider thread", () =>
  Effect.gen(function* () {
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    const recovery = yield* ProviderRuntimeRecovery.ProviderRuntimeRecoveryService;
    const sql = yield* SqlClient.SqlClient;
    const now = yield* DateTime.now;
    const threadId = yield* createThread("native-subagent");
    const parentProviderThreadId = ProviderThreadId.make(`provider-thread:${threadId}`);
    const childProviderThreadId = ProviderThreadId.make(`provider-thread:${threadId}:child`);
    const providerSessionId = ProviderSessionId.make(`session:${threadId}`);
    const subagentId = NodeId.make(`node:${threadId}:subagent`);
    // An older thread on the same Codex session is recovered first and stops it.
    const sibling = yield* createThread("a-shared-session");
    yield* createRun(sibling, "completed");
    for (const boundThreadId of [sibling, threadId]) {
      yield* projections.apply({
        id: EventId.make(`event:${boundThreadId}:session`),
        type: "provider-session.attached",
        threadId: boundThreadId,
        driver,
        providerInstanceId,
        occurredAt: now,
        payload: {
          id: providerSessionId,
          driver,
          providerInstanceId,
          status: "ready",
          cwd: "/workspace",
          model: modelSelection.model,
          capabilities: CodexProviderCapabilitiesV2,
          createdAt: now,
          updatedAt: now,
          lastError: null,
        },
      });
    }
    const settledRun = yield* createRun(threadId, "completed", {
      providerThreadId: parentProviderThreadId,
    });
    for (const [id, nativeId] of [
      [parentProviderThreadId, "native-thread"],
      [childProviderThreadId, "agent-thread"],
    ] as const) {
      yield* projections.apply({
        id: EventId.make(`event:${id}`),
        type: "provider-thread.updated",
        threadId,
        driver,
        providerInstanceId,
        occurredAt: now,
        payload: {
          id,
          appThreadId:
            id === parentProviderThreadId ? threadId : ThreadId.make(`${threadId}:child`),
          ownerNodeId: null,
          driver,
          providerInstanceId,
          providerSessionId,
          nativeThreadRef: { driver, nativeId, strength: "strong" },
          nativeConversationHeadRef: null,
          status: "idle",
          firstRunOrdinal: id === parentProviderThreadId ? 1 : null,
          lastRunOrdinal: id === parentProviderThreadId ? 1 : null,
          handoffIds: [],
          forkedFrom: null,
          createdAt: now,
          updatedAt: now,
        },
      });
    }
    const subagent = {
      threadId,
      runId: settledRun,
      origin: "provider_native",
      driver,
      providerInstanceId,
      childThreadId: null,
      prompt: "audit src",
      status: "running",
      result: null,
      startedAt: now,
      completedAt: null,
      updatedAt: now,
    } as const;
    yield* projections.apply({
      id: EventId.make(`event:${threadId}:subagent`),
      type: "subagent.updated",
      threadId,
      occurredAt: now,
      payload: {
        ...subagent,
        id: subagentId,
        parentNodeId: NodeId.make(`node:${threadId}:root`),
        createdBy: "agent",
        providerThreadId: childProviderThreadId,
        nativeTaskRef: { driver, nativeId: "call_1:agent-thread", strength: "strong" },
        title: null,
        model: null,
      },
    });
    yield* projections.apply({
      id: EventId.make(`event:${threadId}:subagent-item`),
      type: "turn-item.updated",
      threadId,
      occurredAt: now,
      payload: {
        ...subagent,
        id: TurnItemId.make(`item:${threadId}:subagent`),
        nodeId: subagentId,
        providerThreadId: childProviderThreadId,
        providerTurnId: null,
        nativeItemRef: { driver, nativeId: "call_1:agent-thread", strength: "strong" },
        parentItemId: null,
        ordinal: 1,
        type: "subagent",
        title: "audit",
        subagentId,
      },
    });

    yield* recovery.reconcile("startup");

    const effects = yield* sql<{ readonly effect_id: string }>`
      SELECT effect_id FROM orchestration_v2_effect_outbox WHERE thread_id = ${threadId}
    `;
    assert.deepEqual(effects, [{ effect_id: `effect:restart-continuation:${settledRun}` }]);
    const projection = yield* projections.getThreadProjection(threadId);
    assert.deepEqual(projection.runs[0]?.restartCancelledBackgroundWork, [
      {
        kind: "subagent",
        label: "audit (id agent-thread)",
        id: TurnItemId.make(`item:${threadId}:subagent`),
      },
    ]);
  }).pipe(Effect.provide(layerRecoveryTest)),
);

it.effect("marks fork descendants unreadable when their source is missing or corrupt", () =>
  Effect.gen(function* () {
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    const sql = yield* SqlClient.SqlClient;
    const source = yield* createThread("source");
    const sourceRun = yield* createRun(source, "completed");
    const fork = yield* createThread("fork", {
      forkedFrom: { type: "run", threadId: source, runId: sourceRun },
    });
    const descendant = yield* createThread("descendant", {
      forkedFrom: { type: "run", threadId: fork, runId: RunId.make("run:fork") },
    });
    assert.deepEqual(yield* projections.getUnreadableThreadIds(), []);
    yield* sql`
      UPDATE orchestration_v2_projection_runs SET payload_json = '{}'
      WHERE run_id = ${sourceRun}
    `;
    assert.deepEqual(
      new Set(yield* projections.getUnreadableThreadIds()),
      new Set([source, fork, descendant]),
    );
    yield* sql`DELETE FROM orchestration_v2_projection_threads WHERE thread_id = ${source}`;
    assert.deepEqual(
      new Set(yield* projections.getUnreadableThreadIds()),
      new Set([fork, descendant]),
    );
  }).pipe(Effect.provide(layerTest)),
);

it.effect("startup ends the provider turn of a native child root it cancels", () =>
  Effect.gen(function* () {
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    const recovery = yield* ProviderRuntimeRecovery.ProviderRuntimeRecoveryService;
    const now = yield* DateTime.now;
    const parentThreadId = yield* createThread("native-child-root-turn-parent");
    const threadId = yield* createThread("native-child-root-turn");
    const rootNodeId = NodeId.make(`node:${threadId}:thread-root`);
    const providerThreadId = ProviderThreadId.make(`provider-thread:${threadId}`);
    const providerTurnId = ProviderTurnId.make(`provider-turn:${threadId}`);
    yield* projections.apply({
      id: EventId.make(`event:${threadId}:root`),
      type: "node.updated",
      threadId,
      nodeId: rootNodeId,
      driver,
      occurredAt: now,
      payload: {
        id: rootNodeId,
        threadId,
        runId: null,
        parentNodeId: null,
        rootNodeId,
        kind: "root_turn",
        status: "running",
        countsForRun: false,
        providerThreadId,
        providerTurnId,
        nativeItemRef: null,
        runtimeRequestId: null,
        checkpointScopeId: null,
        startedAt: now,
        completedAt: null,
      },
    });
    // A native subagent's turn belongs to no run attempt.
    yield* projections.apply({
      id: EventId.make(`event:${threadId}:provider-turn`),
      type: "provider-turn.updated",
      threadId,
      nodeId: rootNodeId,
      driver,
      occurredAt: now,
      payload: {
        id: providerTurnId,
        providerThreadId,
        nodeId: rootNodeId,
        runAttemptId: null,
        nativeTurnRef: null,
        ordinal: 1,
        status: "running",
        startedAt: now,
        completedAt: null,
      },
    });

    const subagentId = NodeId.make(`node:${parentThreadId}:subagent`);
    yield* projections.apply({
      id: EventId.make(`event:${parentThreadId}:subagent`),
      type: "subagent.updated",
      threadId: parentThreadId,
      occurredAt: now,
      payload: {
        id: subagentId,
        threadId: parentThreadId,
        runId: null,
        parentNodeId: NodeId.make(`node:${parentThreadId}:root`),
        origin: "provider_native",
        createdBy: "agent",
        driver,
        providerInstanceId,
        providerThreadId,
        childThreadId: threadId,
        nativeTaskRef: null,
        title: null,
        model: null,
        prompt: "sleep 300",
        status: "running",
        result: null,
        startedAt: now,
        completedAt: null,
        updatedAt: now,
      },
    });

    yield* recovery.reconcile("startup");

    const projection = yield* projections.getThreadProjection(threadId);
    assert.deepEqual(
      {
        root: projection.nodes.find((node) => node.id === rootNodeId)?.status,
        providerTurn: projection.providerTurns.find((turn) => turn.id === providerTurnId)?.status,
      },
      { root: "cancelled", providerTurn: "cancelled" },
      "a root startup recovery cancelled left its provider turn running",
    );
  }).pipe(Effect.provide(layerRecoveryTest)),
);

it.effect(
  "getRunDelegatedCompletionMessage enforces run-scoped ownership without scanning unrelated history",
  () =>
    Effect.gen(function* () {
      const projections = yield* ProjectionStore.ProjectionStoreV2;
      const sql = yield* SqlClient.SqlClient;
      const now = yield* DateTime.now;
      const threadId = yield* createThread("delegated-completion-ownership");
      const providerThreadId = ProviderThreadId.make("provider-thread:ownership");
      const parentRunId = yield* createRun(threadId, "completed", {
        ordinal: 1,
        delegatedCompletion: {
          disposition: "open",
          nextGeneration: 2,
          delivery: {
            generation: 1,
            messageId: MessageId.make("message:recovery:legacy-deliv"),
            taskIds: [NodeId.make("node:recovery:task-1")],
          },
        },
      });
      const legacyDeliveryMsgId = MessageId.make("message:recovery:legacy-deliv");
      const legacySteerMsgId = MessageId.make("message:recovery:legacy-steer");
      const legacyRoot1 = NodeId.make("node:recovery:legacy-root-1");
      const legacyRoot2 = NodeId.make("node:recovery:legacy-root-2");
      const legacyRunId = yield* createRun(threadId, "completed", {
        ordinal: 2,
        userMessageId: legacySteerMsgId,
      });
      const ownedDeliveryMsgId = MessageId.make("message:recovery:owned-deliv");
      const ownedSteerMsgId = MessageId.make("message:recovery:owned-steer");
      const mailboxSteerMsgId = MessageId.make("message:recovery:mailbox-steer");
      const ownedRunId = yield* createRun(threadId, "completed", {
        ordinal: 3,
        userMessageId: ownedSteerMsgId,
        delegatedCompletionDelivery: {
          parentRunId,
          generation: 1,
          messageId: ownedDeliveryMsgId,
        },
      });
      const directDeliveryMsgId = MessageId.make("message:recovery:direct-deliv");
      const directRunId = yield* createRun(threadId, "completed", {
        ordinal: 4,
        userMessageId: directDeliveryMsgId,
      });
      const ordinaryMsgId = MessageId.make("message:recovery:ordinary");
      const ordinaryRunId = yield* createRun(threadId, "completed", {
        ordinal: 5,
        userMessageId: ordinaryMsgId,
      });
      const stampedMissingRunId = yield* createRun(threadId, "completed", {
        ordinal: 6,
        userMessageId: MessageId.make("message:recovery:stamped-missing-steer"),
        delegatedCompletionDelivery: {
          parentRunId,
          generation: 1,
          messageId: MessageId.make("message:recovery:stamped-missing-deliv"),
        },
      });
      const piggybackedSteerPromptId = MessageId.make("message:recovery:piggybacked-steer-prompt");
      const piggybackedSteerMailId = MessageId.make("message:recovery:piggybacked-steer-mail");
      const piggybackedSteerRoot = NodeId.make("node:recovery:piggybacked-steer-root");
      const piggybackedSteerRunId = yield* createRun(threadId, "completed", {
        ordinal: 7,
        userMessageId: piggybackedSteerPromptId,
      });
      const piggybackedPromotedPromptId = MessageId.make(
        "message:recovery:piggybacked-promoted-prompt",
      );
      const piggybackedPromotedMailId = MessageId.make(
        "message:recovery:piggybacked-promoted-mail",
      );
      const piggybackedPromotedRoot = NodeId.make("node:recovery:piggybacked-promoted-root");
      const piggybackedPromotedRunId = yield* createRun(threadId, "completed", {
        ordinal: 8,
        userMessageId: piggybackedPromotedPromptId,
      });
      const restartedPiggybackedPromptId = MessageId.make(
        "message:recovery:restarted-piggybacked-prompt",
      );
      const restartedPiggybackedMailId = MessageId.make(
        "message:recovery:restarted-piggybacked-mail",
      );
      const restartedPiggybackedSteerId = MessageId.make(
        "message:recovery:restarted-piggybacked-steer",
      );
      const restartedPiggybackedRoot1 = NodeId.make("node:recovery:restarted-piggybacked-root-1");
      const restartedPiggybackedRoot2 = NodeId.make("node:recovery:restarted-piggybacked-root-2");
      const restartedPiggybackedRunId = yield* createRun(threadId, "completed", {
        ordinal: 9,
        userMessageId: restartedPiggybackedSteerId,
      });
      const restartedInitialPromptId = MessageId.make("message:recovery:restarted-initial-prompt");
      const restartedInitialMailId = MessageId.make("message:recovery:restarted-initial-mail");
      const restartedInitialSteerId = MessageId.make("message:recovery:restarted-initial-steer");
      const restartedInitialRoot1 = NodeId.make("node:recovery:restarted-initial-root-1");
      const restartedInitialRoot2 = NodeId.make("node:recovery:restarted-initial-root-2");
      const restartedInitialRunId = yield* createRun(threadId, "completed", {
        ordinal: 10,
        userMessageId: restartedInitialSteerId,
      });

      const putAttempt = (input: {
        readonly id: string;
        readonly runId: RunId;
        readonly attemptOrdinal: number;
        readonly rootNodeId: NodeId;
        readonly reason: "initial" | "steering_restart";
        readonly status: "superseded" | "completed";
      }) =>
        projections.apply({
          id: EventId.make(`event:attempt:${input.id}`),
          type: "run-attempt.created",
          threadId,
          runId: input.runId,
          nodeId: input.rootNodeId,
          occurredAt: now,
          payload: {
            id: RunAttemptId.make(`attempt:recovery:${input.id}`),
            runId: input.runId,
            attemptOrdinal: input.attemptOrdinal,
            rootNodeId: input.rootNodeId,
            providerInstanceId: ProviderInstanceId.make("codex"),
            providerThreadId,
            providerTurnId: null,
            reason: input.reason,
            status: input.status,
            startedAt: now,
            completedAt: now,
          },
        });

      let turnItemOrdinal = 1;
      const putUserTurnItem = (input: {
        readonly id: string;
        readonly runId: RunId;
        readonly nodeId: NodeId;
        readonly messageId: MessageId;
        readonly inputIntent: "turn_start" | "queued_turn" | "steer" | "promoted_queued_to_steer";
      }) =>
        projections.apply({
          id: EventId.make(`event:item:${input.id}`),
          type: "turn-item.updated",
          threadId,
          runId: input.runId,
          nodeId: input.nodeId,
          occurredAt: now,
          payload: {
            id: TurnItemId.make(`item:recovery:${input.id}`),
            threadId,
            runId: input.runId,
            nodeId: input.nodeId,
            providerThreadId,
            providerTurnId: null,
            nativeItemRef: null,
            parentItemId: null,
            ordinal: turnItemOrdinal++,
            status: "completed",
            title: null,
            startedAt: now,
            completedAt: now,
            updatedAt: now,
            type: "user_message",
            messageId: input.messageId,
            inputIntent: input.inputIntent,
            text: `item:${input.messageId}`,
            attachments: [],
            createdBy: "agent",
            creationSource: "server",
          },
        });

      const putMessage = (input: {
        readonly id: MessageId;
        readonly runId: RunId;
        readonly nodeId?: NodeId | null;
        readonly delegatedCompletion?: {
          readonly parentRunId: RunId;
          readonly generation: number;
          readonly taskIds: ReadonlyArray<NodeId>;
        };
      }) =>
        projections.apply({
          id: EventId.make(`event:msg:${input.id}`),
          type: "message.updated",
          threadId,
          runId: input.runId,
          ...(input.nodeId === undefined || input.nodeId === null ? {} : { nodeId: input.nodeId }),
          occurredAt: now,
          payload: {
            id: input.id,
            threadId,
            runId: input.runId,
            nodeId: input.nodeId ?? null,
            role: "user",
            text: `msg:${input.id}`,
            attachments: [],
            streaming: false,
            createdBy: "agent",
            creationSource: "server",
            createdAt: now,
            updatedAt: now,
            ...(input.delegatedCompletion === undefined
              ? {}
              : { delegatedCompletion: input.delegatedCompletion }),
          },
        });

      const sampleDelegatedCompletion = {
        parentRunId,
        generation: 1,
        taskIds: [NodeId.make("node:recovery:task-1")],
      };

      // Legacy pre-fix steering_restart delivery run (unstamped, initial attempt owns M_deliv).
      yield* putAttempt({
        id: "legacy-1",
        runId: legacyRunId,
        attemptOrdinal: 1,
        rootNodeId: legacyRoot1,
        reason: "initial",
        status: "superseded",
      });
      yield* putAttempt({
        id: "legacy-2",
        runId: legacyRunId,
        attemptOrdinal: 2,
        rootNodeId: legacyRoot2,
        reason: "steering_restart",
        status: "completed",
      });
      yield* putMessage({
        id: legacyDeliveryMsgId,
        runId: legacyRunId,
        nodeId: legacyRoot1,
        delegatedCompletion: sampleDelegatedCompletion,
      });
      yield* putMessage({ id: legacySteerMsgId, runId: legacyRunId, nodeId: legacyRoot2 });
      yield* putUserTurnItem({
        id: "legacy-steer",
        runId: legacyRunId,
        nodeId: legacyRoot2,
        messageId: legacySteerMsgId,
        inputIntent: "steer",
      });

      // Stamped delivery run with rewritten userMessageId and an extra piggybacked mailbox message.
      yield* putMessage({
        id: mailboxSteerMsgId,
        runId: ownedRunId,
        delegatedCompletion: {
          parentRunId,
          generation: 99,
          taskIds: [NodeId.make("node:recovery:task-other")],
        },
      });
      yield* putMessage({
        id: ownedDeliveryMsgId,
        runId: ownedRunId,
        delegatedCompletion: sampleDelegatedCompletion,
      });
      yield* putMessage({ id: ownedSteerMsgId, runId: ownedRunId });

      // Stamped delivery run whose stamped messageId is absent must NOT fall back to another message.
      yield* putMessage({
        id: MessageId.make("message:recovery:stamped-missing-piggyback"),
        runId: stampedMissingRunId,
        delegatedCompletion: sampleDelegatedCompletion,
      });

      // Direct un-restarted delivery run.
      yield* putMessage({
        id: directDeliveryMsgId,
        runId: directRunId,
        delegatedCompletion: sampleDelegatedCompletion,
      });

      // Plain ordinary run.
      yield* putMessage({ id: ordinaryMsgId, runId: ordinaryRunId });

      // Ordinary unstamped user turn carrying a piggybacked mailbox steer (inputIntent: "steer").
      yield* putAttempt({
        id: "piggybacked-steer-1",
        runId: piggybackedSteerRunId,
        attemptOrdinal: 1,
        rootNodeId: piggybackedSteerRoot,
        reason: "initial",
        status: "completed",
      });
      yield* putMessage({
        id: piggybackedSteerPromptId,
        runId: piggybackedSteerRunId,
        nodeId: piggybackedSteerRoot,
      });
      yield* putMessage({
        id: piggybackedSteerMailId,
        runId: piggybackedSteerRunId,
        nodeId: piggybackedSteerRoot,
        delegatedCompletion: sampleDelegatedCompletion,
      });
      yield* putUserTurnItem({
        id: "piggybacked-steer-mail",
        runId: piggybackedSteerRunId,
        nodeId: piggybackedSteerRoot,
        messageId: piggybackedSteerMailId,
        inputIntent: "steer",
      });

      // Ordinary unstamped user turn carrying a piggybacked mailbox steer (promoted_queued_to_steer).
      yield* putAttempt({
        id: "piggybacked-promoted-1",
        runId: piggybackedPromotedRunId,
        attemptOrdinal: 1,
        rootNodeId: piggybackedPromotedRoot,
        reason: "initial",
        status: "completed",
      });
      yield* putMessage({
        id: piggybackedPromotedPromptId,
        runId: piggybackedPromotedRunId,
        nodeId: piggybackedPromotedRoot,
      });
      yield* putMessage({
        id: piggybackedPromotedMailId,
        runId: piggybackedPromotedRunId,
        nodeId: piggybackedPromotedRoot,
        delegatedCompletion: sampleDelegatedCompletion,
      });
      yield* putUserTurnItem({
        id: "piggybacked-promoted-mail",
        runId: piggybackedPromotedRunId,
        nodeId: piggybackedPromotedRoot,
        messageId: piggybackedPromotedMailId,
        inputIntent: "promoted_queued_to_steer",
      });

      // Ordinary unstamped user turn with a piggybacked mailbox steer that later had a steering_restart.
      yield* putAttempt({
        id: "restarted-piggybacked-1",
        runId: restartedPiggybackedRunId,
        attemptOrdinal: 1,
        rootNodeId: restartedPiggybackedRoot1,
        reason: "initial",
        status: "superseded",
      });
      yield* putAttempt({
        id: "restarted-piggybacked-2",
        runId: restartedPiggybackedRunId,
        attemptOrdinal: 2,
        rootNodeId: restartedPiggybackedRoot2,
        reason: "steering_restart",
        status: "completed",
      });
      yield* putMessage({
        id: restartedPiggybackedPromptId,
        runId: restartedPiggybackedRunId,
        nodeId: restartedPiggybackedRoot1,
      });
      yield* putMessage({
        id: restartedPiggybackedMailId,
        runId: restartedPiggybackedRunId,
        nodeId: restartedPiggybackedRoot1,
        delegatedCompletion: sampleDelegatedCompletion,
      });
      yield* putMessage({
        id: restartedPiggybackedSteerId,
        runId: restartedPiggybackedRunId,
        nodeId: restartedPiggybackedRoot2,
      });
      yield* putUserTurnItem({
        id: "restarted-piggybacked-mail",
        runId: restartedPiggybackedRunId,
        nodeId: restartedPiggybackedRoot1,
        messageId: restartedPiggybackedMailId,
        inputIntent: "promoted_queued_to_steer",
      });
      yield* putUserTurnItem({
        id: "restarted-piggybacked-steer",
        runId: restartedPiggybackedRunId,
        nodeId: restartedPiggybackedRoot2,
        messageId: restartedPiggybackedSteerId,
        inputIntent: "steer",
      });

      // Ordinary unstamped steering_restarted run whose initial attempt started with a normal
      // user prompt (turn_start) must reject another delegatedCompletion message on that node.
      yield* putAttempt({
        id: "restarted-initial-1",
        runId: restartedInitialRunId,
        attemptOrdinal: 1,
        rootNodeId: restartedInitialRoot1,
        reason: "initial",
        status: "superseded",
      });
      yield* putAttempt({
        id: "restarted-initial-2",
        runId: restartedInitialRunId,
        attemptOrdinal: 2,
        rootNodeId: restartedInitialRoot2,
        reason: "steering_restart",
        status: "completed",
      });
      yield* putMessage({
        id: restartedInitialPromptId,
        runId: restartedInitialRunId,
        nodeId: restartedInitialRoot1,
      });
      yield* putUserTurnItem({
        id: "restarted-initial-prompt",
        runId: restartedInitialRunId,
        nodeId: restartedInitialRoot1,
        messageId: restartedInitialPromptId,
        inputIntent: "turn_start",
      });
      yield* putMessage({
        id: restartedInitialMailId,
        runId: restartedInitialRunId,
        nodeId: restartedInitialRoot1,
        delegatedCompletion: sampleDelegatedCompletion,
      });
      yield* putMessage({
        id: restartedInitialSteerId,
        runId: restartedInitialRunId,
        nodeId: restartedInitialRoot2,
      });

      // Corrupt unrelated history rows to prove indexed run-scoped lookups skip them.
      yield* sql`INSERT INTO orchestration_v2_projection_messages
        (message_id, thread_id, run_id, node_id, role, streaming, created_at, updated_at, payload_json)
        VALUES ('obsolete-history', ${threadId}, NULL, NULL, 'assistant', 0, ${DateTime.formatIso(now)}, ${DateTime.formatIso(now)}, '{"obsolete":true}')`;
      yield* sql`INSERT INTO orchestration_v2_projection_messages
        (message_id, thread_id, run_id, node_id, role, streaming, created_at, updated_at, payload_json)
        VALUES ('obsolete-user-history', ${threadId}, NULL, NULL, 'user', 0, ${DateTime.formatIso(now)}, ${DateTime.formatIso(now)}, '{"obsolete":true}')`;

      assert.equal(
        (yield* projections.getRunDelegatedCompletionMessage(threadId, legacyRunId))?.id,
        legacyDeliveryMsgId,
      );
      assert.equal(
        (yield* projections.getRunDelegatedCompletionMessage(threadId, ownedRunId))?.id,
        ownedDeliveryMsgId,
      );
      assert.equal(
        (yield* projections.getRunDelegatedCompletionMessage(threadId, directRunId))?.id,
        directDeliveryMsgId,
      );
      assert.isUndefined(
        yield* projections.getRunDelegatedCompletionMessage(threadId, stampedMissingRunId),
      );
      assert.isUndefined(
        yield* projections.getRunDelegatedCompletionMessage(threadId, ordinaryRunId),
      );
      assert.isUndefined(
        yield* projections.getRunDelegatedCompletionMessage(threadId, piggybackedSteerRunId),
      );
      assert.isUndefined(
        yield* projections.getRunDelegatedCompletionMessage(threadId, piggybackedPromotedRunId),
      );
      assert.isUndefined(
        yield* projections.getRunDelegatedCompletionMessage(threadId, restartedPiggybackedRunId),
      );
      assert.isUndefined(
        yield* projections.getRunDelegatedCompletionMessage(threadId, restartedInitialRunId),
      );
      assert.include(yield* projections.getRecoveryThreadIds("delegated-completions"), threadId);
    }).pipe(Effect.provide(layerTest)),
);

it.effect(
  "getRunDelegatedCompletionMessage legacy lookup uses the node index and preserves deterministic (createdAt, id) ordering",
  () =>
    Effect.gen(function* () {
      const projections = yield* ProjectionStore.ProjectionStoreV2;
      const sql = yield* SqlClient.SqlClient;
      const now = yield* DateTime.now;
      const threadId = yield* createThread("legacy-query-plan");
      const providerThreadId = ProviderThreadId.make("provider-thread:recovery:legacy-query-plan");

      const parentRunId = yield* createRun(threadId, "completed", { ordinal: 1 });
      const legacyRoot1 = NodeId.make("node:recovery:legacy-plan-root-1");
      const legacyRoot2 = NodeId.make("node:recovery:legacy-plan-root-2");
      const legacySteerId = MessageId.make("message:recovery:legacy-plan-steer");
      const legacyRunId = yield* createRun(threadId, "completed", {
        ordinal: 2,
        userMessageId: legacySteerId,
      });

      const sampleDelegatedCompletion = {
        parentRunId,
        generation: 1,
        taskIds: [NodeId.make("node:recovery:legacy-plan-task")],
      };

      // Seed synthetic multi-message thread history so thread_created_idx would walk hundreds of rows.
      for (let i = 0; i < 400; i++) {
        const ts = DateTime.formatIso(DateTime.add(now, { seconds: i }));
        const id = `message:recovery:legacy-plan-noise:${String(i).padStart(4, "0")}`;
        yield* sql`INSERT INTO orchestration_v2_projection_messages
          (message_id, thread_id, run_id, node_id, role, streaming, created_at, updated_at, payload_json)
          VALUES (${id}, ${threadId}, ${parentRunId}, ${`node:recovery:legacy-plan-noise:${i}`}, 'user', 0, ${ts}, ${ts}, '{"noise":true}')`;
      }

      yield* projections.apply({
        id: EventId.make("event:legacy-plan:attempt-1"),
        type: "run-attempt.created",
        threadId,
        runId: legacyRunId,
        nodeId: legacyRoot1,
        occurredAt: now,
        payload: {
          id: RunAttemptId.make("attempt:legacy-plan:1"),
          runId: legacyRunId,
          attemptOrdinal: 1,
          rootNodeId: legacyRoot1,
          providerInstanceId,
          providerThreadId,
          providerTurnId: null,
          reason: "initial",
          status: "superseded",
          startedAt: now,
          completedAt: now,
        },
      });
      yield* projections.apply({
        id: EventId.make("event:legacy-plan:attempt-2"),
        type: "run-attempt.created",
        threadId,
        runId: legacyRunId,
        nodeId: legacyRoot2,
        occurredAt: now,
        payload: {
          id: RunAttemptId.make("attempt:legacy-plan:2"),
          runId: legacyRunId,
          attemptOrdinal: 2,
          rootNodeId: legacyRoot2,
          providerInstanceId,
          providerThreadId,
          providerTurnId: null,
          reason: "steering_restart",
          status: "completed",
          startedAt: now,
          completedAt: now,
        },
      });

      const putLegacyMessage = (input: {
        readonly id: MessageId;
        readonly nodeId: NodeId;
        readonly createdAt: DateTime.Utc;
        readonly delegatedCompletion?: typeof sampleDelegatedCompletion;
      }) =>
        projections.apply({
          id: EventId.make(`event:legacy-plan:msg:${input.id}`),
          type: "message.updated",
          threadId,
          runId: legacyRunId,
          nodeId: input.nodeId,
          occurredAt: input.createdAt,
          payload: {
            id: input.id,
            threadId,
            runId: legacyRunId,
            nodeId: input.nodeId,
            role: "user",
            text: `msg:${input.id}`,
            attachments: [],
            streaming: false,
            createdBy: "agent",
            creationSource: "server",
            createdAt: input.createdAt,
            updatedAt: input.createdAt,
            ...(input.delegatedCompletion === undefined
              ? {}
              : { delegatedCompletion: input.delegatedCompletion }),
          },
        });

      const laterMsgId = MessageId.make("message:legacy-plan:a-later");
      const tieMsgBId = MessageId.make("message:legacy-plan:tie-b");
      const tieMsgAId = MessageId.make("message:legacy-plan:tie-a");
      const earliestMsgId = MessageId.make("message:legacy-plan:zzz-earliest");

      // Insert out of (createdAt, id) order to verify deterministic TypeScript sorting.
      yield* putLegacyMessage({
        id: laterMsgId,
        nodeId: legacyRoot1,
        createdAt: DateTime.add(now, { seconds: 20 }),
        delegatedCompletion: sampleDelegatedCompletion,
      });
      yield* putLegacyMessage({
        id: tieMsgBId,
        nodeId: legacyRoot1,
        createdAt: DateTime.add(now, { seconds: 10 }),
        delegatedCompletion: sampleDelegatedCompletion,
      });
      yield* putLegacyMessage({
        id: tieMsgAId,
        nodeId: legacyRoot1,
        createdAt: DateTime.add(now, { seconds: 10 }),
        delegatedCompletion: sampleDelegatedCompletion,
      });
      yield* putLegacyMessage({
        id: legacySteerId,
        nodeId: legacyRoot2,
        createdAt: DateTime.add(now, { seconds: 30 }),
      });

      const statements: Array<string> = [];
      const tracer = Tracer.make({
        span(options) {
          const span = new Tracer.NativeSpan(options);
          const end = span.end.bind(span);
          span.end = (endTime, exit) => {
            end(endTime, exit);
            const query = span.attributes.get("db.query.text");
            if (typeof query === "string") statements.push(query);
          };
          return span;
        },
      });

      const tiedWinner = yield* projections
        .getRunDelegatedCompletionMessage(threadId, legacyRunId)
        .pipe(Effect.withTracer(tracer));
      assert.equal(tiedWinner?.id, tieMsgAId);

      // Verify earlier createdAt beats a lexicographically smaller messageId inserted earlier.
      yield* putLegacyMessage({
        id: earliestMsgId,
        nodeId: legacyRoot1,
        createdAt: DateTime.add(now, { seconds: 5 }),
        delegatedCompletion: sampleDelegatedCompletion,
      });
      const earliestWinner = yield* projections.getRunDelegatedCompletionMessage(
        threadId,
        legacyRunId,
      );
      assert.equal(earliestWinner?.id, earliestMsgId);

      const legacyCandidateQuery = statements.find(
        (query) =>
          query.includes("FROM orchestration_v2_projection_messages") &&
          query.includes("node_id ="),
      );
      assert.isDefined(legacyCandidateQuery);
      const plan = (yield* sql.unsafe<{ readonly detail: string }>(
        `EXPLAIN QUERY PLAN ${legacyCandidateQuery}`,
      )).map((row) => row.detail);
      assert.isTrue(
        plan.some(
          (detail) =>
            detail.includes("orchestration_v2_projection_messages_node_idx") &&
            detail.includes("(node_id=?)"),
        ),
        `Expected node index lookup, got: ${plan.join(" | ")}`,
      );
      assert.isFalse(
        plan.some((detail) =>
          detail.includes("orchestration_v2_projection_messages_thread_created_idx"),
        ),
        `Must not walk thread_created_idx, got: ${plan.join(" | ")}`,
      );
      assert.isFalse(
        plan.some((detail) => detail.includes("TEMP B-TREE FOR ORDER BY")),
        `Must not sort in SQL, got: ${plan.join(" | ")}`,
      );
    }).pipe(Effect.provide(layerTest)),
);
