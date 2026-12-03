import { assert, describe, it } from "@effect/vitest";
import {
  CommandId,
  MessageId,
  ProjectId,
  ProviderDriverKind,
  ProviderInstanceId,
  ProviderThreadId,
  ProviderTurnId,
  ThreadId,
  type OrchestrationV2DomainEvent,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Queue from "effect/Queue";
import * as Stream from "effect/Stream";
import * as SqlClient from "effect/sql/SqlClient";
import { CodexProviderCapabilitiesV2 } from "./Adapters/CodexAdapterV2.ts";
import * as EffectWorker from "./EffectWorker.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProviderAdapterRegistry from "./ProviderAdapterRegistry.ts";
import * as ProviderReplayHarness from "./testkit/ProviderReplayHarness.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import {
  setThreadAdmissionFence,
  ThreadAdmissionFenceRefusedError,
} from "./ThreadAdmissionFence.ts";
import { checkpointWorkspace } from "@t3tools/provider-testing/replayWorkspace";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";

const driver = ProviderDriverKind.make("codex");
const instanceId = ProviderInstanceId.make("codex");
const modelSelection = { instanceId, model: "test-model" };

/** `beforeEnsure` runs as a claimed start prepares its provider thread, before any provider start. */
const makeAdapter = (cwd: string, beforeEnsure: Effect.Effect<void> = Effect.void) =>
  Effect.gen(function* () {
    const events = yield* Queue.unbounded<ProviderAdapter.ProviderAdapterV2Event>();
    const started: ProviderAdapter.ProviderAdapterV2TurnInput[] = [];
    const steered: Array<unknown> = [];
    const capabilities = CodexProviderCapabilitiesV2;
    const adapter: ProviderAdapter.ProviderAdapterV2["Service"] = {
      instanceId,
      driver,
      getCapabilities: () => Effect.succeed(capabilities),
      planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" }),
      openSession: (input) =>
        Effect.gen(function* () {
          const now = yield* DateTime.now;
          return {
            instanceId,
            driver,
            providerSessionId: input.providerSessionId,
            providerSession: {
              id: input.providerSessionId,
              driver,
              providerInstanceId: instanceId,
              status: "ready",
              cwd,
              model: modelSelection.model,
              capabilities,
              createdAt: now,
              updatedAt: now,
              lastError: null,
            },
            events: Stream.fromQueue(events),
            ensureThread: ({ threadId }) =>
              Effect.as(beforeEnsure, {
                id: ProviderThreadId.make(`provider-thread:${threadId}`),
                driver,
                providerInstanceId: instanceId,
                providerSessionId: input.providerSessionId,
                appThreadId: threadId,
                ownerNodeId: null,
                nativeThreadRef: { driver, nativeId: "native-thread", strength: "strong" },
                nativeConversationHeadRef: null,
                status: "idle",
                firstRunOrdinal: null,
                lastRunOrdinal: null,
                handoffIds: [],
                forkedFrom: null,
                createdAt: now,
                updatedAt: now,
              }),
            resumeThread: ({ providerThread }) => Effect.succeed(providerThread),
            startTurn: (turn) =>
              Effect.gen(function* () {
                started.push(turn);
                yield* Queue.offer(events, {
                  type: "provider_turn.updated",
                  driver,
                  providerTurn: {
                    id: ProviderTurnId.make(`provider-turn:${turn.attemptId}`),
                    providerThreadId: turn.providerThread.id,
                    nodeId: turn.rootNodeId,
                    runAttemptId: turn.attemptId,
                    nativeTurnRef: {
                      driver,
                      nativeId: `native:${turn.attemptId}`,
                      strength: "strong",
                    },
                    ordinal: turn.providerTurnOrdinal,
                    status: "running",
                    startedAt: now,
                    completedAt: null,
                  },
                });
              }),
            steerTurn: (turn) =>
              Effect.sync(() => {
                steered.push(turn);
              }),
            interruptTurn: () => Effect.void,
            respondToRuntimeRequest: () => Effect.void,
            readThreadSnapshot: () => Effect.die("unused"),
            rollbackThread: () => Effect.die("unused"),
            forkThread: () => Effect.die("unused"),
          };
        }),
    };
    return { adapter, events, started, steered };
  });

const FENCE = {
  seat: "System Engineer",
  generation: 15,
  fenceId: "engineer-fence:epoch15:a",
} as const;

describe("ThreadAdmissionFence holds work owned by a draining root", () => {
  it.effect("holds new delegated work owned by a draining parent", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const cwd = yield* checkpointWorkspace("fence-adv-steer");
        const { adapter, started } = yield* makeAdapter(cwd);
        const db = SqlitePersistence.layerMemory;
        yield* Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
          const sql = yield* SqlClient.SqlClient;
          const threadId = ThreadId.make("engineer:fence-adv-epoch15");
          const watch = (predicate: (event: OrchestrationV2DomainEvent) => boolean) =>
            orchestrator.streamDomainEvents.pipe(
              Stream.filter(predicate),
              Stream.take(1),
              Stream.runDrain,
              Effect.forkScoped,
            );
          yield* orchestrator.dispatch({
            type: "thread.create",
            commandId: CommandId.make("create"),
            threadId,
            projectId: ProjectId.make("project:fence-adv"),
            title: "Engineer",
            modelSelection,
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: cwd,
            createdBy: "user",
            creationSource: "web",
          });
          yield* orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make("first"),
            threadId,
            messageId: MessageId.make("message:first"),
            text: "first",
            attachments: [],
            dispatchMode: { type: "start_immediately" },
            createdBy: "user",
            creationSource: "web",
          });
          const running = yield* watch(
            (event) => event.type === "provider-turn.updated" && event.payload.status === "running",
          );
          yield* worker.drain();
          yield* Fiber.join(running);
          assert.equal(started.length, 1);

          yield* sql.withTransaction(
            setThreadAdmissionFence(sql, { threadId, ...FENCE, state: "drain_only" }),
          );

          const parent = (yield* orchestrator.getThreadProjection(threadId)).runs[0]!;
          const result = yield* orchestrator
            .dispatch({
              type: "delegated_task.request",
              commandId: CommandId.make("new-helper-while-draining"),
              parentThreadId: threadId,
              parentRunId: parent.id,
              parentNodeId: parent.rootNodeId!,
              task: "test task",
              modelSelection,
              runtimeMode: "full-access",
              interactionMode: "default",
              createdBy: "agent",
              creationSource: "mcp",
            })
            .pipe(Effect.exit);
          assert.equal(result._tag, "Failure", "a draining parent cannot admit a new helper");
          assert.lengthOf(
            (yield* orchestrator.getThreadProjection(threadId)).subagents,
            0,
            "the refused request recorded no task",
          );

          // A thread the draining root launches cannot take its first run from the root.
          const launched = ThreadId.make("thread:launched-by-draining-root");
          yield* orchestrator.dispatch({
            type: "thread.create",
            commandId: CommandId.make("create-launched"),
            threadId: launched,
            projectId: ProjectId.make("project:fence-adv"),
            title: "Launched",
            modelSelection,
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: cwd,
            createdBy: "agent",
            creationSource: "mcp",
          });
          const launch = yield* orchestrator
            .dispatch({
              type: "message.dispatch",
              commandId: CommandId.make("launch-first-message"),
              threadId: launched,
              senderThreadId: threadId,
              messageId: MessageId.make("message:launch-first"),
              text: "work for the draining root",
              attachments: [],
              dispatchMode: { type: "start_immediately" },
              createdBy: "agent",
              creationSource: "mcp",
            })
            .pipe(Effect.flip);
          assert.equal(launch._tag, "OrchestratorThreadAdmissionFencedError");
          assert.lengthOf((yield* orchestrator.getThreadProjection(launched)).runs, 0);
          // The same thread still takes a person's message.
          yield* orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make("launch-user-message"),
            threadId: launched,
            messageId: MessageId.make("message:launch-user"),
            text: "user work",
            attachments: [],
            dispatchMode: { type: "start_immediately" },
            createdBy: "user",
            creationSource: "web",
          });
          assert.lengthOf((yield* orchestrator.getThreadProjection(launched)).runs, 1);
        }).pipe(
          Effect.provide(
            Layer.merge(
              db,
              ProviderReplayHarness.layerWithRegistry(
                { name: "fence-adv-steer" },
                ProviderAdapterRegistry.layerSingle(adapter),
                { runEffectWorker: false, databaseLayer: db },
              ),
            ),
          ),
        );
      }),
    ),
  );

  it.effect("holds a persisted start until a draining fence clears", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const cwd = yield* checkpointWorkspace("fence-adv-steer");
        const { adapter, started } = yield* makeAdapter(cwd);
        const db = SqlitePersistence.layerMemory;
        yield* Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
          const sql = yield* SqlClient.SqlClient;
          const threadId = ThreadId.make("engineer:fence-adv-epoch15");
          yield* orchestrator.dispatch({
            type: "thread.create",
            commandId: CommandId.make("create"),
            threadId,
            projectId: ProjectId.make("project:fence-adv"),
            title: "Engineer",
            modelSelection,
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: cwd,
            createdBy: "user",
            creationSource: "web",
          });
          yield* orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make("first"),
            threadId,
            messageId: MessageId.make("message:first"),
            text: "first",
            attachments: [],
            dispatchMode: { type: "start_immediately" },
            createdBy: "user",
            creationSource: "web",
          });
          yield* sql.withTransaction(
            setThreadAdmissionFence(sql, { threadId, ...FENCE, state: "drain_only" }),
          );
          yield* worker.drain();
          assert.equal(
            started.length,
            0,
            "the provider start already in the outbox must stay held",
          );
          const held = yield* orchestrator.getThreadAdmissionFence(threadId);
          assert.strictEqual(held.unsettledEffectCount, 1, "the held start stays durable");
          const refusedSettled = yield* orchestrator
            .setThreadAdmissionFence({ threadId, ...FENCE, state: "retired" })
            .pipe(Effect.flip);
          assert.instanceOf(refusedSettled, ThreadAdmissionFenceRefusedError);
          assert.strictEqual(refusedSettled.reason, "unsettled");

          yield* orchestrator.setThreadAdmissionFence({ threadId, ...FENCE, state: "cleared" });
          yield* worker.drain();
          assert.equal(started.length, 1, "the held start runs once the fence clears");
        }).pipe(
          Effect.provide(
            Layer.merge(
              db,
              ProviderReplayHarness.layerWithRegistry(
                { name: "fence-adv-steer" },
                ProviderAdapterRegistry.layerSingle(adapter),
                { runEffectWorker: false, databaseLayer: db },
              ),
            ),
          ),
        );
      }),
    ),
  );

  it.effect("refuses a drain-only fence while a claimed start can still reach the provider", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const cwd = yield* checkpointWorkspace("fence-adv-claimed");
        const preparing = yield* Deferred.make<void>();
        const allowStart = yield* Deferred.make<void>();
        const { adapter, started } = yield* makeAdapter(
          cwd,
          Deferred.succeed(preparing, undefined).pipe(Effect.andThen(Deferred.await(allowStart))),
        );
        const db = SqlitePersistence.layerMemory;
        yield* Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
          const threadId = ThreadId.make("engineer:fence-adv-claimed");
          yield* orchestrator.dispatch({
            type: "thread.create",
            commandId: CommandId.make("create"),
            threadId,
            projectId: ProjectId.make("project:fence-adv"),
            title: "Engineer",
            modelSelection,
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: cwd,
            createdBy: "user",
            creationSource: "web",
          });
          yield* orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make("first"),
            threadId,
            messageId: MessageId.make("message:first"),
            text: "first",
            attachments: [],
            dispatchMode: { type: "start_immediately" },
            createdBy: "user",
            creationSource: "web",
          });
          // The worker claims the start, which pauses before its first provider call.
          const draining = yield* worker.drain().pipe(Effect.forkScoped);
          yield* Deferred.await(preparing);
          assert.equal(started.length, 0);

          const refused = yield* orchestrator
            .setThreadAdmissionFence({ threadId, ...FENCE, state: "drain_only" })
            .pipe(Effect.flip);
          assert.instanceOf(refused, ThreadAdmissionFenceRefusedError);
          assert.strictEqual(refused.reason, "in-flight");
          const unfenced = yield* orchestrator.getThreadAdmissionFence(threadId);
          assert.strictEqual(
            unfenced.fence,
            null,
            "no fence reports installed over a claimed start",
          );
          assert.strictEqual(unfenced.unsettledEffectCount, 1);

          // The start claimed before any fence still finishes.
          yield* Deferred.succeed(allowStart, undefined);
          yield* Fiber.join(draining);
          assert.equal(started.length, 1);

          const fenced = yield* orchestrator.setThreadAdmissionFence({
            threadId,
            ...FENCE,
            state: "drain_only",
          });
          assert.strictEqual(fenced.fence?.state, "drain_only");
          assert.strictEqual(fenced.unsettledEffectCount, 0);
          assert.strictEqual(fenced.activeRunCount, 1, "the started turn drains under the fence");
        }).pipe(
          Effect.provide(
            Layer.merge(
              db,
              ProviderReplayHarness.layerWithRegistry(
                { name: "fence-adv-claimed" },
                ProviderAdapterRegistry.layerSingle(adapter),
                { runEffectWorker: false, databaseLayer: db },
              ),
            ),
          ),
        );
      }),
    ),
  );

  it.effect("reconsiders a queued start after the draining fence clears", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const cwd = yield* checkpointWorkspace("fence-adv-queued");
        const { adapter, events, started } = yield* makeAdapter(cwd);
        const db = SqlitePersistence.layerMemory;
        yield* Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
          const sql = yield* SqlClient.SqlClient;
          const threadId = ThreadId.make("engineer:fence-adv-queued");
          const watch = (predicate: (event: OrchestrationV2DomainEvent) => boolean) =>
            orchestrator.streamDomainEvents.pipe(
              Stream.filter(predicate),
              Stream.take(1),
              Stream.runDrain,
              Effect.forkScoped,
            );
          yield* orchestrator.dispatch({
            type: "thread.create",
            commandId: CommandId.make("create"),
            threadId,
            projectId: ProjectId.make("project:fence-adv"),
            title: "Engineer",
            modelSelection,
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: cwd,
            createdBy: "user",
            creationSource: "web",
          });
          yield* orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make("first"),
            threadId,
            messageId: MessageId.make("message:first"),
            text: "first",
            attachments: [],
            dispatchMode: { type: "start_immediately" },
            createdBy: "user",
            creationSource: "web",
          });
          const running = yield* watch(
            (event) => event.type === "provider-turn.updated" && event.payload.status === "running",
          );
          yield* worker.drain();
          yield* Fiber.join(running);
          yield* orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make("queued-before-fence"),
            threadId,
            messageId: MessageId.make("message:queued"),
            text: "queued before the fence",
            attachments: [],
            dispatchMode: { type: "queue_after_active" },
            createdBy: "user",
            creationSource: "web",
          });
          yield* sql.withTransaction(
            setThreadAdmissionFence(sql, { threadId, ...FENCE, state: "drain_only" }),
          );
          const completed = yield* watch(
            (event) =>
              event.type === "run.updated" &&
              event.payload.id === started[0]!.runId &&
              (event.payload.status === "completed" || event.payload.status === "waiting"),
          );
          const projection = yield* orchestrator.getThreadProjection(threadId);
          const turn = projection.providerTurns[0]!;
          yield* Queue.offer(events, {
            type: "provider_turn.updated",
            driver,
            providerTurn: { ...turn, status: "completed", completedAt: yield* DateTime.now },
          });
          yield* Queue.offer(events, {
            type: "turn.terminal",
            driver,
            providerThreadId: turn.providerThreadId,
            providerTurnId: turn.id,
            runOrdinal: started[0]!.runOrdinal,
            status: "completed",
            failure: null,
            threadDisposition: "reusable",
          });
          yield* Fiber.join(completed);
          yield* worker.drain();
          yield* orchestrator.resumeQueuedRuns;
          assert.equal(started.length, 1, "queued work waits while the fence is set");
          yield* orchestrator.setThreadAdmissionFence({ threadId, ...FENCE, state: "cleared" });
          yield* worker.drain();
          const after = yield* orchestrator.getThreadProjection(threadId);
          assert.deepStrictEqual(
            after.runs.map((run) => run.ordinal),
            [1, 2],
          );
          assert.strictEqual(started.length, 2, "the queued run started once the first turn ended");
        }).pipe(
          Effect.provide(
            Layer.merge(
              db,
              ProviderReplayHarness.layerWithRegistry(
                { name: "fence-adv-queued" },
                ProviderAdapterRegistry.layerSingle(adapter),
                { runEffectWorker: false, databaseLayer: db },
              ),
            ),
          ),
        );
      }),
    ),
  );
});
