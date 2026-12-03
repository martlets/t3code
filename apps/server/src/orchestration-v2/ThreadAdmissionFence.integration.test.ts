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

const makeAdapter = (cwd: string) =>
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
              Effect.succeed({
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

describe("ThreadAdmissionFence through the orchestrator", () => {
  it.effect("refuses steers and auto sends into the fenced root's running turn", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const cwd = yield* checkpointWorkspace("fence-adv-steer");
        const { adapter, started, steered } = yield* makeAdapter(cwd);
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
          const first = started[0]!;
          assert.equal(started.length, 1);

          yield* sql.withTransaction(
            setThreadAdmissionFence(sql, { threadId, ...FENCE, state: "drain_only" }),
          );

          const exit = yield* orchestrator
            .dispatch({
              type: "message.dispatch",
              commandId: CommandId.make("steer-after-fence"),
              threadId,
              messageId: MessageId.make("message:steer-after-fence"),
              text: "new instructions for the retiring engineer",
              attachments: [],
              dispatchMode: { type: "steer_active", targetRunId: first.runId },
              createdBy: "user",
              creationSource: "web",
            })
            .pipe(Effect.exit);
          const autoExit = yield* orchestrator
            .dispatch({
              type: "message.dispatch",
              commandId: CommandId.make("auto-send-after-fence"),
              threadId,
              messageId: MessageId.make("message:auto-send-after-fence"),
              text: "agent send with default mode auto",
              attachments: [],
              dispatchMode: { type: "start_immediately" },
              deliveryIntent: "auto",
              createdBy: "agent",
              creationSource: "mcp",
            })
            .pipe(Effect.exit);
          const queuedExit = yield* orchestrator
            .dispatch({
              type: "message.dispatch",
              commandId: CommandId.make("queue-after-fence"),
              threadId,
              messageId: MessageId.make("message:queue-after-fence"),
              text: "queued send",
              attachments: [],
              dispatchMode: { type: "queue_after_active" },
              createdBy: "user",
              creationSource: "web",
            })
            .pipe(
              Effect.flip,
              Effect.map((e) => (e as { _tag: string })._tag),
            );
          yield* worker.drain();
          const projection = yield* orchestrator.getThreadProjection(threadId);
          const msg = projection.messages.find((m) => m.id === "message:steer-after-fence");
          assert.equal(exit._tag, "Failure", "steer into fenced root must be refused");
          assert.equal(
            autoExit._tag,
            "Failure",
            "an auto send into the fenced root must be refused",
          );
          assert.strictEqual(queuedExit, "OrchestratorThreadAdmissionFencedError");
          assert.isUndefined(msg, "the refused steer is not stored on the fenced root");
          assert.equal(steered.length, 0, "provider must not receive new input on fenced root");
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

  it.effect("refuses a settled-only fence while a run is queued, so the queue keeps running", () =>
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
          const refused = yield* sql
            .withTransaction(
              setThreadAdmissionFence(sql, {
                threadId,
                ...FENCE,
                state: "drain_only",
                requireSettled: true,
              }),
            )
            .pipe(Effect.flip);
          assert.instanceOf(refused, ThreadAdmissionFenceRefusedError);
          assert.strictEqual((refused as ThreadAdmissionFenceRefusedError).reason, "unsettled");
          const projectionTurnId = (yield* orchestrator.getThreadProjection(threadId))
            .providerTurns[0]!.id;
          const completed = yield* watch(
            (event) =>
              event.type === "run.updated" &&
              event.payload.id === started[0]!.runId &&
              (event.payload.status === "completed" || event.payload.status === "waiting"),
          );
          const secondRunning = yield* watch(
            (event) =>
              event.type === "provider-turn.updated" &&
              event.payload.status === "running" &&
              event.payload.id !== projectionTurnId,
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
          yield* Fiber.join(secondRunning);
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

  it.effect("refuses saved model changes on the fenced root until the fence clears", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const cwd = yield* checkpointWorkspace("fence-model-pin");
        const { adapter } = yield* makeAdapter(cwd);
        const db = SqlitePersistence.layerMemory;
        yield* Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const outgoing = ThreadId.make("engineer:fence-model-epoch15");
          const successor = ThreadId.make("engineer:fence-model-epoch16");
          for (const threadId of [outgoing, successor]) {
            yield* orchestrator.dispatch({
              type: "thread.create",
              commandId: CommandId.make(`create:${threadId}`),
              threadId,
              projectId: ProjectId.make("project:fence-model"),
              title: "Engineer",
              modelSelection,
              runtimeMode: "full-access",
              interactionMode: "default",
              branch: null,
              worktreePath: cwd,
              createdBy: "user",
              creationSource: "web",
            });
          }
          const fence = { threadId: outgoing, ...FENCE };
          const set = yield* orchestrator.setThreadAdmissionFence({
            ...fence,
            state: "drain_only",
          });
          assert.strictEqual(set.modelSelectionPinned, true);

          const approved = { instanceId, model: "approved-relief-model" };
          for (const type of ["thread.model-selection.set", "provider.switch"] as const) {
            const refused = yield* orchestrator
              .dispatch({
                type,
                commandId: CommandId.make(`${type}:fenced`),
                threadId: outgoing,
                modelSelection: approved,
              })
              .pipe(Effect.flip);
            assert.strictEqual(refused._tag, "OrchestratorThreadAdmissionFencedError");
          }
          const pinned = yield* orchestrator.getThreadProjection(outgoing);
          assert.strictEqual(pinned.thread.modelSelection.model, modelSelection.model);
          assert.strictEqual(
            (yield* orchestrator.getThreadAdmissionFence(outgoing)).modelSelectionPinned,
            true,
          );

          // The successor takes the approved change while the outgoing root is fenced.
          yield* orchestrator.dispatch({
            type: "thread.model-selection.set",
            commandId: CommandId.make("select:successor"),
            threadId: successor,
            modelSelection: approved,
          });
          assert.strictEqual(
            (yield* orchestrator.getThreadProjection(successor)).thread.modelSelection.model,
            approved.model,
          );

          // The refusal was definitive: once the fence clears, a retry applies.
          const cleared = yield* orchestrator.setThreadAdmissionFence({
            ...fence,
            state: "cleared",
          });
          assert.strictEqual(cleared.clearedFenceId, FENCE.fenceId);
          assert.isUndefined(cleared.modelSelectionPinned);
          yield* orchestrator.dispatch({
            type: "thread.model-selection.set",
            commandId: CommandId.make("select:outgoing:retry"),
            threadId: outgoing,
            modelSelection: approved,
          });
          assert.strictEqual(
            (yield* orchestrator.getThreadProjection(outgoing)).thread.modelSelection.model,
            approved.model,
          );
        }).pipe(
          Effect.provide(
            Layer.merge(
              db,
              ProviderReplayHarness.layerWithRegistry(
                { name: "fence-model-pin" },
                ProviderAdapterRegistry.layerSingle(adapter),
                { runEffectWorker: false, databaseLayer: db },
              ),
            ),
          ),
        );
      }),
    ),
  );

  it.effect("keeps the selection read after the fence stable while model changes race it", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const cwd = yield* checkpointWorkspace("fence-model-race");
        const { adapter } = yield* makeAdapter(cwd);
        const db = SqlitePersistence.layerMemory;
        yield* Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const threadId = ThreadId.make("engineer:fence-model-race");
          yield* orchestrator.dispatch({
            type: "thread.create",
            commandId: CommandId.make("create:race"),
            threadId,
            projectId: ProjectId.make("project:fence-model"),
            title: "Engineer",
            modelSelection,
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: cwd,
            createdBy: "user",
            creationSource: "web",
          });
          // Set the fence once the first change has committed, while the rest are still in flight.
          const firstApplied = yield* orchestrator.streamDomainEvents.pipe(
            Stream.filter(
              (event) =>
                event.threadId === threadId &&
                (event.type === "thread.model-selection-updated" ||
                  event.type === "thread.provider-switched"),
            ),
            Stream.take(1),
            Stream.runDrain,
            Effect.forkScoped,
          );
          const changes = Array.from({ length: 24 }, (_, index) => index);
          const outcomes = yield* Effect.forEach(
            changes,
            (index) =>
              orchestrator
                .dispatch({
                  type: index % 2 === 0 ? "thread.model-selection.set" : "provider.switch",
                  commandId: CommandId.make(`race:${index}`),
                  threadId,
                  modelSelection: { instanceId, model: `relief-${index}` },
                })
                .pipe(
                  Effect.as("applied" as const),
                  Effect.catchTags({
                    OrchestratorThreadAdmissionFencedError: () => Effect.succeed("fenced" as const),
                  }),
                ),
            { concurrency: 2 },
          ).pipe(Effect.forkScoped);
          yield* Fiber.join(firstApplied);
          const set = yield* orchestrator.setThreadAdmissionFence({
            threadId,
            ...FENCE,
            state: "drain_only",
          });
          assert.strictEqual(set.modelSelectionPinned, true);
          const atFence = (yield* orchestrator.getThreadProjection(threadId)).thread.modelSelection;
          const results = yield* Fiber.join(outcomes);
          const afterRace = (yield* orchestrator.getThreadProjection(threadId)).thread
            .modelSelection;
          assert.deepStrictEqual(afterRace, atFence);
          // Changes before the fence applied; every change after it was refused, none was lost.
          assert.include(results, "applied");
          assert.include(results, "fenced");
          assert.notDeepEqual(atFence, modelSelection);
        }).pipe(
          Effect.provide(
            Layer.merge(
              db,
              ProviderReplayHarness.layerWithRegistry(
                { name: "fence-model-race" },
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
