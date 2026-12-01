import * as NodeSqlite from "node:sqlite";
import * as NodeWorkerThreads from "node:worker_threads";

import { assert, describe, it } from "@effect/vitest";
import * as NodeServices from "@effect/platform-node/NodeServices";
import {
  CommandId,
  NodeId,
  ProjectId,
  ProviderDriverKind,
  ProviderInstanceId,
  ProviderSessionId,
  ProviderThreadId,
  RunId,
  ThreadId,
  type OrchestrationV2AppThread,
  type OrchestrationV2DomainEvent,
  type OrchestrationV2ProviderThread,
  OrchestrationV2ProviderThreadJson,
  type OrchestrationV2TurnItem,
} from "@t3tools/contracts";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as Clock from "effect/Clock";
import * as Crypto from "effect/Crypto";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";
import * as SqlError from "effect/sql/SqlError";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";

import * as ServerConfig from "../config.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as GitVcsDriver from "../vcs/GitVcsDriver.ts";
import * as ThreadCommandExecutor from "./ThreadCommandExecutor.ts";
import { resolveAntigravityInstanceDirectories } from "../provider/antigravityAuthSupport.ts";
import { reconcilePersistedAntigravityCompactions } from "./AntigravityCompactionReconciler.ts";
import { readAntigravityCompactions } from "../provider/acp/AntigravityCompactionReader.ts";
import * as EventSink from "./EventSink.ts";
import * as EventStore from "./EventStore.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as ProviderEventIngestor from "./ProviderEventIngestor.ts";
import * as ProviderInstanceRegistry from "../provider/ProviderInstanceRegistry.ts";

function encodeVarint(value: number): Array<number> {
  const out: Array<number> = [];
  let n = BigInt(value);
  while (n >= 0x80n) {
    out.push(Number((n & 0x7fn) | 0x80n));
    n >>= 7n;
  }
  out.push(Number(n));
  return out;
}

function encodeTagLenBytes(field: number, payload: ReadonlyArray<number>): Array<number> {
  return [...encodeVarint((field << 3) | 2), ...encodeVarint(payload.length), ...payload];
}

function encodeTimestampProto(ms: number): Array<number> {
  const seconds = Math.floor(ms / 1000);
  const nanos = (ms % 1000) * 1_000_000;
  return [
    ...encodeVarint((1 << 3) | 0),
    ...encodeVarint(seconds),
    ...(nanos > 0 ? [...encodeVarint((2 << 3) | 0), ...encodeVarint(nanos)] : []),
  ];
}

function encodeCheckpointMetadata(input: {
  readonly startedMs: number;
  readonly completedMs: number;
  readonly uncachedInput?: number;
  readonly cachedInput?: number;
}): Uint8Array {
  const bytes: Array<number> = [
    ...encodeTagLenBytes(1, encodeTimestampProto(input.startedMs)),
    ...encodeTagLenBytes(32, encodeTimestampProto(input.startedMs)),
    ...encodeTagLenBytes(8, encodeTimestampProto(input.completedMs)),
  ];
  const usage: Array<number> = [];
  if (input.uncachedInput !== undefined) {
    usage.push(...encodeVarint((2 << 3) | 0), ...encodeVarint(input.uncachedInput));
  }
  if (input.cachedInput !== undefined) {
    usage.push(...encodeVarint((5 << 3) | 0), ...encodeVarint(input.cachedInput));
  }
  if (usage.length > 0) {
    bytes.push(...encodeTagLenBytes(9, usage));
  }
  return Uint8Array.from(bytes);
}

function populateSyntheticConversationDb(
  dbPath: string,
  checkpoints: ReadonlyArray<{
    readonly idx: number;
    readonly status: number;
    readonly startedMs: number;
    readonly completedMs: number;
    readonly uncachedInput?: number;
    readonly cachedInput?: number;
  }>,
): void {
  const db = new NodeSqlite.DatabaseSync(dbPath);
  try {
    db.exec(`
      PRAGMA journal_mode = WAL;
      CREATE TABLE steps (
        idx INTEGER PRIMARY KEY,
        step_type INTEGER NOT NULL,
        status INTEGER NOT NULL,
        metadata BLOB,
        error_details BLOB
      );
      CREATE INDEX idx_steps_step_type ON steps(step_type);
    `);
    const stmt = db.prepare(
      "INSERT INTO steps (idx, step_type, status, metadata, error_details) VALUES (?, 23, ?, ?, NULL)",
    );
    for (const cp of checkpoints) {
      stmt.run(
        cp.idx,
        cp.status,
        encodeCheckpointMetadata({
          startedMs: cp.startedMs,
          completedMs: cp.completedMs,
          ...(cp.uncachedInput === undefined ? {} : { uncachedInput: cp.uncachedInput }),
          ...(cp.cachedInput === undefined ? {} : { cachedInput: cp.cachedInput }),
        }),
      );
    }
  } finally {
    db.close();
  }
}

const layerEmptyInstances = Layer.mock(ProviderInstanceRegistry.ProviderInstanceRegistry)({
  // @effect-diagnostics-next-line effectSucceedWithVoid:off
  getInstance: () => Effect.succeed(undefined),
});
const layerGit = GitVcsDriver.layer.pipe(
  Layer.provide(ServerConfig.layerTest(process.cwd(), { prefix: "reconciler-git-" })),
  Layer.provideMerge(NodeServices.layer),
);
const makeLayerTestWithDb = <E, R>(dbLayer: Layer.Layer<SqlClient.SqlClient, E, R>) => {
  const stores = Layer.merge(EventStore.layer, ProjectionStore.layer).pipe(
    Layer.provideMerge(dbLayer),
  );
  const sink = EventSink.layer.pipe(Layer.provideMerge(stores));
  return ProviderEventIngestor.layer.pipe(
    Layer.provideMerge(
      Layer.mergeAll(
        sink,
        IdAllocator.layer,
        ThreadCommandExecutor.layer,
        layerGit,
        layerEmptyInstances,
      ),
    ),
  );
};
const layerTest = makeLayerTestWithDb(SqlitePersistence.layerMemory);

const ANTIGRAVITY_DRIVER = ProviderDriverKind.make("antigravity");
const decodeProviderThreadJson = Schema.decodeEffect(
  Schema.fromJsonString(OrchestrationV2ProviderThreadJson),
);
const CODEX_DRIVER = ProviderDriverKind.make("codex");

function makeAppThread(input: {
  readonly id: ThreadId;
  readonly providerInstanceId: ProviderInstanceId;
  readonly activeProviderThreadId: ProviderThreadId;
  readonly now: DateTime.Utc;
  readonly archivedAt?: DateTime.Utc | null;
  readonly deletedAt?: DateTime.Utc | null;
}): OrchestrationV2AppThread {
  return {
    createdBy: "user",
    creationSource: "web",
    id: input.id,
    projectId: ProjectId.make("project-reconcile"),
    title: `Thread ${input.id}`,
    providerInstanceId: input.providerInstanceId,
    modelSelection: { instanceId: input.providerInstanceId, model: "gemini-test" },
    runtimeMode: "full-access",
    interactionMode: "default",
    branch: null,
    worktreePath: null,
    activeProviderThreadId: input.activeProviderThreadId,
    lineage: {
      parentThreadId: null,
      relationshipToParent: null,
      rootThreadId: input.id,
    },
    forkedFrom: null,
    createdAt: input.now,
    updatedAt: input.now,
    archivedAt: input.archivedAt ?? null,
    settledOverride: null,
    settledAt: null,
    lastVisitedAt: null,
    deletedAt: input.deletedAt ?? null,
  };
}

function makeProviderThread(input: {
  readonly id: ProviderThreadId;
  readonly appThreadId: ThreadId;
  readonly providerInstanceId: ProviderInstanceId;
  readonly driver: ProviderDriverKind;
  readonly nativeId: string;
  readonly ownerNodeId?: NodeId | null;
  readonly now: DateTime.Utc;
}): OrchestrationV2ProviderThread {
  return {
    id: input.id,
    driver: input.driver,
    providerInstanceId: input.providerInstanceId,
    providerSessionId: null,
    appThreadId: input.appThreadId,
    ownerNodeId: input.ownerNodeId ?? null,
    nativeThreadRef: {
      driver: input.driver,
      nativeId: input.nativeId,
      strength: "strong",
    },
    nativeConversationHeadRef: null,
    status: "idle",
    firstRunOrdinal: null,
    lastRunOrdinal: null,
    handoffIds: [],
    forkedFrom: null,
    pendingBackgroundTasks: [],
    contextUsage: null,
    createdAt: input.now,
    updatedAt: input.now,
  };
}

describe("AntigravityCompactionReconciler", () => {
  it.effect(
    "reconciles active root Antigravity threads idempotently, excludes archived/subagent/non-Antigravity threads, and preserves existing runId/ordinal",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const crypto = yield* Crypto.Crypto;
        const eventSink = yield* EventSink.EventSinkV2;
        const projections = yield* ProjectionStore.ProjectionStoreV2;
        const ingestor = yield* ProviderEventIngestor.ProviderEventIngestorV2;
        const ids = yield* IdAllocator.IdAllocatorV2;
        const sql = yield* SqlClient.SqlClient;

        const stateDir = yield* fs.makeTempDirectoryScoped({ prefix: "t3-ag-reconcile-" });
        const agInstanceId = ProviderInstanceId.make("antigravity");
        const codexInstanceId = ProviderInstanceId.make("codex");
        const dirs = yield* resolveAntigravityInstanceDirectories(stateDir, agInstanceId).pipe(
          Effect.provideService(Crypto.Crypto, crypto),
          Effect.provideService(Path.Path, path),
        );
        const convDir = path.join(dirs.profile, "antigravity-acp", "conversations");
        yield* fs.makeDirectory(convDir, { recursive: true });

        const activeUuid = "affd9fb3-94f8-42fd-b222-c5bb49c54bab";
        const archivedUuid = "f884c86e-8c1a-483b-9227-44465a2d0291";
        const subagentUuid = "d4bcbfe1-d750-48ce-ac6d-1894e22e217f";
        const missingUuid = "9933244c-88d3-45cd-9bf2-bf20c82cc0bb";

        populateSyntheticConversationDb(path.join(convDir, `${activeUuid}.db`), [
          {
            idx: 10,
            status: 3,
            startedMs: 1_770_000_000_000,
            completedMs: 1_770_000_003_000,
            uncachedInput: 100_000,
            cachedInput: 300_000,
          },
          {
            idx: 40,
            status: 5,
            startedMs: 1_770_000_100_000,
            completedMs: 1_770_000_104_000,
            uncachedInput: 50_000,
            cachedInput: 450_000,
          },
        ]);
        populateSyntheticConversationDb(path.join(convDir, `${archivedUuid}.db`), [
          { idx: 5, status: 3, startedMs: 1_770_000_000_000, completedMs: 1_770_000_001_000 },
        ]);
        populateSyntheticConversationDb(path.join(convDir, `${subagentUuid}.db`), [
          { idx: 6, status: 3, startedMs: 1_770_000_000_000, completedMs: 1_770_000_001_000 },
        ]);

        const now = yield* DateTime.now;
        const activeThreadId = ThreadId.make("engineer:active-1");
        const activePtId = ProviderThreadId.make("pt-active");
        const archivedThreadId = ThreadId.make("engineer:archived-1");
        const archivedPtId = ProviderThreadId.make("pt-archived");
        const subagentPtId = ProviderThreadId.make("pt-subagent");
        const missingThreadId = ThreadId.make("data:missing-db");
        const missingPtId = ProviderThreadId.make("pt-missing");
        const codexThreadId = ThreadId.make("codex:root-1");
        const codexPtId = ProviderThreadId.make("pt-codex");

        const seedThread = (
          appThread: OrchestrationV2AppThread,
          providerThread: OrchestrationV2ProviderThread,
          extraProviderThreads: ReadonlyArray<OrchestrationV2ProviderThread> = [],
        ) =>
          Effect.gen(function* () {
            const commandId = CommandId.make(`cmd-seed-${appThread.id}`);
            const events: Array<OrchestrationV2DomainEvent> = [
              {
                id: yield* ids.allocate.event({ threadId: appThread.id, commandId }),
                type: "thread.created",
                threadId: appThread.id,
                providerInstanceId: appThread.providerInstanceId,
                occurredAt: now,
                payload: appThread,
              },
            ];
            for (const pt of [providerThread, ...extraProviderThreads]) {
              events.push({
                id: yield* ids.allocate.event({ threadId: appThread.id, commandId }),
                type: "provider-thread.updated",
                threadId: appThread.id,
                providerInstanceId: pt.providerInstanceId,
                occurredAt: now,
                payload: pt,
              });
            }
            yield* eventSink.commitCommand({
              commandId,
              threadId: appThread.id,
              commandType: "thread.create",
              acceptedAt: now,
              events,
              effects: [],
            });
          });

        yield* seedThread(
          makeAppThread({
            id: activeThreadId,
            providerInstanceId: agInstanceId,
            activeProviderThreadId: activePtId,
            now,
          }),
          makeProviderThread({
            id: activePtId,
            appThreadId: activeThreadId,
            providerInstanceId: agInstanceId,
            driver: ANTIGRAVITY_DRIVER,
            nativeId: activeUuid,
            now,
          }),
          [
            makeProviderThread({
              id: subagentPtId,
              appThreadId: activeThreadId,
              providerInstanceId: agInstanceId,
              driver: ANTIGRAVITY_DRIVER,
              nativeId: subagentUuid,
              ownerNodeId: NodeId.make("subagent-node-9"),
              now,
            }),
          ],
        );

        // Pre-seed step 10 as a historical compaction from an earlier run (with runId + ordinal 3)
        // to prove neither reconciler nor ProviderEventIngestor overwrites its runId/ordinal!
        const step10ItemId = ids.derive.turnItemFromProviderItem({
          driver: ANTIGRAVITY_DRIVER,
          nativeItemId: `${activeUuid}:checkpoint:10`,
        });
        const originalRunId = RunId.make("run-historical-1");
        const activeRootNodeId = NodeId.make(
          `node:thread:${encodeURIComponent(activeThreadId)}:root`,
        );
        const preSeededItem: OrchestrationV2TurnItem = {
          id: step10ItemId,
          threadId: activeThreadId,
          runId: originalRunId,
          nodeId: activeRootNodeId,
          providerThreadId: activePtId,
          providerTurnId: null,
          nativeItemRef: {
            driver: ANTIGRAVITY_DRIVER,
            nativeId: `${activeUuid}:checkpoint:10`,
            strength: "strong",
          },
          parentItemId: null,
          ordinal: 3,
          type: "compaction",
          driver: ANTIGRAVITY_DRIVER,
          status: "completed",
          title: "Context compacted",
          beforeTokenCount: 400_000,
          startedAt: DateTime.makeUnsafe(1_770_000_000_000),
          completedAt: DateTime.makeUnsafe(1_770_000_003_000),
          updatedAt: now,
        };
        yield* eventSink.commitCommand({
          commandId: CommandId.make("cmd-seed-step10"),
          threadId: activeThreadId,
          commandType: "provider-runtime.reconcile",
          acceptedAt: now,
          events: [
            {
              id: yield* ids.allocate.event({
                threadId: activeThreadId,
                commandId: CommandId.make("cmd-seed-step10"),
              }),
              type: "turn-item.updated",
              threadId: activeThreadId,
              nodeId: activeRootNodeId,
              providerInstanceId: agInstanceId,
              occurredAt: now,
              payload: preSeededItem,
            },
          ],
          effects: [],
        });
        const seededStep10 = yield* projections.getTurnItem({
          threadId: activeThreadId,
          itemId: step10ItemId,
        });
        assert.isNotNull(seededStep10);
        const originalOrdinal = seededStep10!.ordinal;

        yield* seedThread(
          makeAppThread({
            id: archivedThreadId,
            providerInstanceId: agInstanceId,
            activeProviderThreadId: archivedPtId,
            now,
            archivedAt: now,
          }),
          makeProviderThread({
            id: archivedPtId,
            appThreadId: archivedThreadId,
            providerInstanceId: agInstanceId,
            driver: ANTIGRAVITY_DRIVER,
            nativeId: archivedUuid,
            now,
          }),
        );

        yield* seedThread(
          makeAppThread({
            id: missingThreadId,
            providerInstanceId: agInstanceId,
            activeProviderThreadId: missingPtId,
            now,
          }),
          makeProviderThread({
            id: missingPtId,
            appThreadId: missingThreadId,
            providerInstanceId: agInstanceId,
            driver: ANTIGRAVITY_DRIVER,
            nativeId: missingUuid,
            now,
          }),
        );

        yield* seedThread(
          makeAppThread({
            id: codexThreadId,
            providerInstanceId: codexInstanceId,
            activeProviderThreadId: codexPtId,
            now,
          }),
          makeProviderThread({
            id: codexPtId,
            appThreadId: codexThreadId,
            providerInstanceId: codexInstanceId,
            driver: CODEX_DRIVER,
            nativeId: activeUuid,
            now,
          }),
        );

        // First reconciliation pass
        const firstRun = yield* reconcilePersistedAntigravityCompactions({ stateDir });
        assert.isNull(firstRun.continueDeferred);
        const first = firstRun.summary;
        assert.equal(first.totalEligibleThreads, 2);
        assert.equal(first.scannedThreads, 2); // active + missing (archived, subagent, codex excluded)
        assert.equal(first.deferredThreads, 0);
        assert.isFalse(first.budgetExhausted);
        assert.equal(first.updatedThreads, 2);
        assert.equal(first.projectedCompactions, 1); // step 40 only (step 10 already persisted!)
        assert.equal(first.unknownThreads, 1); // missingUuid DB not found

        // Verify step 10 kept original runId and ordinal 3!
        const step10After = yield* projections.getTurnItem({
          threadId: activeThreadId,
          itemId: step10ItemId,
        });
        assert.isNotNull(step10After);
        assert.equal(step10After!.runId, originalRunId);
        assert.equal(step10After!.ordinal, originalOrdinal);

        // Verify step 40 was projected on root node with strength="strong" and runId=null
        const step40ItemId = ids.derive.turnItemFromProviderItem({
          driver: ANTIGRAVITY_DRIVER,
          nativeItemId: `${activeUuid}:checkpoint:40`,
        });
        const step40After = yield* projections.getTurnItem({
          threadId: activeThreadId,
          itemId: step40ItemId,
        });
        assert.isNotNull(step40After);
        assert.equal(step40After!.type, "compaction");
        assert.isNull(step40After!.runId);
        assert.isNull(step40After!.providerTurnId);
        assert.equal(step40After!.nativeItemRef?.strength, "strong");
        if (step40After!.type === "compaction") {
          assert.equal(step40After!.beforeTokenCount, 500_000);
        }
        assert.isTrue(String(step40After!.nodeId).endsWith(":root"));

        // Verify zero compactions projected for archived or codex threads
        const excludedCounts = yield* sql.unsafe<{ readonly cnt: number }>(
          "SELECT COUNT(*) AS cnt FROM orchestration_v2_projection_turn_items WHERE thread_id IN (?, ?)",
          [archivedThreadId, codexThreadId],
        );
        assert.equal(excludedCounts[0]?.cnt, 0);

        // Verify zero runs created by reconciliation
        const runCountRows = yield* sql.unsafe<{ readonly cnt: number }>(
          "SELECT COUNT(*) AS cnt FROM orchestration_v2_projection_runs",
        );
        assert.equal(runCountRows[0]?.cnt, 0);

        // Verify ProviderEventIngestor belt-and-suspenders guard also preserves step 10's runId/ordinal
        yield* ingestor.ingestNormalized({
          providerSessionId: ProviderSessionId.make("provider-session-reconcile"),
          providerInstanceId: agInstanceId,
          threadId: activeThreadId,
          nodeId: activeRootNodeId,
          event: {
            type: "turn_item.updated",
            driver: ANTIGRAVITY_DRIVER,
            turnItem: {
              ...preSeededItem,
              runId: null,
              ordinal: 99,
            },
          },
        });
        const step10AfterIngest = yield* projections.getTurnItem({
          threadId: activeThreadId,
          itemId: step10ItemId,
        });
        assert.equal(step10AfterIngest!.runId, originalRunId);
        assert.equal(step10AfterIngest!.ordinal, originalOrdinal);

        // Verify ProviderEventIngestor STILL preserves later completed strong compaction updates
        // that enrich token counts (e.g. Claude post-resume compact_boundary adding pre/post tokens).
        const enrichedItemId = ids.derive.turnItemFromProviderItem({
          driver: ProviderDriverKind.make("claudeAgent"),
          nativeItemId: "claude-compact-enrichment-test",
        });
        yield* ingestor.ingestNormalized({
          providerSessionId: ProviderSessionId.make("provider-session-reconcile"),
          providerInstanceId: agInstanceId,
          threadId: activeThreadId,
          nodeId: activeRootNodeId,
          event: {
            type: "turn_item.updated",
            driver: ProviderDriverKind.make("claudeAgent"),
            turnItem: {
              id: enrichedItemId,
              threadId: activeThreadId,
              runId: originalRunId,
              nodeId: activeRootNodeId,
              providerThreadId: activePtId,
              providerTurnId: null,
              nativeItemRef: {
                driver: ProviderDriverKind.make("claudeAgent"),
                nativeId: "claude-compact-enrichment-test",
                strength: "strong",
              },
              parentItemId: null,
              ordinal: 50,
              type: "compaction",
              driver: ProviderDriverKind.make("claudeAgent"),
              status: "completed",
              title: "Context compacted",
              startedAt: now,
              completedAt: now,
              updatedAt: now,
            },
          },
        });
        yield* ingestor.ingestNormalized({
          providerSessionId: ProviderSessionId.make("provider-session-reconcile"),
          providerInstanceId: agInstanceId,
          threadId: activeThreadId,
          nodeId: activeRootNodeId,
          event: {
            type: "turn_item.updated",
            driver: ProviderDriverKind.make("claudeAgent"),
            turnItem: {
              id: enrichedItemId,
              threadId: activeThreadId,
              runId: originalRunId,
              nodeId: activeRootNodeId,
              providerThreadId: activePtId,
              providerTurnId: null,
              nativeItemRef: {
                driver: ProviderDriverKind.make("claudeAgent"),
                nativeId: "claude-compact-enrichment-test",
                strength: "strong",
              },
              parentItemId: null,
              ordinal: 50,
              type: "compaction",
              driver: ProviderDriverKind.make("claudeAgent"),
              status: "completed",
              title: "Context compacted",
              startedAt: now,
              completedAt: now,
              updatedAt: now,
              beforeTokenCount: 27_445,
              afterTokenCount: 1_192,
            },
          },
        });
        const enrichedAfterIngest = yield* projections.getTurnItem({
          threadId: activeThreadId,
          itemId: enrichedItemId,
        });
        assert.isNotNull(enrichedAfterIngest);
        if (enrichedAfterIngest?.type === "compaction") {
          assert.equal(enrichedAfterIngest.beforeTokenCount, 27_445);
          assert.equal(enrichedAfterIngest.afterTokenCount, 1_192);
        }

        // Second reconciliation pass: must be completely idempotent (0 updates, 0 projected)
        const secondRun = yield* reconcilePersistedAntigravityCompactions({ stateDir });
        assert.isNull(secondRun.continueDeferred);
        const second = secondRun.summary;
        assert.equal(second.totalEligibleThreads, 2);
        assert.equal(second.scannedThreads, 2);
        assert.equal(second.deferredThreads, 0);
        assert.isFalse(second.budgetExhausted);
        assert.equal(second.updatedThreads, 0);
        assert.equal(second.projectedCompactions, 0);
        assert.equal(second.unknownThreads, 1);
      }).pipe(Effect.provide(layerTest), Effect.scoped),
  );

  it.effect(
    "pins cursor before RUNNING step with non-null error_details, skips empty non-null error_details, and catches step 2 on next pass without duplicating step 3",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const crypto = yield* Crypto.Crypto;
        const eventSink = yield* EventSink.EventSinkV2;
        const projections = yield* ProjectionStore.ProjectionStoreV2;
        const ids = yield* IdAllocator.IdAllocatorV2;
        const sql = yield* SqlClient.SqlClient;

        const stateDir = yield* fs.makeTempDirectoryScoped({ prefix: "t3-ag-reconcile-3step-" });
        const agInstanceId = ProviderInstanceId.make("antigravity");
        const dirs = yield* resolveAntigravityInstanceDirectories(stateDir, agInstanceId).pipe(
          Effect.provideService(Crypto.Crypto, crypto),
          Effect.provideService(Path.Path, path),
        );
        const convDir = path.join(dirs.profile, "antigravity-acp", "conversations");
        yield* fs.makeDirectory(convDir, { recursive: true });

        const sessionUuid = "11111111-2222-4333-8444-555555555555";
        const dbPath = path.join(convDir, `${sessionUuid}.db`);
        const db = new NodeSqlite.DatabaseSync(dbPath);
        try {
          db.exec(`
            PRAGMA journal_mode = WAL;
            CREATE TABLE steps (
              idx INTEGER PRIMARY KEY,
              step_type INTEGER NOT NULL,
              status INTEGER NOT NULL,
              metadata BLOB,
              error_details BLOB
            );
            CREATE INDEX idx_steps_step_type ON steps(step_type);
          `);
          const insert = db.prepare(
            "INSERT INTO steps (idx, step_type, status, metadata, error_details) VALUES (?, 23, ?, ?, ?)",
          );
          insert.run(
            1,
            3,
            encodeCheckpointMetadata({
              startedMs: 1_770_000_000_000,
              completedMs: 1_770_000_001_000,
            }),
            new Uint8Array(0),
          );
          insert.run(
            2,
            2,
            encodeCheckpointMetadata({
              startedMs: 1_770_000_010_000,
              completedMs: 1_770_000_011_000,
            }),
            new Uint8Array([0x0a, 0x01]),
          );
          insert.run(
            3,
            3,
            encodeCheckpointMetadata({
              startedMs: 1_770_000_020_000,
              completedMs: 1_770_000_021_000,
              uncachedInput: 1_000,
              cachedInput: 300_000,
            }),
            null,
          );
        } finally {
          db.close();
        }

        const now = yield* DateTime.now;
        const threadId = ThreadId.make("thread-ag-3step");
        const ptId = ProviderThreadId.make("pt-ag-3step");
        const cmdId = CommandId.make("cmd-seed-3step");
        yield* eventSink.commitCommand({
          commandId: cmdId,
          threadId,
          commandType: "thread.create",
          acceptedAt: now,
          events: [
            {
              id: yield* ids.allocate.event({ threadId, commandId: cmdId }),
              type: "thread.created",
              threadId,
              occurredAt: now,
              payload: makeAppThread({
                id: threadId,
                providerInstanceId: agInstanceId,
                activeProviderThreadId: ptId,
                now,
              }),
            },
            {
              id: yield* ids.allocate.event({ threadId, commandId: cmdId }),
              type: "provider-thread.updated",
              threadId,
              providerInstanceId: agInstanceId,
              occurredAt: now,
              payload: makeProviderThread({
                id: ptId,
                appThreadId: threadId,
                providerInstanceId: agInstanceId,
                driver: ANTIGRAVITY_DRIVER,
                nativeId: sessionUuid,
                now,
              }),
            },
          ],
          effects: [],
        });

        // Pass 1: projects Step 3 ONLY, pins cursor at 1 (before RUNNING Step 2).
        const pass1 = yield* reconcilePersistedAntigravityCompactions({ stateDir });
        assert.equal(pass1.summary.projectedCompactions, 1);
        assert.equal(pass1.summary.updatedThreads, 1);

        const step1Id = ids.derive.turnItemFromProviderItem({
          driver: ANTIGRAVITY_DRIVER,
          nativeItemId: `${sessionUuid}:checkpoint:1`,
        });
        const step2Id = ids.derive.turnItemFromProviderItem({
          driver: ANTIGRAVITY_DRIVER,
          nativeItemId: `${sessionUuid}:checkpoint:2`,
        });
        const step3Id = ids.derive.turnItemFromProviderItem({
          driver: ANTIGRAVITY_DRIVER,
          nativeItemId: `${sessionUuid}:checkpoint:3`,
        });
        assert.isNull(yield* projections.getTurnItem({ threadId, itemId: step1Id }));
        assert.isNull(yield* projections.getTurnItem({ threadId, itemId: step2Id }));
        const step3Pass1 = yield* projections.getTurnItem({ threadId, itemId: step3Id });
        assert.isNotNull(step3Pass1);
        const ptPass1Rows = yield* sql.unsafe<{ readonly last_idx: number | null }>(
          "SELECT json_extract(payload_json, '$.nativeMetadata.antigravityCompactionCursor.lastTerminalStepIndex') AS last_idx FROM orchestration_v2_projection_provider_threads WHERE provider_thread_id = ?",
          [ptId],
        );
        assert.equal(ptPass1Rows[0]?.last_idx, 1);

        // Step 2 completes cleanly (DONE + error_details = NULL)
        const db2 = new NodeSqlite.DatabaseSync(dbPath);
        try {
          db2.prepare("UPDATE steps SET status = 3, error_details = NULL WHERE idx = 2").run();
        } finally {
          db2.close();
        }

        // Pass 2: projects Step 2 ONLY, does NOT duplicate Step 3, advances cursor to 3.
        const pass2 = yield* reconcilePersistedAntigravityCompactions({ stateDir });
        assert.equal(pass2.summary.projectedCompactions, 1);
        assert.equal(pass2.summary.updatedThreads, 1);
        assert.isNotNull(yield* projections.getTurnItem({ threadId, itemId: step2Id }));
        const step3Pass2 = yield* projections.getTurnItem({ threadId, itemId: step3Id });
        assert.equal(step3Pass2?.ordinal, step3Pass1!.ordinal);
        const ptPass2Rows = yield* sql.unsafe<{ readonly last_idx: number | null }>(
          "SELECT json_extract(payload_json, '$.nativeMetadata.antigravityCompactionCursor.lastTerminalStepIndex') AS last_idx FROM orchestration_v2_projection_provider_threads WHERE provider_thread_id = ?",
          [ptId],
        );
        assert.equal(ptPass2Rows[0]?.last_idx, 3);

        // Pass 3: completely idempotent.
        const pass3 = yield* reconcilePersistedAntigravityCompactions({ stateDir });
        assert.equal(pass3.summary.projectedCompactions, 0);
        assert.equal(pass3.summary.updatedThreads, 0);
      }).pipe(Effect.provide(layerTest), Effect.scoped),
  );

  it.effect(
    "caps startup reconciliation with wall-clock budget, yields to the event loop between threads, and defers remaining threads without dropping them",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const crypto = yield* Crypto.Crypto;
        const eventSink = yield* EventSink.EventSinkV2;
        const projections = yield* ProjectionStore.ProjectionStoreV2;
        const ids = yield* IdAllocator.IdAllocatorV2;
        const sql = yield* SqlClient.SqlClient;

        const stateDir = yield* fs.makeTempDirectoryScoped({ prefix: "t3-ag-reconcile-budget-" });
        const agInstanceId = ProviderInstanceId.make("antigravity");
        const dirs = yield* resolveAntigravityInstanceDirectories(stateDir, agInstanceId).pipe(
          Effect.provideService(Crypto.Crypto, crypto),
          Effect.provideService(Path.Path, path),
        );
        const convDir = path.join(dirs.profile, "antigravity-acp", "conversations");
        yield* fs.makeDirectory(convDir, { recursive: true });

        const uuids = [
          "10000000-0000-4000-8000-000000000001",
          "10000000-0000-4000-8000-000000000002",
          "10000000-0000-4000-8000-000000000003",
          "10000000-0000-4000-8000-000000000004",
          "10000000-0000-4000-8000-000000000005",
        ] as const;

        const now = yield* DateTime.now;
        for (let i = 0; i < uuids.length; i += 1) {
          const uuid = uuids[i]!;
          populateSyntheticConversationDb(path.join(convDir, `${uuid}.db`), [
            {
              idx: 10 + i,
              status: 3,
              startedMs: 1_770_000_000_000 + i * 1_000,
              completedMs: 1_770_000_005_000 + i * 1_000,
              uncachedInput: 1_000,
              cachedInput: 200_000 + i * 1_000,
            },
          ]);
          const threadId = ThreadId.make(`thread-ag-budget-${i + 1}`);
          const ptId = ProviderThreadId.make(`pt-ag-budget-${i + 1}`);
          const cmdId = CommandId.make(`cmd-seed-budget-${i + 1}`);
          yield* eventSink.commitCommand({
            commandId: cmdId,
            threadId,
            commandType: "thread.create",
            acceptedAt: now,
            events: [
              {
                id: yield* ids.allocate.event({ threadId, commandId: cmdId }),
                type: "thread.created",
                threadId,
                occurredAt: now,
                payload: makeAppThread({
                  id: threadId,
                  providerInstanceId: agInstanceId,
                  activeProviderThreadId: ptId,
                  now,
                }),
              },
              {
                id: yield* ids.allocate.event({ threadId, commandId: cmdId }),
                type: "provider-thread.updated",
                threadId,
                providerInstanceId: agInstanceId,
                occurredAt: now,
                payload: makeProviderThread({
                  id: ptId,
                  appThreadId: threadId,
                  providerInstanceId: agInstanceId,
                  driver: ANTIGRAVITY_DRIVER,
                  nativeId: uuid,
                  now,
                }),
              },
            ],
            effects: [],
          });
        }

        // Simulate each thread read consuming 650 ms under a 2,000 ms startup budget (100 ms headroom => 1,900 ms soft limit).
        // Threads 0 (650 ms) and 1 (1,300 ms) complete; thread 2's read crosses 1,900 ms (1,950 ms) and is deferred BEFORE projection/commit.
        let fakeClockMs = 0;
        let yieldCount = 0;
        let eventLoopInterleaved = false;
        const foregroundRun = yield* reconcilePersistedAntigravityCompactions({
          stateDir,
          startupBudgetMs: 2_000,
          nowMs: () => fakeClockMs,
          yieldBetweenThreads: Effect.callback<void>((resume) => {
            yieldCount += 1;
            const handle = setImmediate(() => {
              eventLoopInterleaved = true;
              resume(Effect.void);
            });
            return Effect.sync(() => {
              clearImmediate(handle);
            });
          }),
          readCompactions: (readInput) =>
            Effect.suspend(() => {
              fakeClockMs += 650;
              return readAntigravityCompactions(readInput);
            }),
        });

        assert.equal(foregroundRun.summary.totalEligibleThreads, 5);
        assert.equal(foregroundRun.summary.scannedThreads, 2);
        assert.equal(foregroundRun.summary.deferredThreads, 3);
        assert.equal(foregroundRun.summary.updatedThreads, 2);
        assert.equal(foregroundRun.summary.projectedCompactions, 2);
        assert.isTrue(foregroundRun.summary.budgetExhausted);
        assert.isAtMost(foregroundRun.summary.elapsedMs, 2_000);
        assert.equal(yieldCount, 2);
        assert.isTrue(eventLoopInterleaved);
        assert.isNotNull(foregroundRun.continueDeferred);

        // Run the deferred background continuation: all 3 remaining threads MUST complete.
        const deferredSummary = yield* foregroundRun.continueDeferred!;
        assert.equal(deferredSummary.totalEligibleThreads, 3);
        assert.equal(deferredSummary.scannedThreads, 3);
        assert.equal(deferredSummary.deferredThreads, 0);
        assert.equal(deferredSummary.updatedThreads, 3);
        assert.equal(deferredSummary.projectedCompactions, 3);
        assert.isFalse(deferredSummary.budgetExhausted);
        // Yields between thread 0->1 and 1->2 in the 3-thread deferred batch (2 + 2 = 4 total)
        assert.equal(yieldCount, 4);

        // Verify all 5 threads now have their compaction projected and cursor verified.
        for (let i = 0; i < uuids.length; i += 1) {
          const threadId = ThreadId.make(`thread-ag-budget-${i + 1}`);
          const ptId = ProviderThreadId.make(`pt-ag-budget-${i + 1}`);
          const itemId = ids.derive.turnItemFromProviderItem({
            driver: ANTIGRAVITY_DRIVER,
            nativeItemId: `${uuids[i]!}:checkpoint:${10 + i}`,
          });
          assert.isNotNull(yield* projections.getTurnItem({ threadId, itemId }));
          const ptRows = yield* sql.unsafe<{ readonly coverage: string | null }>(
            "SELECT json_extract(payload_json, '$.nativeMetadata.antigravityCompactionCursor.coverageState') AS coverage FROM orchestration_v2_projection_provider_threads WHERE provider_thread_id = ?",
            [ptId],
          );
          assert.equal(ptRows[0]?.coverage, "verified");
        }
      }).pipe(Effect.provide(layerTest), Effect.scoped),
  );

  it.live(
    "enforces strict wall-clock startup budget even when a persisted SQLite DB stalls for >=650ms",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const crypto = yield* Crypto.Crypto;
        const eventSink = yield* EventSink.EventSinkV2;
        const projections = yield* ProjectionStore.ProjectionStoreV2;
        const ids = yield* IdAllocator.IdAllocatorV2;

        const stateDir = yield* fs.makeTempDirectoryScoped({
          prefix: "t3-ag-reconcile-real-stall-",
        });
        const agInstanceId = ProviderInstanceId.make("antigravity");
        const dirs = yield* resolveAntigravityInstanceDirectories(stateDir, agInstanceId).pipe(
          Effect.provideService(Crypto.Crypto, crypto),
          Effect.provideService(Path.Path, path),
        );
        const convDir = path.join(dirs.profile, "antigravity-acp", "conversations");
        yield* fs.makeDirectory(convDir, { recursive: true });

        // Calibrate recursive CTE for a real >=650ms SQLite stall.
        const probeDb = new NodeSqlite.DatabaseSync(":memory:");
        let targetIterations: number;
        try {
          const probeIterations = 500_000;
          const probeStart = yield* Clock.currentTimeMillis;
          probeDb
            .prepare(
              `WITH RECURSIVE slow(n) AS (
                 SELECT 1
                 UNION ALL
                 SELECT n + 1 FROM slow WHERE n < ?
               )
               SELECT COUNT(*) AS cnt FROM slow`,
            )
            .get(probeIterations);
          const probeEnd = yield* Clock.currentTimeMillis;
          const probeMs = Math.max(1, probeEnd - probeStart);
          targetIterations = Math.max(
            probeIterations,
            Math.ceil((probeIterations / probeMs) * 800),
          );
        } finally {
          probeDb.close();
        }

        const stalledUuid1 = "20000000-0000-4000-8000-000000000001";
        const stalledUuid2 = "20000000-0000-4000-8000-000000000002";
        const healthyUuid = "20000000-0000-4000-8000-000000000003";

        for (const stalledUuid of [stalledUuid1, stalledUuid2]) {
          const stalledDb = new NodeSqlite.DatabaseSync(path.join(convDir, `${stalledUuid}.db`));
          try {
            stalledDb.exec(`
              CREATE VIEW steps AS
              WITH RECURSIVE slow(n) AS (
                SELECT 1
                UNION ALL
                SELECT n + 1 FROM slow WHERE n < ${targetIterations}
              )
              SELECT 1 AS idx, 23 AS step_type, 3 AS status, NULL AS metadata, NULL AS error_details
              FROM (SELECT COUNT(*) FROM slow);
            `);
          } finally {
            stalledDb.close();
          }
        }

        populateSyntheticConversationDb(path.join(convDir, `${healthyUuid}.db`), [
          {
            idx: 20,
            status: 3,
            startedMs: 1_770_000_000_000,
            completedMs: 1_770_000_005_000,
            uncachedInput: 1_000,
            cachedInput: 180_000,
          },
        ]);

        // Warm the worker pool once before measuring strict startup budget.
        const warmRes = yield* readAntigravityCompactions({
          profileDirectory: dirs.profile,
          sessionId: healthyUuid,
          afterStepIndex: -1,
        });
        assert.equal(warmRes.state, "ok");

        const now = yield* DateTime.now;
        const newerNow = DateTime.makeUnsafe(DateTime.toEpochMillis(now) + 10_000);
        const seedThread = (
          threadIdStr: string,
          ptIdStr: string,
          uuid: string,
          updatedAt: DateTime.Utc,
        ) =>
          Effect.gen(function* () {
            const threadId = ThreadId.make(threadIdStr);
            const ptId = ProviderThreadId.make(ptIdStr);
            const cmdId = CommandId.make(`cmd-seed-${threadIdStr}`);
            yield* eventSink.commitCommand({
              commandId: cmdId,
              threadId,
              commandType: "thread.create",
              acceptedAt: updatedAt,
              events: [
                {
                  id: yield* ids.allocate.event({ threadId, commandId: cmdId }),
                  type: "thread.created",
                  threadId,
                  occurredAt: updatedAt,
                  payload: makeAppThread({
                    id: threadId,
                    providerInstanceId: agInstanceId,
                    activeProviderThreadId: ptId,
                    now: updatedAt,
                  }),
                },
                {
                  id: yield* ids.allocate.event({ threadId, commandId: cmdId }),
                  type: "provider-thread.updated",
                  threadId,
                  providerInstanceId: agInstanceId,
                  occurredAt: updatedAt,
                  payload: makeProviderThread({
                    id: ptId,
                    appThreadId: threadId,
                    providerInstanceId: agInstanceId,
                    driver: ANTIGRAVITY_DRIVER,
                    nativeId: uuid,
                    now: updatedAt,
                  }),
                },
              ],
              effects: [],
            });
          });

        // Two stalled threads run first under ORDER BY t.updated_at DESC so the 300ms startup budget
        // is guaranteed to exhaust deterministically regardless of host speed, deferring the rest cleanly.
        const midNow = DateTime.makeUnsafe(DateTime.toEpochMillis(now) + 5_000);
        yield* seedThread("thread-ag-stall-1", "pt-ag-stall-1", stalledUuid1, newerNow);
        yield* seedThread("thread-ag-stall-2", "pt-ag-stall-2", stalledUuid2, midNow);
        yield* seedThread("thread-ag-healthy-3", "pt-ag-healthy-3", healthyUuid, now);

        const wallStart = yield* Clock.currentTimeMillis;
        const foreground = yield* reconcilePersistedAntigravityCompactions({
          stateDir,
          startupBudgetMs: 300,
        });
        const wallElapsedMs = (yield* Clock.currentTimeMillis) - wallStart;

        assert.isAtMost(foreground.summary.elapsedMs, 300);
        assert.isBelow(wallElapsedMs, 400);
        assert.isTrue(foreground.summary.budgetExhausted);
        assert.isAtLeast(foreground.summary.deferredThreads, 1);
        assert.isNotNull(foreground.continueDeferred);

        // Deferred continuation must still reconcile the healthy thread cleanly.
        yield* foreground.continueDeferred!;
        const healthyItemId = ids.derive.turnItemFromProviderItem({
          driver: ANTIGRAVITY_DRIVER,
          nativeItemId: `${healthyUuid}:checkpoint:20`,
        });
        assert.isNotNull(
          yield* projections.getTurnItem({
            threadId: ThreadId.make("thread-ag-healthy-3"),
            itemId: healthyItemId,
          }),
        );
      }).pipe(Effect.provide(layerTest), Effect.scoped),
  );

  it.live(
    "bounds foreground startup commit strictly under 2000ms during a 2160ms external app-DB write lock and completes cleanly on deferred continuation",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const tempRoot = yield* fs.makeTempDirectoryScoped({
          prefix: "t3-ag-reconcile-lock-probe-",
        });
        const stateDir = path.join(tempRoot, "state");
        const appDbPath = path.join(tempRoot, "app-state.sqlite");
        yield* fs.makeDirectory(stateDir, { recursive: true });

        const fileDbLayer = makeLayerTestWithDb(
          SqlitePersistence.layerFromPath(appDbPath).pipe(Layer.provide(NodeServices.layer)),
        );

        yield* Effect.gen(function* () {
          const sql = yield* SqlClient.SqlClient;
          const eventSink = yield* EventSink.EventSinkV2;
          const projections = yield* ProjectionStore.ProjectionStoreV2;
          const ids = yield* IdAllocator.IdAllocatorV2;
          const crypto = yield* Crypto.Crypto;

          const agInstanceId = ProviderInstanceId.make("antigravity-lock-probe");
          const dirs = yield* resolveAntigravityInstanceDirectories(stateDir, agInstanceId).pipe(
            Effect.provideService(Crypto.Crypto, crypto),
            Effect.provideService(Path.Path, path),
          );
          const convDir = path.join(dirs.profile, "antigravity-acp", "conversations");
          yield* fs.makeDirectory(convDir, { recursive: true });

          const now = yield* DateTime.now;
          const threadEntries = Array.from({ length: 5 }, (_, i) => ({
            threadId: ThreadId.make(`thread-lock-probe-${i + 1}`),
            providerThreadId: ProviderThreadId.make(`pt-lock-probe-${i + 1}`),
            uuid: `30000000-0000-4000-8000-00000000000${i + 1}`,
            stepIndex: 10 + i,
            updatedAt: DateTime.makeUnsafe(DateTime.toEpochMillis(now) + (5 - i) * 1_000),
          }));

          for (const entry of threadEntries) {
            populateSyntheticConversationDb(path.join(convDir, `${entry.uuid}.db`), [
              {
                idx: entry.stepIndex,
                status: 3,
                startedMs: 1_770_100_000_000,
                completedMs: 1_770_100_005_000,
                uncachedInput: 1_000,
                cachedInput: 150_000,
              },
            ]);
            const cmdId = CommandId.make(`cmd-seed-lock-${entry.threadId}`);
            yield* eventSink.commitCommand({
              commandId: cmdId,
              threadId: entry.threadId,
              commandType: "thread.create",
              acceptedAt: entry.updatedAt,
              events: [
                {
                  id: yield* ids.allocate.event({ threadId: entry.threadId, commandId: cmdId }),
                  type: "thread.created",
                  threadId: entry.threadId,
                  occurredAt: entry.updatedAt,
                  payload: makeAppThread({
                    id: entry.threadId,
                    providerInstanceId: agInstanceId,
                    activeProviderThreadId: entry.providerThreadId,
                    now: entry.updatedAt,
                  }),
                },
                {
                  id: yield* ids.allocate.event({ threadId: entry.threadId, commandId: cmdId }),
                  type: "provider-thread.updated",
                  threadId: entry.threadId,
                  providerInstanceId: agInstanceId,
                  occurredAt: entry.updatedAt,
                  payload: makeProviderThread({
                    id: entry.providerThreadId,
                    appThreadId: entry.threadId,
                    providerInstanceId: agInstanceId,
                    driver: ANTIGRAVITY_DRIVER,
                    nativeId: entry.uuid,
                    now: entry.updatedAt,
                  }),
                },
              ],
              effects: [],
            });
          }

          // Warm the off-thread compaction reader worker before holding the external app-DB lock.
          const warmRes = yield* readAntigravityCompactions({
            profileDirectory: dirs.profile,
            sessionId: threadEntries[0]!.uuid,
            afterStepIndex: -1,
          });
          assert.equal(warmRes.state, "ok");

          // Hold a real 2,160 ms SQLite write lock in an external worker on the disposable app DB.
          const lockWorker = new NodeWorkerThreads.Worker(
            `
            const { parentPort, workerData } = require("node:worker_threads");
            const { DatabaseSync } = require("node:sqlite");
            const db = new DatabaseSync(workerData.dbPath);
            db.exec("BEGIN IMMEDIATE;");
            parentPort.postMessage("locked");
            const sab = new SharedArrayBuffer(4);
            Atomics.wait(new Int32Array(sab), 0, 0, workerData.holdMs);
            db.exec("ROLLBACK;");
            db.close();
            parentPort.postMessage("released");
            `,
            { eval: true, workerData: { dbPath: appDbPath, holdMs: 2_160 } },
          );

          const lockReleased = new Promise<void>((resolve, reject) => {
            lockWorker.on("message", (msg) => {
              if (msg === "released") resolve();
            });
            lockWorker.on("error", reject);
          });

          try {
            yield* Effect.tryPromise(
              () =>
                new Promise<void>((resolve, reject) => {
                  const onMessage = (msg: unknown) => {
                    if (msg === "locked") {
                      lockWorker.off("message", onMessage);
                      resolve();
                    }
                  };
                  lockWorker.on("message", onMessage);
                  lockWorker.once("error", reject);
                }),
            );

            const wallStart = yield* Clock.currentTimeMillis;
            const foreground = yield* reconcilePersistedAntigravityCompactions({
              stateDir,
              startupBudgetMs: 2_000,
            });
            const wallElapsedMs = (yield* Clock.currentTimeMillis) - wallStart;

            // Foreground startup MUST finish strictly under 2,000 ms despite the 2,160 ms app-DB write lock.
            assert.isAtMost(wallElapsedMs, 1_950);
            assert.isAtMost(foreground.summary.elapsedMs, 1_950);
            assert.isTrue(foreground.summary.budgetExhausted);
            assert.equal(foreground.summary.deferredThreads, 5);
            assert.isNotNull(foreground.continueDeferred);

            // Original PRAGMA busy_timeout (5000ms) MUST be unconditionally restored.
            const pragmaRows = yield* sql.unsafe<{ readonly timeout: number }>(
              "PRAGMA busy_timeout;",
            );
            assert.equal(pragmaRows[0]?.timeout, 5_000);

            // Wait for the external 2,160 ms write lock to release, then run deferred continuation.
            yield* Effect.tryPromise(() => lockReleased);

            const deferred = yield* foreground.continueDeferred!;
            assert.equal(deferred.scannedThreads, 5);
            assert.equal(deferred.updatedThreads, 5);
            assert.equal(deferred.projectedCompactions, 5);
            assert.equal(deferred.deferredThreads, 0);

            for (const entry of threadEntries) {
              const itemId = ids.derive.turnItemFromProviderItem({
                driver: ANTIGRAVITY_DRIVER,
                nativeItemId: `${entry.uuid}:checkpoint:${entry.stepIndex}`,
              });
              assert.isNotNull(
                yield* projections.getTurnItem({
                  threadId: entry.threadId,
                  itemId,
                }),
              );
            }
          } finally {
            yield* Effect.tryPromise(() => lockWorker.terminate()).pipe(Effect.ignore);
          }
        }).pipe(Effect.provide(fileDbLayer), Effect.scoped);
      }).pipe(Effect.provide(NodeServices.layer), Effect.scoped),
  );

  it.effect(
    "preserves live active turn fields (status, lastRunOrdinal) and monotonic cursor advancement when deferred pass runs after a turn starts",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const sql = yield* SqlClient.SqlClient;
        const eventSink = yield* EventSink.EventSinkV2;
        const projections = yield* ProjectionStore.ProjectionStoreV2;
        const ids = yield* IdAllocator.IdAllocatorV2;
        const crypto = yield* Crypto.Crypto;

        const stateDir = yield* fs.makeTempDirectoryScoped({
          prefix: "t3-ag-reconcile-deferred-race-",
        });
        const agInstanceId = ProviderInstanceId.make("antigravity-deferred-race");
        const dirs = yield* resolveAntigravityInstanceDirectories(stateDir, agInstanceId).pipe(
          Effect.provideService(Crypto.Crypto, crypto),
          Effect.provideService(Path.Path, path),
        );
        const convDir = path.join(dirs.profile, "antigravity-acp", "conversations");
        yield* fs.makeDirectory(convDir, { recursive: true });

        const uuidFg = "40000000-0000-4000-8000-000000000001";
        const uuidActiveDeferred = "40000000-0000-4000-8000-000000000002";
        const uuidCursorAdvanced = "40000000-0000-4000-8000-000000000003";

        populateSyntheticConversationDb(path.join(convDir, `${uuidFg}.db`), [
          {
            idx: 4,
            status: 3,
            startedMs: 1_770_200_000_000,
            completedMs: 1_770_200_005_000,
            uncachedInput: 1_000,
            cachedInput: 120_000,
          },
        ]);
        populateSyntheticConversationDb(path.join(convDir, `${uuidActiveDeferred}.db`), [
          {
            idx: 9,
            status: 3,
            startedMs: 1_770_200_010_000,
            completedMs: 1_770_200_015_000,
            uncachedInput: 2_000,
            cachedInput: 160_000,
          },
        ]);
        populateSyntheticConversationDb(path.join(convDir, `${uuidCursorAdvanced}.db`), [
          {
            idx: 5,
            status: 3,
            startedMs: 1_770_200_020_000,
            completedMs: 1_770_200_025_000,
            uncachedInput: 1_500,
            cachedInput: 140_000,
          },
        ]);

        const now = yield* DateTime.now;
        const seedThread = (
          threadIdStr: string,
          ptIdStr: string,
          uuid: string,
          updatedAt: DateTime.Utc,
        ) =>
          Effect.gen(function* () {
            const threadId = ThreadId.make(threadIdStr);
            const ptId = ProviderThreadId.make(ptIdStr);
            const cmdId = CommandId.make(`cmd-seed-race-${threadIdStr}`);
            const providerThread = makeProviderThread({
              id: ptId,
              appThreadId: threadId,
              providerInstanceId: agInstanceId,
              driver: ANTIGRAVITY_DRIVER,
              nativeId: uuid,
              now: updatedAt,
            });
            yield* eventSink.commitCommand({
              commandId: cmdId,
              threadId,
              commandType: "thread.create",
              acceptedAt: updatedAt,
              events: [
                {
                  id: yield* ids.allocate.event({ threadId, commandId: cmdId }),
                  type: "thread.created",
                  threadId,
                  occurredAt: updatedAt,
                  payload: makeAppThread({
                    id: threadId,
                    providerInstanceId: agInstanceId,
                    activeProviderThreadId: ptId,
                    now: updatedAt,
                  }),
                },
                {
                  id: yield* ids.allocate.event({ threadId, commandId: cmdId }),
                  type: "provider-thread.updated",
                  threadId,
                  providerInstanceId: agInstanceId,
                  occurredAt: updatedAt,
                  payload: providerThread,
                },
              ],
              effects: [],
            });
            return providerThread;
          });

        const t3 = DateTime.makeUnsafe(DateTime.toEpochMillis(now) + 3_000);
        const t2 = DateTime.makeUnsafe(DateTime.toEpochMillis(now) + 2_000);
        const t1 = DateTime.makeUnsafe(DateTime.toEpochMillis(now) + 1_000);
        const deferredThreadId = ThreadId.make("thread-race-deferred");
        const advancedThreadId = ThreadId.make("thread-race-advanced");
        yield* seedThread("thread-race-fg", "pt-race-fg", uuidFg, t3);
        const deferredPt = yield* seedThread(
          deferredThreadId,
          "pt-race-deferred",
          uuidActiveDeferred,
          t2,
        );
        const advancedPt = yield* seedThread(
          advancedThreadId,
          "pt-race-advanced",
          uuidCursorAdvanced,
          t1,
        );

        // Controlled clock: let thread-race-fg complete in foreground, then exhaust budget so
        // thread-race-deferred and thread-race-advanced are deferred into continueDeferred.
        let fakeNowMs = 0;
        let readCount = 0;
        const foreground = yield* reconcilePersistedAntigravityCompactions({
          stateDir,
          startupBudgetMs: 100,
          nowMs: () => fakeNowMs,
          yieldBetweenThreads: Effect.sync(() => {
            fakeNowMs += 200;
          }),
          readCompactions: (readInput) => {
            readCount += 1;
            return readAntigravityCompactions(readInput);
          },
        });

        assert.equal(readCount, 1);
        assert.equal(foreground.summary.scannedThreads, 1);
        assert.equal(foreground.summary.deferredThreads, 2);
        assert.isNotNull(foreground.continueDeferred);

        // BEFORE running the deferred pass, simulate a live turn starting on thread-race-deferred:
        // sets status = "active", firstRunOrdinal = 1, lastRunOrdinal = 1, and nativeMetadata.title.
        const turnStartNow = DateTime.makeUnsafe(DateTime.toEpochMillis(now) + 10_000);
        const turnStartCmdId = CommandId.make("cmd-live-turn-start-deferred");
        yield* eventSink.commitCommand({
          commandId: turnStartCmdId,
          threadId: deferredThreadId,
          commandType: "provider-runtime.turn-start",
          acceptedAt: turnStartNow,
          events: [
            {
              id: yield* ids.allocate.event({
                threadId: deferredThreadId,
                commandId: turnStartCmdId,
              }),
              type: "provider-thread.updated",
              threadId: deferredThreadId,
              providerInstanceId: agInstanceId,
              occurredAt: turnStartNow,
              payload: {
                ...deferredPt,
                status: "active",
                firstRunOrdinal: 1,
                lastRunOrdinal: 1,
                nativeMetadata: {
                  title: "Live active turn",
                },
                updatedAt: turnStartNow,
              },
            },
          ],
          effects: [],
        });

        // Also simulate a live turn advancing thread-race-advanced's cursor to step 50 and marking it active.
        const advancedCmdId = CommandId.make("cmd-live-cursor-advance");
        yield* eventSink.commitCommand({
          commandId: advancedCmdId,
          threadId: advancedThreadId,
          commandType: "provider-runtime.turn-reconcile",
          acceptedAt: turnStartNow,
          events: [
            {
              id: yield* ids.allocate.event({
                threadId: advancedThreadId,
                commandId: advancedCmdId,
              }),
              type: "provider-thread.updated",
              threadId: advancedThreadId,
              providerInstanceId: agInstanceId,
              occurredAt: turnStartNow,
              payload: {
                ...advancedPt,
                status: "active",
                firstRunOrdinal: 1,
                lastRunOrdinal: 2,
                nativeMetadata: {
                  antigravityCompactionCursor: {
                    lastTerminalStepIndex: 50,
                    coverageState: "verified",
                    lastCheckedAt: DateTime.formatIso(turnStartNow),
                  },
                },
                updatedAt: turnStartNow,
              },
            },
          ],
          effects: [],
        });

        // Now run the deferred pass.
        const deferredSummary = yield* foreground.continueDeferred!;
        assert.equal(deferredSummary.scannedThreads, 2);
        assert.equal(deferredSummary.deferredThreads, 0);

        const decodePt = Schema.decodeUnknownEffect(
          Schema.fromJsonString(OrchestrationV2ProviderThreadJson),
        );

        // Verify thread-race-deferred kept status === "active", lastRunOrdinal === 1, and title,
        // while cleanly recording the compaction cursor and projecting the compaction item.
        const deferredRows = yield* sql<{ readonly payload_json: string }>`
          SELECT payload_json
          FROM orchestration_v2_projection_provider_threads
          WHERE provider_thread_id = ${deferredPt.id}
        `;
        const updatedDeferredPt = yield* decodePt(deferredRows[0]!.payload_json);
        assert.equal(updatedDeferredPt.status, "active");
        assert.equal(updatedDeferredPt.firstRunOrdinal, 1);
        assert.equal(updatedDeferredPt.lastRunOrdinal, 1);
        assert.equal(updatedDeferredPt.nativeMetadata?.title, "Live active turn");
        assert.equal(
          updatedDeferredPt.nativeMetadata?.antigravityCompactionCursor?.coverageState,
          "verified",
        );
        assert.equal(
          updatedDeferredPt.nativeMetadata?.antigravityCompactionCursor?.lastTerminalStepIndex,
          9,
        );
        const deferredItemId = ids.derive.turnItemFromProviderItem({
          driver: ANTIGRAVITY_DRIVER,
          nativeItemId: `${uuidActiveDeferred}:checkpoint:9`,
        });
        assert.isNotNull(
          yield* projections.getTurnItem({
            threadId: deferredThreadId,
            itemId: deferredItemId,
          }),
        );

        // Verify thread-race-advanced kept status === "active", lastRunOrdinal === 2, and did NOT regress cursor 50.
        const advancedRows = yield* sql<{ readonly payload_json: string }>`
          SELECT payload_json
          FROM orchestration_v2_projection_provider_threads
          WHERE provider_thread_id = ${advancedPt.id}
        `;
        const updatedAdvancedPt = yield* decodePt(advancedRows[0]!.payload_json);
        assert.equal(updatedAdvancedPt.status, "active");
        assert.equal(updatedAdvancedPt.lastRunOrdinal, 2);
        assert.equal(
          updatedAdvancedPt.nativeMetadata?.antigravityCompactionCursor?.lastTerminalStepIndex,
          50,
        );
      }).pipe(Effect.provide(layerTest), Effect.scoped),
  );

  it.live(
    "concurrent normal DB write never observes the 100ms foreground reconciliation busy_timeout under an external SQLite write lock",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const tempDir = yield* fs.makeTempDirectoryScoped({ prefix: "t3-reconcile-iso-" });
        const stateDir = path.join(tempDir, "state");
        const appDbPath = path.join(tempDir, "app-statev2.sqlite");

        const fileDbLayer = makeLayerTestWithDb(
          SqlitePersistence.layerFromPath(appDbPath).pipe(Layer.provide(NodeServices.layer)),
        );

        yield* Effect.gen(function* () {
          const sql = yield* SqlClient.SqlClient;
          const eventSink = yield* EventSink.EventSinkV2;
          const ids = yield* IdAllocator.IdAllocatorV2;
          const crypto = yield* Crypto.Crypto;

          const now = DateTime.makeUnsafe(1_770_150_000_000);
          const agInstanceId = ProviderInstanceId.make("antigravity-lock-iso");
          const dirs = yield* resolveAntigravityInstanceDirectories(stateDir, agInstanceId).pipe(
            Effect.provideService(Crypto.Crypto, crypto),
            Effect.provideService(Path.Path, path),
          );
          const convDir = path.join(dirs.profile, "antigravity-acp", "conversations");
          yield* fs.makeDirectory(convDir, { recursive: true });

          const threadId = ThreadId.make("thread-lock-iso-1");
          const providerThreadId = ProviderThreadId.make("pt-lock-iso-1");
          const uuid = "31000000-0000-4000-8000-000000000001";
          populateSyntheticConversationDb(path.join(convDir, `${uuid}.db`), [
            {
              idx: 12,
              status: 3,
              startedMs: 1_770_150_000_000,
              completedMs: 1_770_150_005_000,
              uncachedInput: 1_000,
              cachedInput: 120_000,
            },
          ]);

          const seedCmd = CommandId.make("cmd-seed-lock-iso-1");
          yield* eventSink.commitCommand({
            commandId: seedCmd,
            threadId,
            commandType: "thread.create",
            acceptedAt: now,
            events: [
              {
                id: yield* ids.allocate.event({ threadId, commandId: seedCmd }),
                type: "thread.created",
                threadId,
                occurredAt: now,
                payload: makeAppThread({
                  id: threadId,
                  providerInstanceId: agInstanceId,
                  activeProviderThreadId: providerThreadId,
                  now,
                }),
              },
              {
                id: yield* ids.allocate.event({ threadId, commandId: seedCmd }),
                type: "provider-thread.updated",
                threadId,
                providerInstanceId: agInstanceId,
                occurredAt: now,
                payload: makeProviderThread({
                  id: providerThreadId,
                  appThreadId: threadId,
                  providerInstanceId: agInstanceId,
                  driver: ANTIGRAVITY_DRIVER,
                  nativeId: uuid,
                  now,
                }),
              },
            ],
            effects: [],
          });

          yield* sql`CREATE TABLE concurrent_write_probe (id INTEGER PRIMARY KEY, note TEXT NOT NULL);`;

          // Warm child-process compaction reader before holding the external app-DB write lock.
          const warmRes = yield* readAntigravityCompactions({
            profileDirectory: dirs.profile,
            sessionId: uuid,
            afterStepIndex: -1,
          });
          assert.equal(warmRes.state, "ok");

          // Hold a real 900 ms external SQLite write lock (> 100 ms bounded timeout, < 5,000 ms default).
          const lockWorker = new NodeWorkerThreads.Worker(
            `
            const { parentPort, workerData } = require("node:worker_threads");
            const { DatabaseSync } = require("node:sqlite");
            const db = new DatabaseSync(workerData.dbPath);
            db.exec("BEGIN IMMEDIATE;");
            parentPort.postMessage("locked");
            const sab = new SharedArrayBuffer(4);
            Atomics.wait(new Int32Array(sab), 0, 0, workerData.holdMs);
            db.exec("ROLLBACK;");
            db.close();
            parentPort.postMessage("released");
            `,
            { eval: true, workerData: { dbPath: appDbPath, holdMs: 1_100 } },
          );

          const lockReleased = new Promise<void>((resolve, reject) => {
            lockWorker.on("message", (msg) => {
              if (msg === "released") resolve();
            });
            lockWorker.on("error", reject);
          });

          try {
            yield* Effect.tryPromise(
              () =>
                new Promise<void>((resolve, reject) => {
                  const onMessage = (msg: unknown) => {
                    if (msg === "locked") {
                      lockWorker.off("message", onMessage);
                      resolve();
                    }
                  };
                  lockWorker.on("message", onMessage);
                  lockWorker.once("error", reject);
                }),
            );

            // Fork the concurrent normal DB write OUTSIDE withWriterBusyTimeout so it runs in an
            // independent fiber context (default 5000 ms busy_timeout) and wakes at the exact moment
            // foreground reconciliation enters commitCommand under the 100 ms bounded timeout.
            const reconcileCommitEntered = yield* Deferred.make<void>();
            const concurrentNormalWriteFiber = yield* Effect.forkDetach(
              Deferred.await(reconcileCommitEntered).pipe(
                Effect.andThen(Effect.yieldNow),
                Effect.andThen(
                  sql.withTransaction(
                    Effect.gen(function* () {
                      const pragmaRows = yield* sql.unsafe<{ readonly timeout: number }>(
                        "PRAGMA busy_timeout;",
                      );
                      yield* sql`INSERT INTO concurrent_write_probe (note) VALUES ('survived-lock')`;
                      return pragmaRows[0]?.timeout ?? -1;
                    }),
                  ),
                ),
              ),
            );
            const instrumentedEventSink = EventSink.EventSinkV2.of({
              ...eventSink,
              commitCommand: (input) =>
                Effect.gen(function* () {
                  if (input.commandType === "provider-runtime.reconcile") {
                    yield* Deferred.succeed(reconcileCommitEntered, undefined);
                  }
                  return yield* eventSink.commitCommand(input);
                }),
            });
            const wallStart = yield* Clock.currentTimeMillis;

            const foreground = yield* reconcilePersistedAntigravityCompactions({
              stateDir,
              startupBudgetMs: 2_000,
            }).pipe(Effect.provideService(EventSink.EventSinkV2, instrumentedEventSink));
            const foregroundElapsedMs = (yield* Clock.currentTimeMillis) - wallStart;

            // Foreground startup MUST finish strictly <= 2,000 ms (and well before lock release).
            assert.isAtMost(foregroundElapsedMs, 1_950);
            assert.isTrue(foreground.summary.budgetExhausted);
            assert.equal(foreground.summary.deferredThreads, 1);

            // Wait for the concurrent normal DB write fiber — it MUST NOT fail early on 100 ms,
            // MUST observe PRAGMA busy_timeout === 5000, and MUST succeed cleanly once lock releases.
            const observedTimeout = yield* Fiber.join(concurrentNormalWriteFiber);
            assert.equal(observedTimeout, 5_000);

            yield* Effect.tryPromise(() => lockReleased);

            const probeRows = yield* sql<{ readonly note: string }>`
              SELECT note FROM concurrent_write_probe
            `;
            assert.deepEqual(
              probeRows.map((row) => row.note),
              ["survived-lock"],
            );

            const finalPragma = yield* sql.unsafe<{ readonly timeout: number }>(
              "PRAGMA busy_timeout;",
            );
            assert.equal(finalPragma[0]?.timeout, 5_000);

            // Deferred pass reconciles cleanly after lock release.
            const deferred = yield* foreground.continueDeferred!;
            assert.equal(deferred.scannedThreads, 1);
            assert.equal(deferred.updatedThreads, 1);
            assert.equal(deferred.projectedCompactions, 1);
          } finally {
            yield* Effect.tryPromise(() => lockWorker.terminate()).pipe(Effect.ignore);
          }
        }).pipe(Effect.provide(fileDbLayer), Effect.scoped);
      }).pipe(Effect.provide(NodeServices.layer), Effect.scoped),
  );

  it.effect(
    "writes 0 compactions and 0 cursor updates when a real thread.deleted event commits mid-read before the reconciliation transaction",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const sql = yield* SqlClient.SqlClient;
        const eventSink = yield* EventSink.EventSinkV2;
        const projections = yield* ProjectionStore.ProjectionStoreV2;
        const ids = yield* IdAllocator.IdAllocatorV2;
        const crypto = yield* Crypto.Crypto;

        const stateDir = yield* fs.makeTempDirectoryScoped({ prefix: "t3-reconcile-del-" });
        const now = DateTime.makeUnsafe(1_770_250_000_000);
        const agInstanceId = ProviderInstanceId.make("antigravity-del-midread");
        const dirs = yield* resolveAntigravityInstanceDirectories(stateDir, agInstanceId).pipe(
          Effect.provideService(Crypto.Crypto, crypto),
          Effect.provideService(Path.Path, path),
        );
        const convDir = path.join(dirs.profile, "antigravity-acp", "conversations");
        yield* fs.makeDirectory(convDir, { recursive: true });

        const threadId = ThreadId.make("thread-deleted-midread");
        const ptId = ProviderThreadId.make("pt-deleted-midread");
        const uuid = "32000000-0000-4000-8000-000000000001";
        populateSyntheticConversationDb(path.join(convDir, `${uuid}.db`), [
          {
            idx: 15,
            status: 3,
            startedMs: 1_770_250_000_000,
            completedMs: 1_770_250_005_000,
            uncachedInput: 1_500,
            cachedInput: 140_000,
          },
        ]);

        const appThread = makeAppThread({
          id: threadId,
          providerInstanceId: agInstanceId,
          activeProviderThreadId: ptId,
          now,
        });
        const providerThread = makeProviderThread({
          id: ptId,
          appThreadId: threadId,
          providerInstanceId: agInstanceId,
          driver: ANTIGRAVITY_DRIVER,
          nativeId: uuid,
          now,
        });

        const seedCmd = CommandId.make("cmd-seed-del-midread");
        yield* eventSink.commitCommand({
          commandId: seedCmd,
          threadId,
          commandType: "thread.create",
          acceptedAt: now,
          events: [
            {
              id: yield* ids.allocate.event({ threadId, commandId: seedCmd }),
              type: "thread.created",
              threadId,
              occurredAt: now,
              payload: appThread,
            },
            {
              id: yield* ids.allocate.event({ threadId, commandId: seedCmd }),
              type: "provider-thread.updated",
              threadId,
              providerInstanceId: agInstanceId,
              occurredAt: now,
              payload: providerThread,
            },
          ],
          effects: [],
        });

        const deleteNow = DateTime.makeUnsafe(1_770_250_010_000);
        const result = yield* reconcilePersistedAntigravityCompactions({
          stateDir,
          readCompactions: (input) =>
            Effect.gen(function* () {
              const readRes = yield* readAntigravityCompactions(input);
              // Commit a real `thread.deleted` event AFTER the scan and BEFORE reconciliation commits.
              const deleteCmd = CommandId.make("cmd-delete-midread");
              yield* eventSink.commitCommand({
                commandId: deleteCmd,
                threadId,
                commandType: "thread.delete",
                acceptedAt: deleteNow,
                events: [
                  {
                    id: yield* ids.allocate.event({ threadId, commandId: deleteCmd }),
                    type: "thread.deleted",
                    threadId,
                    occurredAt: deleteNow,
                    payload: {
                      ...appThread,
                      deletedAt: deleteNow,
                      updatedAt: deleteNow,
                    },
                  },
                ],
                effects: [],
              });
              return readRes;
            }).pipe(Effect.orDie),
        });

        assert.equal(result.summary.updatedThreads, 0);
        assert.equal(result.summary.projectedCompactions, 0);

        // Verify 0 compaction items exist for the deleted thread.
        const itemId = ids.derive.turnItemFromProviderItem({
          driver: ANTIGRAVITY_DRIVER,
          nativeItemId: `${uuid}:checkpoint:15`,
        });
        assert.isNull(yield* projections.getTurnItem({ threadId, itemId }));

        // Verify 0 cursor updates were written to the deleted thread's provider-thread row.
        const ptRows = yield* sql<{ readonly cursor: string | null }>`
          SELECT json_extract(payload_json, '$.nativeMetadata.antigravityCompactionCursor') AS cursor
          FROM orchestration_v2_projection_provider_threads
          WHERE provider_thread_id = ${ptId}
        `;
        assert.isNull(ptRows[0]?.cursor ?? null);

        // Verify 0 compaction/provider-thread events were appended after `thread.deleted`.
        const eventStore = yield* EventStore.EventStoreV2;
        const storedEvents = Array.from(yield* Stream.runCollect(eventStore.read({ threadId })));
        assert.deepEqual(
          storedEvents.map((row) => row.event.type),
          ["thread.created", "provider-thread.updated", "thread.deleted"],
        );
      }).pipe(Effect.provide(layerTest), Effect.scoped),
  );

  it.effect(
    "writes 0 compactions and 0 cursor updates when the provider_threads row is removed mid-read before the reconciliation transaction",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const sql = yield* SqlClient.SqlClient;
        const eventSink = yield* EventSink.EventSinkV2;
        const projections = yield* ProjectionStore.ProjectionStoreV2;
        const ids = yield* IdAllocator.IdAllocatorV2;
        const crypto = yield* Crypto.Crypto;

        const stateDir = yield* fs.makeTempDirectoryScoped({ prefix: "t3-reconcile-rmpt-" });
        const now = DateTime.makeUnsafe(1_770_260_000_000);
        const agInstanceId = ProviderInstanceId.make("antigravity-rmpt-midread");
        const dirs = yield* resolveAntigravityInstanceDirectories(stateDir, agInstanceId).pipe(
          Effect.provideService(Crypto.Crypto, crypto),
          Effect.provideService(Path.Path, path),
        );
        const convDir = path.join(dirs.profile, "antigravity-acp", "conversations");
        yield* fs.makeDirectory(convDir, { recursive: true });

        const threadId = ThreadId.make("thread-rmpt-midread");
        const ptId = ProviderThreadId.make("pt-rmpt-midread");
        const uuid = "33000000-0000-4000-8000-000000000001";
        populateSyntheticConversationDb(path.join(convDir, `${uuid}.db`), [
          {
            idx: 21,
            status: 3,
            startedMs: 1_770_260_000_000,
            completedMs: 1_770_260_005_000,
            uncachedInput: 1_200,
            cachedInput: 160_000,
          },
        ]);

        const seedCmd = CommandId.make("cmd-seed-rmpt-midread");
        yield* eventSink.commitCommand({
          commandId: seedCmd,
          threadId,
          commandType: "thread.create",
          acceptedAt: now,
          events: [
            {
              id: yield* ids.allocate.event({ threadId, commandId: seedCmd }),
              type: "thread.created",
              threadId,
              occurredAt: now,
              payload: makeAppThread({
                id: threadId,
                providerInstanceId: agInstanceId,
                activeProviderThreadId: ptId,
                now,
              }),
            },
            {
              id: yield* ids.allocate.event({ threadId, commandId: seedCmd }),
              type: "provider-thread.updated",
              threadId,
              providerInstanceId: agInstanceId,
              occurredAt: now,
              payload: makeProviderThread({
                id: ptId,
                appThreadId: threadId,
                providerInstanceId: agInstanceId,
                driver: ANTIGRAVITY_DRIVER,
                nativeId: uuid,
                now,
              }),
            },
          ],
          effects: [],
        });

        const result = yield* reconcilePersistedAntigravityCompactions({
          stateDir,
          readCompactions: (input) =>
            Effect.gen(function* () {
              const readRes = yield* readAntigravityCompactions(input);
              // Remove the provider_threads projection row AFTER the scan and BEFORE reconciliation commits.
              yield* sql`
                DELETE FROM orchestration_v2_projection_provider_threads
                WHERE provider_thread_id = ${ptId}
              `;
              return readRes;
            }).pipe(Effect.orDie),
        });

        assert.equal(result.summary.updatedThreads, 0);
        assert.equal(result.summary.projectedCompactions, 0);

        // Verify 0 compaction items exist for the thread.
        const itemId = ids.derive.turnItemFromProviderItem({
          driver: ANTIGRAVITY_DRIVER,
          nativeItemId: `${uuid}:checkpoint:21`,
        });
        assert.isNull(yield* projections.getTurnItem({ threadId, itemId }));

        // Verify provider_threads row was NOT re-created and 0 events were appended after seed.
        const ptCountRows = yield* sql<{ readonly count: number }>`
          SELECT COUNT(*) AS count
          FROM orchestration_v2_projection_provider_threads
          WHERE provider_thread_id = ${ptId}
        `;
        assert.equal(ptCountRows[0]?.count, 0);

        const eventStore = yield* EventStore.EventStoreV2;
        const storedEvents = Array.from(yield* Stream.runCollect(eventStore.read({ threadId })));
        assert.deepEqual(
          storedEvents.map((row) => row.event.type),
          ["thread.created", "provider-thread.updated"],
        );
      }).pipe(Effect.provide(layerTest), Effect.scoped),
  );
  it.live(
    "bounds foreground startup <= 2000ms when a same-process fiber holds writer.lock for 2400ms BEFORE initial scan (both file readerWorker and writer-only fallback)",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const tempDir = yield* fs.makeTempDirectoryScoped({ prefix: "t3-reconcile-sameproc-pre-" });
        const stateDir = path.join(tempDir, "state");
        const appDbPath = path.join(tempDir, "app-statev2.sqlite");

        const fileDbLayer = makeLayerTestWithDb(
          SqlitePersistence.layerFromPath(appDbPath).pipe(Layer.provide(NodeServices.layer)),
        );

        const seedFiveEligibleThreads = (agInstanceId: ProviderInstanceId) =>
          Effect.gen(function* () {
            const eventSink = yield* EventSink.EventSinkV2;
            const ids = yield* IdAllocator.IdAllocatorV2;
            const crypto = yield* Crypto.Crypto;
            const now = DateTime.makeUnsafe(1_770_300_000_000);
            const dirs = yield* resolveAntigravityInstanceDirectories(stateDir, agInstanceId).pipe(
              Effect.provideService(Crypto.Crypto, crypto),
              Effect.provideService(Path.Path, path),
            );
            const convDir = path.join(dirs.profile, "antigravity-acp", "conversations");
            yield* fs.makeDirectory(convDir, { recursive: true });

            for (let i = 1; i <= 5; i += 1) {
              const threadId = ThreadId.make(`thread-sameproc-pre-${agInstanceId}-${i}`);
              const providerThreadId = ProviderThreadId.make(
                `pt-sameproc-pre-${agInstanceId}-${i}`,
              );
              const uuid = `34000000-0000-4000-8000-00000000000${i}`;
              populateSyntheticConversationDb(path.join(convDir, `${uuid}.db`), [
                {
                  idx: 10 + i,
                  status: 3,
                  startedMs: 1_770_300_000_000 + i * 1_000,
                  completedMs: 1_770_300_005_000 + i * 1_000,
                  uncachedInput: 1_000,
                  cachedInput: 150_000,
                },
              ]);
              const seedCmd = CommandId.make(`cmd-seed-sameproc-pre-${agInstanceId}-${i}`);
              yield* eventSink.commitCommand({
                commandId: seedCmd,
                threadId,
                commandType: "thread.create",
                acceptedAt: now,
                events: [
                  {
                    id: yield* ids.allocate.event({ threadId, commandId: seedCmd }),
                    type: "thread.created",
                    threadId,
                    occurredAt: now,
                    payload: makeAppThread({
                      id: threadId,
                      providerInstanceId: agInstanceId,
                      activeProviderThreadId: providerThreadId,
                      now,
                    }),
                  },
                  {
                    id: yield* ids.allocate.event({ threadId, commandId: seedCmd }),
                    type: "provider-thread.updated",
                    threadId,
                    providerInstanceId: agInstanceId,
                    occurredAt: now,
                    payload: makeProviderThread({
                      id: providerThreadId,
                      appThreadId: threadId,
                      providerInstanceId: agInstanceId,
                      driver: ANTIGRAVITY_DRIVER,
                      nativeId: uuid,
                      now,
                    }),
                  },
                ],
                effects: [],
              });
            }
          });

        // Part A: Disposable file app DB (production config: readerWorker + checkpointWorker)
        yield* Effect.gen(function* () {
          const sql = yield* SqlClient.SqlClient;
          yield* seedFiveEligibleThreads(ProviderInstanceId.make("antigravity-sameproc-pre-file"));
          yield* sql`CREATE TABLE sameproc_holder_probe (id INTEGER PRIMARY KEY, note TEXT NOT NULL);`;

          const holderEntered = yield* Deferred.make<void>();
          const releaseHolder = yield* Deferred.make<void>();
          const holderFiber = yield* Effect.forkChild(
            sql.withTransaction(
              Effect.gen(function* () {
                const beforePragma = yield* sql.unsafe<{ readonly timeout: number }>(
                  "PRAGMA busy_timeout;",
                );
                yield* sql`INSERT INTO sameproc_holder_probe (note) VALUES ('pre-scan-held')`;
                yield* Deferred.succeed(holderEntered, undefined);
                yield* Deferred.await(releaseHolder);
                const afterPragma = yield* sql.unsafe<{ readonly timeout: number }>(
                  "PRAGMA busy_timeout;",
                );
                return {
                  before: beforePragma[0]?.timeout ?? -1,
                  after: afterPragma[0]?.timeout ?? -1,
                };
              }),
            ),
          );

          yield* Deferred.await(holderEntered);

          const startMs = yield* Clock.currentTimeMillis;
          const foreground = yield* reconcilePersistedAntigravityCompactions({
            stateDir,
            startupBudgetMs: 2_000,
          });
          const elapsedMs = (yield* Clock.currentTimeMillis) - startMs;

          assert.isAtMost(elapsedMs, 1_000);
          assert.isTrue(foreground.summary.budgetExhausted);
          assert.equal(foreground.summary.totalEligibleThreads, 5);
          assert.equal(foreground.summary.scannedThreads, 0);
          assert.equal(foreground.summary.deferredThreads, 5);
          assert.equal(foreground.summary.updatedThreads, 0);
          assert.equal(foreground.summary.projectedCompactions, 0);
          assert.isNotNull(foreground.continueDeferred);

          // Holder is STILL holding writer.lock until explicitly released after foreground returned.
          yield* Deferred.succeed(releaseHolder, undefined);
          const holderPragmas = yield* Fiber.join(holderFiber);
          assert.equal(holderPragmas.before, 5_000);
          assert.equal(holderPragmas.after, 5_000);

          const probeRows = yield* sql<{ readonly note: string }>`
            SELECT note FROM sameproc_holder_probe
          `;
          assert.deepEqual(
            probeRows.map((row) => row.note),
            ["pre-scan-held"],
          );

          const finalPragma = yield* sql.unsafe<{ readonly timeout: number }>(
            "PRAGMA busy_timeout;",
          );
          assert.equal(finalPragma[0]?.timeout, 5_000);

          // Zero compactions or cursors were written during foreground; deferred pass reconciles all 5.
          const compactionsBeforeDeferred = yield* sql<{ readonly count: number }>`
            SELECT COUNT(*) AS count
            FROM orchestration_v2_projection_turn_items
            WHERE type = 'compaction'
          `;
          assert.equal(compactionsBeforeDeferred[0]?.count, 0);

          const deferred = yield* foreground.continueDeferred!;
          assert.equal(deferred.scannedThreads, 5);
          assert.equal(deferred.updatedThreads, 5);
          assert.equal(deferred.projectedCompactions, 5);
        }).pipe(Effect.provide(fileDbLayer), Effect.scoped);

        // Part B: Single-connection fallback (no readerWorker) — initial scan itself hits writer.lock
        yield* Effect.gen(function* () {
          const sql = yield* SqlClient.SqlClient;
          yield* seedFiveEligibleThreads(ProviderInstanceId.make("antigravity-sameproc-pre-mem"));
          yield* sql`CREATE TABLE sameproc_mem_probe (id INTEGER PRIMARY KEY, note TEXT NOT NULL);`;

          const holderEntered = yield* Deferred.make<void>();
          const releaseHolder = yield* Deferred.make<void>();
          const holderFiber = yield* Effect.forkChild(
            sql.withTransaction(
              Effect.gen(function* () {
                const beforePragma = yield* sql.unsafe<{ readonly timeout: number }>(
                  "PRAGMA busy_timeout;",
                );
                yield* sql`INSERT INTO sameproc_mem_probe (note) VALUES ('mem-pre-scan-held')`;
                yield* Deferred.succeed(holderEntered, undefined);
                yield* Deferred.await(releaseHolder);
                const afterPragma = yield* sql.unsafe<{ readonly timeout: number }>(
                  "PRAGMA busy_timeout;",
                );
                return {
                  before: beforePragma[0]?.timeout ?? -1,
                  after: afterPragma[0]?.timeout ?? -1,
                };
              }),
            ),
          );

          yield* Deferred.await(holderEntered);

          const startMs = yield* Clock.currentTimeMillis;
          const foreground = yield* reconcilePersistedAntigravityCompactions({
            stateDir,
            startupBudgetMs: 2_000,
          });
          const elapsedMs = (yield* Clock.currentTimeMillis) - startMs;

          assert.isAtMost(elapsedMs, 1_000);
          assert.isTrue(foreground.summary.budgetExhausted);
          assert.equal(foreground.summary.updatedThreads, 0);
          assert.equal(foreground.summary.projectedCompactions, 0);
          assert.isNotNull(foreground.continueDeferred);

          yield* Deferred.succeed(releaseHolder, undefined);
          const holderPragmas = yield* Fiber.join(holderFiber);
          assert.equal(holderPragmas.before, 5_000);
          assert.equal(holderPragmas.after, 5_000);

          const deferred = yield* foreground.continueDeferred!;
          assert.equal(deferred.totalEligibleThreads, 5);
          assert.equal(deferred.scannedThreads, 5);
          assert.equal(deferred.updatedThreads, 5);
          assert.equal(deferred.projectedCompactions, 5);
        }).pipe(Effect.provide(layerTest), Effect.scoped);
      }).pipe(Effect.provide(NodeServices.layer), Effect.scoped),
  );

  it.live(
    "bounds foreground startup <= 2000ms when a same-process fiber acquires writer.lock for 2400ms AFTER the first native read",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const tempDir = yield* fs.makeTempDirectoryScoped({ prefix: "t3-reconcile-sameproc-mid-" });
        const stateDir = path.join(tempDir, "state");
        const appDbPath = path.join(tempDir, "app-statev2.sqlite");

        const fileDbLayer = makeLayerTestWithDb(
          SqlitePersistence.layerFromPath(appDbPath).pipe(Layer.provide(NodeServices.layer)),
        );

        yield* Effect.gen(function* () {
          const sql = yield* SqlClient.SqlClient;
          const eventSink = yield* EventSink.EventSinkV2;
          const ids = yield* IdAllocator.IdAllocatorV2;
          const crypto = yield* Crypto.Crypto;

          const now = DateTime.makeUnsafe(1_770_350_000_000);
          const agInstanceId = ProviderInstanceId.make("antigravity-sameproc-mid");
          const dirs = yield* resolveAntigravityInstanceDirectories(stateDir, agInstanceId).pipe(
            Effect.provideService(Crypto.Crypto, crypto),
            Effect.provideService(Path.Path, path),
          );
          const convDir = path.join(dirs.profile, "antigravity-acp", "conversations");
          yield* fs.makeDirectory(convDir, { recursive: true });

          for (let i = 1; i <= 5; i += 1) {
            const threadId = ThreadId.make(`thread-sameproc-mid-${i}`);
            const providerThreadId = ProviderThreadId.make(`pt-sameproc-mid-${i}`);
            const uuid = `35000000-0000-4000-8000-00000000000${i}`;
            populateSyntheticConversationDb(path.join(convDir, `${uuid}.db`), [
              {
                idx: 20 + i,
                status: 3,
                startedMs: 1_770_350_000_000 + i * 1_000,
                completedMs: 1_770_350_005_000 + i * 1_000,
                uncachedInput: 1_200,
                cachedInput: 160_000,
              },
            ]);
            const seedCmd = CommandId.make(`cmd-seed-sameproc-mid-${i}`);
            yield* eventSink.commitCommand({
              commandId: seedCmd,
              threadId,
              commandType: "thread.create",
              acceptedAt: now,
              events: [
                {
                  id: yield* ids.allocate.event({ threadId, commandId: seedCmd }),
                  type: "thread.created",
                  threadId,
                  occurredAt: now,
                  payload: makeAppThread({
                    id: threadId,
                    providerInstanceId: agInstanceId,
                    activeProviderThreadId: providerThreadId,
                    now,
                  }),
                },
                {
                  id: yield* ids.allocate.event({ threadId, commandId: seedCmd }),
                  type: "provider-thread.updated",
                  threadId,
                  providerInstanceId: agInstanceId,
                  occurredAt: now,
                  payload: makeProviderThread({
                    id: providerThreadId,
                    appThreadId: threadId,
                    providerInstanceId: agInstanceId,
                    driver: ANTIGRAVITY_DRIVER,
                    nativeId: uuid,
                    now,
                  }),
                },
              ],
              effects: [],
            });
          }

          yield* sql`CREATE TABLE sameproc_mid_probe (id INTEGER PRIMARY KEY, note TEXT NOT NULL);`;

          const releaseHolder = yield* Deferred.make<void>();
          const holderFiberRef: {
            current: Fiber.Fiber<
              { readonly before: number; readonly after: number },
              SqlError.SqlError
            > | null;
          } = { current: null };
          let firstReadObserved = false;

          const startMs = yield* Clock.currentTimeMillis;
          const foreground = yield* reconcilePersistedAntigravityCompactions({
            stateDir,
            startupBudgetMs: 2_000,
            readCompactions: (readInput) =>
              Effect.gen(function* () {
                const res = yield* readAntigravityCompactions(readInput);
                if (!firstReadObserved) {
                  firstReadObserved = true;
                  const holderEntered = yield* Deferred.make<void>();
                  holderFiberRef.current = yield* Effect.forkDetach(
                    sql.withTransaction(
                      Effect.gen(function* () {
                        const beforePragma = yield* sql.unsafe<{ readonly timeout: number }>(
                          "PRAGMA busy_timeout;",
                        );
                        yield* sql`INSERT INTO sameproc_mid_probe (note) VALUES ('post-read-held')`;
                        yield* Deferred.succeed(holderEntered, undefined);
                        yield* Deferred.await(releaseHolder);
                        const afterPragma = yield* sql.unsafe<{ readonly timeout: number }>(
                          "PRAGMA busy_timeout;",
                        );
                        return {
                          before: beforePragma[0]?.timeout ?? -1,
                          after: afterPragma[0]?.timeout ?? -1,
                        };
                      }),
                    ),
                  );
                  yield* Deferred.await(holderEntered);
                }
                return res;
              }),
          });
          const elapsedMs = (yield* Clock.currentTimeMillis) - startMs;

          assert.isTrue(firstReadObserved);
          assert.isAtMost(elapsedMs, 1_000);
          assert.isTrue(foreground.summary.budgetExhausted);
          assert.equal(foreground.summary.totalEligibleThreads, 5);
          assert.equal(foreground.summary.scannedThreads, 0);
          assert.equal(foreground.summary.deferredThreads, 5);
          assert.equal(foreground.summary.updatedThreads, 0);
          assert.equal(foreground.summary.projectedCompactions, 0);
          assert.isNotNull(foreground.continueDeferred);

          const joinedHolderFiber = holderFiberRef.current;
          assert.isNotNull(joinedHolderFiber);
          if (joinedHolderFiber === null) return;
          yield* Deferred.succeed(releaseHolder, undefined);
          const holderPragmas = yield* Fiber.join(joinedHolderFiber);
          assert.equal(holderPragmas.before, 5_000);
          assert.equal(holderPragmas.after, 5_000);

          const probeRows = yield* sql<{ readonly note: string }>`
            SELECT note FROM sameproc_mid_probe
          `;
          assert.deepEqual(
            probeRows.map((row) => row.note),
            ["post-read-held"],
          );

          const finalPragma = yield* sql.unsafe<{ readonly timeout: number }>(
            "PRAGMA busy_timeout;",
          );
          assert.equal(finalPragma[0]?.timeout, 5_000);

          const compactionsBeforeDeferred = yield* sql<{ readonly count: number }>`
            SELECT COUNT(*) AS count
            FROM orchestration_v2_projection_turn_items
            WHERE type = 'compaction'
          `;
          assert.equal(compactionsBeforeDeferred[0]?.count, 0);

          const deferred = yield* foreground.continueDeferred!;
          assert.equal(deferred.scannedThreads, 5);
          assert.equal(deferred.updatedThreads, 5);
          assert.equal(deferred.projectedCompactions, 5);
        }).pipe(Effect.provide(fileDbLayer), Effect.scoped);
      }).pipe(Effect.provide(NodeServices.layer), Effect.scoped),
  );

  it.effect(
    "defers foreground 250ms read-timeouts without stamping unknown/read-timeout and reconciles slow active-WAL threads in the 2000ms deferred pass",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const sql = yield* SqlClient.SqlClient;
        const projections = yield* ProjectionStore.ProjectionStoreV2;
        const eventSink = yield* EventSink.EventSinkV2;
        const ids = yield* IdAllocator.IdAllocatorV2;

        const stateDir = yield* fs.makeTempDirectoryScoped({
          prefix: "t3-ag-reconcile-fg-timeout-defer-",
        });
        const agInstanceId = ProviderInstanceId.make("antigravity");
        const now = DateTime.makeUnsafe(1_770_400_000_000);
        const slowUuid = "40000000-0000-4000-8000-000000000001";
        const fastUuid = "40000000-0000-4000-8000-000000000002";
        const hungUuid = "40000000-0000-4000-8000-000000000003";

        const seedThread = (
          threadIdStr: string,
          ptIdStr: string,
          uuid: string,
          updatedAt: DateTime.Utc,
        ) =>
          Effect.gen(function* () {
            const threadId = ThreadId.make(threadIdStr);
            const ptId = ProviderThreadId.make(ptIdStr);
            const cmdId = CommandId.make(`cmd-seed-${threadIdStr}`);
            yield* eventSink.commitCommand({
              commandId: cmdId,
              threadId,
              commandType: "thread.create",
              acceptedAt: updatedAt,
              events: [
                {
                  id: yield* ids.allocate.event({ threadId, commandId: cmdId }),
                  type: "thread.created",
                  threadId,
                  occurredAt: updatedAt,
                  payload: makeAppThread({
                    id: threadId,
                    providerInstanceId: agInstanceId,
                    activeProviderThreadId: ptId,
                    now: updatedAt,
                  }),
                },
                {
                  id: yield* ids.allocate.event({ threadId, commandId: cmdId }),
                  type: "provider-thread.updated",
                  threadId,
                  providerInstanceId: agInstanceId,
                  occurredAt: updatedAt,
                  payload: makeProviderThread({
                    id: ptId,
                    appThreadId: threadId,
                    providerInstanceId: agInstanceId,
                    driver: ANTIGRAVITY_DRIVER,
                    nativeId: uuid,
                    now: updatedAt,
                  }),
                },
              ],
              effects: [],
            });
          });

        // Order by updated_at DESC: slow (600ms) first, fast second, hung (>2000ms) third.
        yield* seedThread(
          "thread-fg-defer-slow",
          "pt-fg-defer-slow",
          slowUuid,
          DateTime.makeUnsafe(DateTime.toEpochMillis(now) + 20_000),
        );
        yield* seedThread(
          "thread-fg-defer-fast",
          "pt-fg-defer-fast",
          fastUuid,
          DateTime.makeUnsafe(DateTime.toEpochMillis(now) + 10_000),
        );
        yield* seedThread("thread-fg-defer-hung", "pt-fg-defer-hung", hungUuid, now);

        const slowFgStarted = yield* Deferred.make<void>();
        const slowDeferredStarted = yield* Deferred.make<void>();
        const hungDeferredStarted = yield* Deferred.make<void>();
        const readAttemptsBySession = new Map<string, number>();
        let fakeNowMs = 0;

        const readCompactions: typeof readAntigravityCompactions = ({ sessionId }) => {
          const attempt = (readAttemptsBySession.get(sessionId) ?? 0) + 1;
          readAttemptsBySession.set(sessionId, attempt);
          if (sessionId === slowUuid) {
            return Effect.gen(function* () {
              yield* Deferred.succeed(
                attempt === 1 ? slowFgStarted : slowDeferredStarted,
                undefined,
              );
              yield* Effect.sleep("600 millis");
              return {
                state: "ok" as const,
                nextTerminalStepIndex: 42,
                compactions: [
                  {
                    stepIndex: 42,
                    nativeItemId: `${slowUuid}:checkpoint:42`,
                    startedAt: DateTime.makeUnsafe(1_770_400_001_000),
                    completedAt: DateTime.makeUnsafe(1_770_400_006_000),
                    beforeTokenCount: 195_000,
                  },
                ],
              };
            });
          }
          if (sessionId === fastUuid) {
            return Effect.succeed({
              state: "ok" as const,
              nextTerminalStepIndex: 11,
              compactions: [
                {
                  stepIndex: 11,
                  nativeItemId: `${fastUuid}:checkpoint:11`,
                  startedAt: DateTime.makeUnsafe(1_770_400_002_000),
                  completedAt: DateTime.makeUnsafe(1_770_400_007_000),
                  beforeTokenCount: 120_000,
                },
              ],
            });
          }
          return Deferred.succeed(hungDeferredStarted, undefined).pipe(
            Effect.andThen(Effect.never),
          );
        };

        const foregroundFiber = yield* reconcilePersistedAntigravityCompactions({
          stateDir,
          startupBudgetMs: 2_000,
          nowMs: () => fakeNowMs,
          yieldBetweenThreads: Effect.void,
          readCompactions,
        }).pipe(Effect.forkScoped);

        yield* Deferred.await(slowFgStarted);
        fakeNowMs += 250;
        yield* TestClock.adjust("250 millis");
        const foreground = yield* Fiber.join(foregroundFiber);

        // Foreground must stay strictly within 2,000ms and defer the slow thread cleanly
        // (instead of stamping unknown/read-timeout when remaining startup budget > 250ms).
        assert.isAtMost(foreground.summary.elapsedMs, 2_000);
        assert.isTrue(foreground.summary.budgetExhausted);
        assert.equal(foreground.summary.scannedThreads, 0);
        assert.equal(foreground.summary.deferredThreads, 3);
        assert.equal(foreground.summary.unknownThreads, 0);
        assert.isNotNull(foreground.continueDeferred);

        const slowPtBeforeDeferredRows = yield* sql<{ readonly payload_json: string }>`
          SELECT payload_json FROM orchestration_v2_projection_provider_threads
          WHERE provider_thread_id = 'pt-fg-defer-slow'
        `;
        const slowPtBeforeDeferred = yield* decodeProviderThreadJson(
          slowPtBeforeDeferredRows[0]!.payload_json,
        );
        assert.isUndefined(slowPtBeforeDeferred.nativeMetadata?.antigravityCompactionCursor);

        // Post-activation deferred pass uses DEFERRED_PER_THREAD_READ_TIMEOUT_MS (2,000 ms):
        // the 600ms slow thread and fast thread both verify cleanly, while the truly hung thread
        // fails closed as unknown/read-timeout at 2,000ms.
        const deferredFiber = yield* foreground.continueDeferred!.pipe(Effect.forkScoped);
        yield* Deferred.await(slowDeferredStarted);
        fakeNowMs += 600;
        yield* TestClock.adjust("600 millis");
        yield* Deferred.await(hungDeferredStarted);
        fakeNowMs += 2_000;
        yield* TestClock.adjust("2000 millis");
        const deferred = yield* Fiber.join(deferredFiber);

        assert.equal(deferred.totalEligibleThreads, 3);
        assert.equal(deferred.scannedThreads, 3);
        assert.equal(deferred.deferredThreads, 0);
        assert.equal(deferred.updatedThreads, 3);
        assert.equal(deferred.projectedCompactions, 2);
        assert.equal(deferred.unknownThreads, 1);
        assert.equal(readAttemptsBySession.get(slowUuid), 2);

        const slowItemId = ids.derive.turnItemFromProviderItem({
          driver: ANTIGRAVITY_DRIVER,
          nativeItemId: `${slowUuid}:checkpoint:42`,
        });
        const slowItem = yield* projections.getTurnItem({
          threadId: ThreadId.make("thread-fg-defer-slow"),
          itemId: slowItemId,
        });
        assert.isNotNull(slowItem);
        assert.equal(slowItem?.type, "compaction");
        if (slowItem?.type === "compaction") {
          assert.equal(slowItem.nativeItemRef?.strength, "strong");
          assert.equal(slowItem.beforeTokenCount, 195_000);
        }

        const slowPtAfterDeferredRows = yield* sql<{ readonly payload_json: string }>`
          SELECT payload_json FROM orchestration_v2_projection_provider_threads
          WHERE provider_thread_id = 'pt-fg-defer-slow'
        `;
        const slowPtAfterDeferred = yield* decodeProviderThreadJson(
          slowPtAfterDeferredRows[0]!.payload_json,
        );
        assert.equal(
          slowPtAfterDeferred.nativeMetadata?.antigravityCompactionCursor?.coverageState,
          "verified",
        );
        assert.equal(
          slowPtAfterDeferred.nativeMetadata?.antigravityCompactionCursor?.lastTerminalStepIndex,
          42,
        );

        const hungPtAfterDeferredRows = yield* sql<{ readonly payload_json: string }>`
          SELECT payload_json FROM orchestration_v2_projection_provider_threads
          WHERE provider_thread_id = 'pt-fg-defer-hung'
        `;
        const hungPtAfterDeferred = yield* decodeProviderThreadJson(
          hungPtAfterDeferredRows[0]!.payload_json,
        );
        assert.equal(
          hungPtAfterDeferred.nativeMetadata?.antigravityCompactionCursor?.coverageState,
          "unknown",
        );
        assert.equal(
          hungPtAfterDeferred.nativeMetadata?.antigravityCompactionCursor?.reason,
          "read-timeout",
        );
      }).pipe(Effect.provide(layerTest), Effect.scoped),
  );
});
