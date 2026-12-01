import {
  CommandId,
  NodeId,
  type OrchestrationV2AntigravityCompactionCursor,
  type OrchestrationV2DomainEvent,
  type OrchestrationV2ProviderThread,
  OrchestrationV2ProviderThreadJson,
  type OrchestrationV2TurnItem,
  ProviderDriverKind,
  ThreadId,
} from "@t3tools/contracts";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as Context from "effect/Context";
import * as Layer from "effect/Layer";
import * as Crypto from "effect/Crypto";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";
import type * as SqlError from "effect/sql/SqlError";

import { resolveAntigravityInstanceDirectories } from "../provider/antigravityAuthSupport.ts";
import { readAntigravityCompactions } from "../provider/acp/AntigravityCompactionReader.ts";
import * as EventSink from "./EventSink.ts";
import * as ProjectionStore from "./ProjectionStore.ts";

const ANTIGRAVITY_DRIVER = ProviderDriverKind.make("antigravity");
const decodeProviderThread = Schema.decodeUnknownEffect(
  Schema.fromJsonString(OrchestrationV2ProviderThreadJson),
);

export interface AntigravityCompactionReconciliationSummary {
  readonly scannedThreads: number;
  readonly updatedThreads: number;
  readonly projectedCompactions: number;
  readonly unknownThreads: number;
}

interface RootAntigravityThreadRow {
  readonly thread_id: string;
  readonly payload_json: string;
  readonly latest_root_node_id: string | null;
}

export const reconcilePersistedAntigravityCompactions = Effect.fn(
  "AntigravityCompactionReconciler.reconcilePersistedAntigravityCompactions",
)(function* (input: { readonly stateDir: string }) {
  const sql = yield* SqlClient.SqlClient;
  const projections = yield* ProjectionStore.ProjectionStoreV2;
  const eventSink = yield* EventSink.EventSinkV2;
  const ids = yield* IdAllocator.IdAllocatorV2;
  const crypto = yield* Crypto.Crypto;
  const path = yield* Path.Path;

  const rows = yield* sql.unsafe<RootAntigravityThreadRow>(
    `SELECT
       pt.thread_id,
       pt.payload_json,
       (
         SELECT json_extract(r.payload_json, '$.rootNodeId')
         FROM orchestration_v2_projection_runs r
         WHERE r.thread_id = pt.thread_id
         ORDER BY r.ordinal DESC
         LIMIT 1
       ) AS latest_root_node_id
     FROM orchestration_v2_projection_provider_threads pt
     INNER JOIN orchestration_v2_projection_threads t
       ON t.thread_id = pt.thread_id
     WHERE COALESCE(pt.driver, pt.provider) = 'antigravity'
       AND pt.owner_node_id IS NULL
       AND t.deleted_at IS NULL
       AND t.archived_at IS NULL`,
  );

  const profileDirectoryCache = new Map<string, string>();
  let updatedThreads = 0;
  let projectedCompactions = 0;
  let unknownThreads = 0;

  for (const row of rows) {
    yield* Effect.gen(function* () {
      const providerThread = yield* decodeProviderThread(row.payload_json);
      if (providerThread.ownerNodeId !== null) return;
      const sessionId = providerThread.nativeThreadRef?.nativeId;
      if (!sessionId) return;

      const instanceKey = String(providerThread.providerInstanceId);
      let profileDirectory = profileDirectoryCache.get(instanceKey);
      if (profileDirectory === undefined) {
        const dirs = yield* resolveAntigravityInstanceDirectories(
          input.stateDir,
          providerThread.providerInstanceId,
        ).pipe(
          Effect.provideService(Crypto.Crypto, crypto),
          Effect.provideService(Path.Path, path),
        );
        profileDirectory = dirs.profile;
        profileDirectoryCache.set(instanceKey, profileDirectory);
      }

      const existingCursor = providerThread.nativeMetadata?.antigravityCompactionCursor;
      const afterStepIndex = existingCursor?.lastTerminalStepIndex ?? -1;
      const readResult = yield* readAntigravityCompactions({
        profileDirectory,
        sessionId,
        afterStepIndex,
      });

      const threadId = ThreadId.make(row.thread_id);
      const now = yield* DateTime.now;
      const nowIso = DateTime.formatIso(now);
      const rootNodeId =
        typeof row.latest_root_node_id === "string" && row.latest_root_node_id.endsWith(":root")
          ? NodeId.make(row.latest_root_node_id)
          : NodeId.make(`node:thread:${encodeURIComponent(threadId)}:root`);

      const commandId = CommandId.make(
        `command:antigravity-compaction-reconcile:${threadId}:${nowIso}`,
      );
      const events: Array<OrchestrationV2DomainEvent> = [];
      let nextCursor: OrchestrationV2AntigravityCompactionCursor;

      if (readResult.state === "ok") {
        let nextOrdinal: number | undefined;
        for (const compaction of readResult.compactions) {
          const itemId = ids.derive.turnItemFromProviderItem({
            driver: ANTIGRAVITY_DRIVER,
            nativeItemId: compaction.nativeItemId,
          });
          const existingItem = yield* projections.getTurnItem({ threadId, itemId });
          if (existingItem !== null && existingItem.status === "completed") {
            continue;
          }
          if (nextOrdinal === undefined) {
            nextOrdinal = yield* projections.getNextTurnItemOrdinal(threadId);
          }
          const turnItem: OrchestrationV2TurnItem = {
            id: itemId,
            threadId,
            runId: null,
            nodeId: rootNodeId,
            providerThreadId: providerThread.id,
            providerTurnId: null,
            nativeItemRef: {
              driver: ANTIGRAVITY_DRIVER,
              nativeId: compaction.nativeItemId,
              strength: "strong",
            },
            parentItemId: null,
            ordinal: nextOrdinal++,
            type: "compaction",
            driver: ANTIGRAVITY_DRIVER,
            status: "completed",
            title: "Context compacted",
            startedAt: compaction.startedAt,
            completedAt: compaction.completedAt,
            updatedAt: now,
            ...(compaction.beforeTokenCount === undefined
              ? {}
              : { beforeTokenCount: compaction.beforeTokenCount }),
          };
          events.push({
            id: yield* ids.allocate.event({ threadId, commandId }),
            type: "turn-item.updated",
            threadId,
            nodeId: rootNodeId,
            providerInstanceId: providerThread.providerInstanceId,
            occurredAt: now,
            payload: turnItem,
          });
          projectedCompactions += 1;
        }
        nextCursor = {
          lastTerminalStepIndex: Math.max(afterStepIndex, readResult.nextTerminalStepIndex),
          coverageState: "verified",
          lastCheckedAt: nowIso,
        };
      } else {
        unknownThreads += 1;
        nextCursor = {
          lastTerminalStepIndex: afterStepIndex,
          coverageState: "unknown",
          lastCheckedAt: nowIso,
          reason: readResult.reason,
        };
      }

      const cursorChanged =
        existingCursor === undefined ||
        existingCursor.lastTerminalStepIndex !== nextCursor.lastTerminalStepIndex ||
        existingCursor.coverageState !== nextCursor.coverageState ||
        existingCursor.reason !== nextCursor.reason;

      if (events.length === 0 && !cursorChanged) {
        return;
      }

      const updatedProviderThread: OrchestrationV2ProviderThread = {
        ...providerThread,
        nativeMetadata: {
          ...providerThread.nativeMetadata,
          antigravityCompactionCursor: nextCursor,
        },
        updatedAt: now,
      };
      events.push({
        id: yield* ids.allocate.event({ threadId, commandId }),
        type: "provider-thread.updated",
        threadId,
        providerInstanceId: providerThread.providerInstanceId,
        occurredAt: now,
        payload: updatedProviderThread,
      });

      yield* eventSink.commitCommand({
        commandId,
        threadId,
        commandType: "provider-runtime.reconcile",
        acceptedAt: now,
        events,
        effects: [],
      });
      updatedThreads += 1;
    }).pipe(
      Effect.catch((error) =>
        Effect.logWarning("Failed to reconcile persisted Antigravity compactions for thread", {
          threadId: row.thread_id,
          error,
        }),
      ),
      Effect.catchDefect((defect) =>
        Effect.logWarning("Defect reconciling persisted Antigravity compactions for thread", {
          threadId: row.thread_id,
          defect,
        }),
      ),
    );
  }

  return {
    scannedThreads: rows.length,
    updatedThreads,
    projectedCompactions,
    unknownThreads,
  } satisfies AntigravityCompactionReconciliationSummary;
});

export class AntigravityCompactionReconcilerService extends Context.Service<
  AntigravityCompactionReconcilerService,
  {
    readonly reconcilePersisted: (input: {
      readonly stateDir: string;
    }) => Effect.Effect<AntigravityCompactionReconciliationSummary, SqlError.SqlError>;
  }
>()("t3/orchestration-v2/AntigravityCompactionReconciler/AntigravityCompactionReconcilerService") {}

export const layer = Layer.effect(
  AntigravityCompactionReconcilerService,
  Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient;
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    const eventSink = yield* EventSink.EventSinkV2;
    const ids = yield* IdAllocator.IdAllocatorV2;
    const crypto = yield* Crypto.Crypto;
    const path = yield* Path.Path;
    const reconcilePersisted = Effect.fn(
      "AntigravityCompactionReconcilerService.reconcilePersisted",
    )((input: { readonly stateDir: string }) =>
      reconcilePersistedAntigravityCompactions(input).pipe(
        Effect.provideService(SqlClient.SqlClient, sql),
        Effect.provideService(ProjectionStore.ProjectionStoreV2, projections),
        Effect.provideService(EventSink.EventSinkV2, eventSink),
        Effect.provideService(IdAllocator.IdAllocatorV2, ids),
        Effect.provideService(Crypto.Crypto, crypto),
        Effect.provideService(Path.Path, path),
      ),
    );
    return AntigravityCompactionReconcilerService.of({ reconcilePersisted });
  }),
);
