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
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import * as Cause from "effect/Cause";
import * as Context from "effect/Context";
import * as Crypto from "effect/Crypto";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";
import * as SqlError from "effect/sql/SqlError";

import { resolveAntigravityInstanceDirectories } from "../provider/antigravityAuthSupport.ts";
import {
  type AntigravityCompactionReadResult,
  prewarmAntigravityCompactionReader,
  readAntigravityCompactions,
} from "../provider/acp/AntigravityCompactionReader.ts";
import * as EventSink from "./EventSink.ts";
import * as ProjectionStore from "./ProjectionStore.ts";

const ANTIGRAVITY_DRIVER = ProviderDriverKind.make("antigravity");
const decodeProviderThread = Schema.decodeUnknownEffect(
  Schema.fromJsonString(OrchestrationV2ProviderThreadJson),
);

export const DEFAULT_STARTUP_RECONCILE_BUDGET_MS = 2_000;
const DEFAULT_STARTUP_BUDGET_HEADROOM_MS = 400;
const FOREGROUND_COMMIT_BUSY_TIMEOUT_MAX_MS = 100;
const PER_THREAD_READ_TIMEOUT_MS = 250;

const isSqliteBusyError = (error: unknown, depth = 0, seen = new Set<unknown>()): boolean => {
  if (error === null || error === undefined || depth > 8 || seen.has(error)) {
    return false;
  }
  if (typeof error === "string") {
    const lower = error.toLowerCase();
    return (
      lower.includes("sqlite_busy") ||
      lower.includes("database is locked") ||
      lower.includes("database table is locked")
    );
  }
  if (typeof error !== "object") {
    return false;
  }
  seen.add(error);
  if (SqlError.isSqlError(error) && error.reason._tag === "LockTimeoutError") {
    return true;
  }
  const record = error as Record<string, unknown>;
  if (
    (typeof record.errcode === "number" && (record.errcode & 0xff) === 5) ||
    (typeof record.errno === "number" && (record.errno & 0xff) === 5) ||
    record.code === "SQLITE_BUSY" ||
    record._tag === "LockTimeoutError"
  ) {
    return true;
  }
  for (const key of ["message", "errstr", "reason", "cause", "error"]) {
    if (key in record && isSqliteBusyError(record[key], depth + 1, seen)) {
      return true;
    }
  }
  return false;
};

const yieldToEventLoop: Effect.Effect<void> = Effect.callback<void>((resume) => {
  const handle = setImmediate(() => {
    resume(Effect.void);
  });
  return Effect.sync(() => {
    clearImmediate(handle);
  });
});

export interface AntigravityCompactionReconciliationSummary {
  readonly totalEligibleThreads: number;
  readonly scannedThreads: number;
  readonly deferredThreads: number;
  readonly updatedThreads: number;
  readonly projectedCompactions: number;
  readonly unknownThreads: number;
  readonly budgetExhausted: boolean;
  readonly elapsedMs: number;
}

export interface AntigravityCompactionReconciliationResult {
  readonly summary: AntigravityCompactionReconciliationSummary;
  readonly continueDeferred: Effect.Effect<AntigravityCompactionReconciliationSummary> | null;
}

interface ReconcilePersistedAntigravityCompactionsInput {
  readonly stateDir: string;
  readonly startupBudgetMs?: number;
  readonly nowMs?: () => number;
  readonly yieldBetweenThreads?: Effect.Effect<void>;
  readonly readCompactions?: typeof readAntigravityCompactions;
}

interface RootAntigravityThreadRef {
  readonly thread_id: string;
  readonly provider_thread_id: string;
}

interface RootAntigravityThreadRow {
  readonly thread_id: string;
  readonly payload_json: string;
  readonly latest_root_node_id: string | null;
}

export const reconcilePersistedAntigravityCompactions = Effect.fn(
  "AntigravityCompactionReconciler.reconcilePersistedAntigravityCompactions",
)(function* (input: ReconcilePersistedAntigravityCompactionsInput) {
  const sql = yield* SqlClient.SqlClient;
  const projections = yield* ProjectionStore.ProjectionStoreV2;
  const eventSink = yield* EventSink.EventSinkV2;
  const ids = yield* IdAllocator.IdAllocatorV2;
  const crypto = yield* Crypto.Crypto;
  const path = yield* Path.Path;

  const nowMs = input.nowMs ?? (() => performance.now());
  const yieldBetweenThreads = input.yieldBetweenThreads ?? yieldToEventLoop;
  const readCompactions = input.readCompactions ?? readAntigravityCompactions;
  const startupBudgetMs = input.startupBudgetMs ?? DEFAULT_STARTUP_RECONCILE_BUDGET_MS;
  const foregroundStartMs = nowMs();

  const loadEligibleThreadRefs = () =>
    NodeSqliteClient.readOnly(
      sql.unsafe<RootAntigravityThreadRef>(
        `SELECT
           pt.thread_id,
           pt.provider_thread_id
         FROM orchestration_v2_projection_provider_threads pt
         INNER JOIN orchestration_v2_projection_threads t
           ON t.thread_id = pt.thread_id
         WHERE COALESCE(pt.driver, pt.provider) = 'antigravity'
           AND pt.owner_node_id IS NULL
           AND t.deleted_at IS NULL
           AND t.archived_at IS NULL
         ORDER BY t.updated_at DESC, pt.thread_id ASC`,
      ),
    );

  const loadFreshRootThreadRow = (threadRef: RootAntigravityThreadRef) =>
    NodeSqliteClient.readOnly(
      sql<RootAntigravityThreadRow>`
        SELECT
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
        WHERE pt.provider_thread_id = ${threadRef.provider_thread_id}
          AND pt.thread_id = ${threadRef.thread_id}
          AND COALESCE(pt.driver, pt.provider) = 'antigravity'
          AND pt.owner_node_id IS NULL
          AND t.deleted_at IS NULL
          AND t.archived_at IS NULL
        LIMIT 1
      `,
    );

  const profileDirectoryCache = new Map<string, string>();

  const reconcileBatch = Effect.fn("AntigravityCompactionReconciler.reconcileBatch")(function* (
    batchRefs: ReadonlyArray<RootAntigravityThreadRef>,
    budgetMs: number,
    batchStartMs: number,
  ): Effect.fn.Return<{
    readonly summary: AntigravityCompactionReconciliationSummary;
    readonly nextIndex: number;
  }> {
    const hasBudget = Number.isFinite(budgetMs);
    const headroomMs = hasBudget
      ? Math.min(DEFAULT_STARTUP_BUDGET_HEADROOM_MS, Math.floor(Math.max(0, budgetMs) * 0.2))
      : 0;
    const effectiveBudgetMs = hasBudget
      ? Math.max(0, budgetMs - headroomMs)
      : Number.POSITIVE_INFINITY;
    const remainingEffectiveBudgetMs = (): number =>
      hasBudget ? effectiveBudgetMs - (nowMs() - batchStartMs) : Number.POSITIVE_INFINITY;
    const boundForegroundSql = <A, E, R>(
      effect: Effect.Effect<A, E, R>,
    ): Effect.Effect<A, E, R> => {
      if (!hasBudget) {
        return effect;
      }
      const timeoutMs = Math.max(
        0,
        Math.min(FOREGROUND_COMMIT_BUSY_TIMEOUT_MAX_MS, Math.floor(remainingEffectiveBudgetMs())),
      );
      return NodeSqliteClient.withWriterBusyTimeout(timeoutMs, effect);
    };

    let scannedThreads = 0;
    let updatedThreads = 0;
    let projectedCompactions = 0;
    let unknownThreads = 0;
    let budgetExhausted = false;
    let nextIndex = 0;

    for (let index = 0; index < batchRefs.length; index += 1) {
      if (hasBudget && remainingEffectiveBudgetMs() <= 0) {
        budgetExhausted = true;
        nextIndex = index;
        break;
      }

      const threadRef = batchRefs[index]!;
      const outcome = yield* Effect.gen(function* () {
        if (hasBudget && remainingEffectiveBudgetMs() <= 0) {
          return "deferred" as const;
        }
        const freshRows = yield* boundForegroundSql(loadFreshRootThreadRow(threadRef));
        const row = freshRows[0];
        if (row === undefined) return "scanned" as const;
        const providerThread = yield* decodeProviderThread(row.payload_json);
        if (providerThread.ownerNodeId !== null) return "scanned" as const;
        const sessionId = providerThread.nativeThreadRef?.nativeId;
        if (!sessionId) return "scanned" as const;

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

        const remainingBeforeRead = remainingEffectiveBudgetMs();
        if (hasBudget && remainingBeforeRead <= 0) {
          return "deferred" as const;
        }

        const existingCursor = providerThread.nativeMetadata?.antigravityCompactionCursor;
        const afterStepIndex = existingCursor?.lastTerminalStepIndex ?? -1;
        const readTimeoutMs = hasBudget
          ? Math.min(PER_THREAD_READ_TIMEOUT_MS, Math.max(1, Math.floor(remainingBeforeRead)))
          : PER_THREAD_READ_TIMEOUT_MS;
        const readTimeoutCappedByBudget = hasBudget && readTimeoutMs < PER_THREAD_READ_TIMEOUT_MS;

        const readResultOption = yield* readCompactions({
          profileDirectory,
          sessionId,
          afterStepIndex,
        }).pipe(
          Effect.timeoutOption(readTimeoutMs),
          Effect.catchCauseIf(
            (cause) => !Cause.hasInterruptsOnly(cause),
            (cause) =>
              Effect.logWarning(
                "Failed to read Antigravity compactions during persisted reconciliation",
                {
                  threadId: row.thread_id,
                  sessionId,
                  cause: Cause.pretty(cause),
                },
              ).pipe(
                Effect.as(
                  Option.some<AntigravityCompactionReadResult>({
                    state: "unknown",
                    reason: "read-failed",
                  }),
                ),
              ),
          ),
        );

        // If the read was cut short only by the remaining startup budget, or if the
        // soft startup budget has now elapsed, defer this thread before projection/commit
        // so Boot 1 finishes strictly within startupBudgetMs and continuation runs cleanly.
        if (
          (Option.isNone(readResultOption) && readTimeoutCappedByBudget) ||
          (hasBudget && remainingEffectiveBudgetMs() <= 0)
        ) {
          return "deferred" as const;
        }

        const readResult: AntigravityCompactionReadResult = Option.isSome(readResultOption)
          ? readResultOption.value
          : { state: "unknown", reason: "read-timeout" };

        const threadId = ThreadId.make(row.thread_id);
        const now = yield* DateTime.now;
        const nowIso = DateTime.formatIso(now);
        const rootNodeId =
          typeof row.latest_root_node_id === "string" && row.latest_root_node_id.endsWith(":root")
            ? NodeId.make(row.latest_root_node_id)
            : NodeId.make(`node:thread:${encodeURIComponent(threadId)}:root`);

        const commandUuid = yield* crypto.randomUUIDv4();
        const commandId = CommandId.make(
          `command:antigravity-compaction-reconcile:${threadId}:${commandUuid}`,
        );
        const events: Array<OrchestrationV2DomainEvent> = [];
        let nextCursor: OrchestrationV2AntigravityCompactionCursor;
        let threadProjectedCompactions = 0;
        let threadUnknown = false;

        if (readResult.state === "ok") {
          let nextOrdinal: number | undefined;
          for (const compaction of readResult.compactions) {
            const itemId = ids.derive.turnItemFromProviderItem({
              driver: ANTIGRAVITY_DRIVER,
              nativeItemId: compaction.nativeItemId,
            });
            if (hasBudget && remainingEffectiveBudgetMs() <= 0) {
              return "deferred" as const;
            }
            const existingItem = yield* boundForegroundSql(
              projections.getTurnItem({ threadId, itemId }),
            );
            if (existingItem !== null && existingItem.status === "completed") {
              continue;
            }
            if (nextOrdinal === undefined) {
              if (hasBudget && remainingEffectiveBudgetMs() <= 0) {
                return "deferred" as const;
              }
              nextOrdinal = yield* boundForegroundSql(projections.getNextTurnItemOrdinal(threadId));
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
            threadProjectedCompactions += 1;
          }
          nextCursor = {
            lastTerminalStepIndex: Math.max(afterStepIndex, readResult.nextTerminalStepIndex),
            coverageState: "verified",
            lastCheckedAt: nowIso,
          };
        } else {
          threadUnknown = true;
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
          if (threadUnknown) unknownThreads += 1;
          return "scanned" as const;
        }

        const remainingBeforeCommit = remainingEffectiveBudgetMs();
        if (hasBudget && remainingBeforeCommit <= 0) {
          return "deferred" as const;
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

        const commitEffect = eventSink.commitCommand({
          commandId,
          threadId,
          commandType: "provider-runtime.reconcile",
          acceptedAt: now,
          events,
          effects: [],
          updateAntigravityCompactionCursorOnlyProviderThreadId: providerThread.id,
        });

        const commitOutcome = hasBudget
          ? yield* boundForegroundSql(commitEffect).pipe(
              Effect.map((result) => ({ _tag: "committed" as const, result })),
              Effect.catchIf(isSqliteBusyError, () =>
                Effect.succeed({ _tag: "busy-deferred" as const }),
              ),
            )
          : yield* commitEffect.pipe(
              Effect.map((result) => ({ _tag: "committed" as const, result })),
            );

        if (commitOutcome._tag === "busy-deferred") {
          return "deferred" as const;
        }

        if (commitOutcome.result.committed) {
          const committedCompactions = commitOutcome.result.storedEvents.filter(
            (stored) =>
              stored.event.type === "turn-item.updated" &&
              stored.event.payload.type === "compaction",
          ).length;
          projectedCompactions += Math.min(threadProjectedCompactions, committedCompactions);
          if (threadUnknown) unknownThreads += 1;
          updatedThreads += 1;
        } else if (threadUnknown) {
          unknownThreads += 1;
        }
        return "scanned" as const;
      }).pipe(
        Effect.catchIf(
          (error) => hasBudget && isSqliteBusyError(error),
          () => Effect.succeed("deferred" as const),
        ),
        Effect.catch((error) =>
          Effect.logWarning("Failed to reconcile persisted Antigravity compactions for thread", {
            threadId: threadRef.thread_id,
            error,
          }).pipe(Effect.as("scanned" as const)),
        ),
        Effect.catchDefect((defect) =>
          Effect.logWarning("Defect reconciling persisted Antigravity compactions for thread", {
            threadId: threadRef.thread_id,
            defect,
          }).pipe(Effect.as("scanned" as const)),
        ),
      );

      if (outcome === "deferred") {
        budgetExhausted = true;
        nextIndex = index;
        break;
      }

      scannedThreads += 1;
      nextIndex = index + 1;

      if (index + 1 < batchRefs.length) {
        if (hasBudget && remainingEffectiveBudgetMs() <= 0) {
          budgetExhausted = true;
          break;
        }
        yield* yieldBetweenThreads;
      }
    }

    const deferredThreads = batchRefs.length - nextIndex;
    return {
      nextIndex,
      summary: {
        totalEligibleThreads: batchRefs.length,
        scannedThreads,
        deferredThreads,
        updatedThreads,
        projectedCompactions,
        unknownThreads,
        budgetExhausted,
        elapsedMs: Math.max(0, Math.round(nowMs() - batchStartMs)),
      },
    };
  });

  const hasForegroundBudget = Number.isFinite(startupBudgetMs);
  const foregroundHeadroomMs = hasForegroundBudget
    ? Math.min(DEFAULT_STARTUP_BUDGET_HEADROOM_MS, Math.floor(Math.max(0, startupBudgetMs) * 0.2))
    : 0;
  const foregroundEffectiveBudgetMs = hasForegroundBudget
    ? Math.max(0, startupBudgetMs - foregroundHeadroomMs)
    : Number.POSITIVE_INFINITY;
  const remainingForegroundBudgetMs = (): number =>
    hasForegroundBudget
      ? foregroundEffectiveBudgetMs - (nowMs() - foregroundStartMs)
      : Number.POSITIVE_INFINITY;

  const initialScanOutcome = hasForegroundBudget
    ? remainingForegroundBudgetMs() <= 0
      ? ({ _tag: "deferred" as const } as const)
      : yield* NodeSqliteClient.withWriterBusyTimeout(
          Math.max(
            0,
            Math.min(
              FOREGROUND_COMMIT_BUSY_TIMEOUT_MAX_MS,
              Math.floor(remainingForegroundBudgetMs()),
            ),
          ),
          loadEligibleThreadRefs(),
        ).pipe(
          Effect.map((refs) => ({ _tag: "loaded" as const, refs })),
          Effect.catchIf(isSqliteBusyError, () => Effect.succeed({ _tag: "deferred" as const })),
        )
    : yield* loadEligibleThreadRefs().pipe(
        Effect.map((refs) => ({ _tag: "loaded" as const, refs })),
      );

  if (initialScanOutcome._tag === "deferred") {
    const continueDeferred: Effect.Effect<AntigravityCompactionReconciliationSummary> =
      Effect.suspend(() =>
        Effect.gen(function* () {
          const deferredStartMs = nowMs();
          const deferredRefs = yield* loadEligibleThreadRefs();
          const result = yield* reconcileBatch(
            deferredRefs,
            Number.POSITIVE_INFINITY,
            deferredStartMs,
          );
          return result.summary;
        }).pipe(
          Effect.catch((error) =>
            Effect.logWarning(
              "Failed to load deferred Antigravity compaction reconciliation threads",
              { error },
            ).pipe(
              Effect.as({
                totalEligibleThreads: 0,
                scannedThreads: 0,
                deferredThreads: 0,
                updatedThreads: 0,
                projectedCompactions: 0,
                unknownThreads: 0,
                budgetExhausted: false,
                elapsedMs: 0,
              } satisfies AntigravityCompactionReconciliationSummary),
            ),
          ),
        ),
      );
    return {
      summary: {
        totalEligibleThreads: 0,
        scannedThreads: 0,
        deferredThreads: 0,
        updatedThreads: 0,
        projectedCompactions: 0,
        unknownThreads: 0,
        budgetExhausted: true,
        elapsedMs: Math.max(0, Math.round(nowMs() - foregroundStartMs)),
      },
      continueDeferred,
    } satisfies AntigravityCompactionReconciliationResult;
  }

  const threadRefs = initialScanOutcome.refs;
  const foreground = yield* reconcileBatch(threadRefs, startupBudgetMs, foregroundStartMs);
  const remainingRefs =
    foreground.nextIndex < threadRefs.length ? threadRefs.slice(foreground.nextIndex) : [];

  const continueDeferred: Effect.Effect<AntigravityCompactionReconciliationSummary> | null =
    remainingRefs.length === 0
      ? null
      : Effect.suspend(() =>
          reconcileBatch(remainingRefs, Number.POSITIVE_INFINITY, nowMs()).pipe(
            Effect.map((result) => result.summary),
          ),
        );

  return {
    summary: foreground.summary,
    continueDeferred,
  } satisfies AntigravityCompactionReconciliationResult;
});

export class AntigravityCompactionReconcilerService extends Context.Service<
  AntigravityCompactionReconcilerService,
  {
    readonly reconcilePersisted: (
      input: ReconcilePersistedAntigravityCompactionsInput,
    ) => Effect.Effect<AntigravityCompactionReconciliationResult, SqlError.SqlError>;
  }
>()("t3/orchestration-v2/AntigravityCompactionReconciler/AntigravityCompactionReconcilerService") {}

export const layer = Layer.effect(
  AntigravityCompactionReconcilerService,
  Effect.gen(function* () {
    prewarmAntigravityCompactionReader();
    const sql = yield* SqlClient.SqlClient;
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    const eventSink = yield* EventSink.EventSinkV2;
    const ids = yield* IdAllocator.IdAllocatorV2;
    const crypto = yield* Crypto.Crypto;
    const path = yield* Path.Path;
    const reconcilePersisted = Effect.fn(
      "AntigravityCompactionReconcilerService.reconcilePersisted",
    )((input: ReconcilePersistedAntigravityCompactionsInput) =>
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
