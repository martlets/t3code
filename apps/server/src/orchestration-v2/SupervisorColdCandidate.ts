import * as NodeFileSystem from "@effect/platform-node/NodeFileSystem";
import {
  ProviderInstanceId,
  ProviderOptionSelections,
  type OrchestrationV2AppThread,
  type OrchestrationV2DomainEvent,
  type ThreadId,
} from "@t3tools/contracts";
import * as HostProcess from "@t3tools/shared/HostProcess";
import { modelSelectionsEqual } from "@t3tools/shared/model";
import * as Crypto from "effect/Crypto";
import * as Effect from "effect/Effect";
import * as Hex from "effect/encoding/Hex";
import * as FileSystem from "effect/FileSystem";
import * as Schema from "effect/Schema";

import type { PendingOrchestrationEffectV2 } from "./EffectOutbox.ts";

export const SUPERVISOR_CANDIDATE_PREFIX = "supervisor-candidate:";

const CommittedCandidate = Schema.fromJsonString(
  Schema.Struct({
    generation: Schema.Int,
    committedTransitionId: Schema.String,
    previousThreadId: Schema.String,
    pendingArchive: Schema.String,
    pendingBootstrap: Schema.Struct({
      transitionId: Schema.String,
      inventoryDigest: Schema.String,
      createTitle: Schema.optionalKey(Schema.Literal("Supervisor")),
    }),
    inventoryDigest: Schema.String,
    holder: Schema.Struct({
      threadId: Schema.String,
      preparation: Schema.Literal("cold"),
      projectId: Schema.String,
      provider: ProviderInstanceId,
      model: Schema.String,
      options: ProviderOptionSelections,
    }),
  }),
);

const StartCustody = Schema.fromJsonString(
  Schema.Struct({
    generation: Schema.Int,
    holder: Schema.Struct({
      threadId: Schema.String,
      provider: ProviderInstanceId,
      model: Schema.String,
      options: ProviderOptionSelections,
    }),
    previousThreadId: Schema.optionalKey(Schema.String),
    pendingArchive: Schema.optionalKey(Schema.NullOr(Schema.String)),
    retiredThreadIds: Schema.optionalKey(Schema.Array(Schema.String)),
    stage: Schema.optionalKey(
      Schema.Struct({
        generation: Schema.Int,
        old: Schema.String,
        transitionId: Schema.String,
        phase: Schema.Literals(["candidate", "fenced", "recovery"]),
      }),
    ),
    committedTransitionId: Schema.optionalKey(Schema.String),
    pendingBootstrap: Schema.optionalKey(
      Schema.Struct({ transitionId: Schema.String, briefing: Schema.String }),
    ),
  }),
);

export class SupervisorStartFencedError extends Schema.TaggedError<SupervisorStartFencedError>()(
  "SupervisorStartFencedError",
  {},
) {}

const supervisorCustodyPath = Effect.gen(function* () {
  const platform = yield* HostProcess.Platform;
  const env = yield* HostProcess.Environment;
  const path = env.T3CODE_SUPERVISOR_CUSTODY_PATH;
  return platform === "linux" && path?.startsWith("/") ? path : undefined;
});

export const supervisorCustodyBinding = Effect.fn("SupervisorColdCandidate.binding")(function* () {
  const path = yield* supervisorCustodyPath;
  if (path === undefined) return undefined;
  const crypto = yield* Crypto.Crypto;
  return yield* crypto.digest("SHA-256", new TextEncoder().encode(path)).pipe(
    Effect.map(Hex.encode),
    Effect.orElseSucceed(() => undefined),
  );
});

const readStartCustody = Effect.fn("SupervisorColdCandidate.readStartCustody")(function* () {
  const path = yield* supervisorCustodyPath;
  if (path === undefined) return null;
  const fs = yield* FileSystem.FileSystem;
  return yield* fs.readFileString(path).pipe(
    Effect.flatMap(Schema.decodeUnknownEffect(StartCustody)),
    Effect.catch((error) =>
      error._tag === "PlatformError" && error.reason._tag === "NotFound"
        ? Effect.succeed(null)
        : Effect.fail(new SupervisorStartFencedError()),
    ),
  );
}, Effect.provide(NodeFileSystem.layer));

// Called inside T3's SQLite writer transaction, before it can publish any start.
export const guardSupervisorStarts = Effect.fn("SupervisorColdCandidate.guardStarts")(function* (
  events: ReadonlyArray<OrchestrationV2DomainEvent>,
  effects: ReadonlyArray<PendingOrchestrationEffectV2>,
  commandId?: string,
  queueControlThreadId?: ThreadId,
) {
  const targets = new Set<ThreadId>();
  for (const event of events) {
    if (event.type === "run.created") targets.add(event.threadId);
  }
  for (const effect of effects) {
    if (
      effect.request.type === "provider-turn.start" ||
      effect.request.type === "provider-turn.restart"
    )
      targets.add(effect.threadId);
  }
  if (queueControlThreadId !== undefined) targets.add(queueControlThreadId);
  if (targets.size === 0) return;

  const state = yield* readStartCustody();
  if (state === null) return;
  const { holder, stage, pendingBootstrap } = state;
  if (
    stage !== undefined &&
    (stage.old !== holder.threadId || stage.generation !== state.generation)
  )
    return yield* new SupervisorStartFencedError();

  for (const threadId of targets) {
    if (
      state.retiredThreadIds?.includes(threadId) ||
      state.previousThreadId === threadId ||
      state.pendingArchive === threadId ||
      (stage?.old === threadId && stage.phase !== "candidate")
    ) {
      return yield* new SupervisorStartFencedError();
    }
    if (threadId !== holder.threadId || pendingBootstrap === undefined) continue;
    const seed = `supervisor-bootstrap-seed:${pendingBootstrap.transitionId}`;
    if (
      pendingBootstrap.transitionId !== state.committedTransitionId ||
      commandId !== seed ||
      !events.some(
        (event) =>
          event.type === "run.created" &&
          event.threadId === threadId &&
          event.payload.userMessageId === seed &&
          event.payload.status === "starting" &&
          modelSelectionsEqual(event.payload.modelSelection, {
            instanceId: holder.provider,
            model: holder.model,
            options: holder.options,
          }),
      ) ||
      !events.some(
        (event) =>
          event.type === "message.updated" &&
          event.threadId === threadId &&
          event.payload.id === seed &&
          event.payload.role === "user" &&
          event.payload.text === pendingBootstrap.briefing &&
          event.payload.attachments.length === 0,
      )
    ) {
      return yield* new SupervisorStartFencedError();
    }
  }
});

// The caller takes the same writer lane as guardSupervisorStarts before reading the projection.
export const verifySupervisorStartFence = Effect.fn("SupervisorColdCandidate.verifyStartFence")(
  function* (
    threadId: ThreadId,
    fence: { readonly generation: number; readonly transitionId: string },
  ) {
    const state = yield* readStartCustody();
    if (
      state?.holder.threadId !== threadId ||
      state.generation !== fence.generation ||
      state.stage?.old !== threadId ||
      state.stage.generation !== fence.generation ||
      state.stage.transitionId !== fence.transitionId ||
      state.stage.phase !== "fenced"
    ) {
      return yield* new SupervisorStartFencedError();
    }
  },
);

export const permitsColdCandidateCreate = Effect.fn("SupervisorColdCandidate.permitsCreate")(
  function* (thread: OrchestrationV2AppThread, commandId: string | undefined) {
    const path = yield* supervisorCustodyPath;
    if (path === undefined || commandId === undefined) return false;
    const fs = yield* FileSystem.FileSystem;
    const state = yield* fs.readFileString(path).pipe(
      Effect.flatMap(Schema.decodeUnknownEffect(CommittedCandidate)),
      Effect.orElseSucceed(() => null),
    );
    return (
      state !== null &&
      state.generation > 1 &&
      state.previousThreadId === state.pendingArchive &&
      state.previousThreadId !== state.holder.threadId &&
      state.pendingBootstrap.transitionId === state.committedTransitionId &&
      state.pendingBootstrap.inventoryDigest === state.inventoryDigest &&
      commandId === `supervisor-bootstrap-create:${state.committedTransitionId}` &&
      state.holder.threadId === thread.id &&
      state.holder.projectId === thread.projectId &&
      thread.title === (state.pendingBootstrap.createTitle ?? "Lazerpug Supervisor") &&
      thread.linkOrigin === undefined &&
      thread.delegatedFrom === undefined &&
      thread.runtimeMode === "full-access" &&
      thread.interactionMode === "default" &&
      thread.branch === null &&
      thread.worktreePath === null &&
      modelSelectionsEqual(thread.modelSelection, {
        instanceId: state.holder.provider,
        model: state.holder.model,
        options: state.holder.options,
      })
    );
  },
  Effect.provide(NodeFileSystem.layer),
);
