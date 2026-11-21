import * as NodeFileSystem from "@effect/platform-node/NodeFileSystem";
import {
  ProviderInstanceId,
  ProviderOptionSelections,
  type OrchestrationV2AppThread,
} from "@t3tools/contracts";
import * as HostProcess from "@t3tools/shared/HostProcess";
import { modelSelectionsEqual } from "@t3tools/shared/model";
import * as Crypto from "effect/Crypto";
import * as Effect from "effect/Effect";
import * as Hex from "effect/encoding/Hex";
import * as FileSystem from "effect/FileSystem";
import * as Schema from "effect/Schema";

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
      thread.title === "Lazerpug Supervisor" &&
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
