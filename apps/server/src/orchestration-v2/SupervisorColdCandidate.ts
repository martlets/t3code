import * as NodeFileSystem from "@effect/platform-node/NodeFileSystem";
import {
  ProviderInstanceId,
  ProviderOptionSelections,
  type OrchestrationV2AppThread,
  type OrchestrationV2DomainEvent,
  type SupervisorCustodyStatus,
  type ThreadId,
} from "@t3tools/contracts";
import * as HostProcess from "@t3tools/shared/HostProcess";
import { modelSelectionsEqual } from "@t3tools/shared/model";
import * as Crypto from "effect/Crypto";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Hex from "effect/encoding/Hex";
import * as FileSystem from "effect/FileSystem";
import * as Option from "effect/Option";
import type * as PlatformError from "effect/PlatformError";
import * as Schema from "effect/Schema";
import type * as SqlClient from "effect/sql/SqlClient";

import type { PendingOrchestrationEffectV2 } from "./EffectOutbox.ts";

const SUPERVISOR_THREAD_PREFIX = "supervisor:";
export const SUPERVISOR_CANDIDATE_PREFIX = "supervisor-candidate:";

const MEMBERS_TABLE = "orchestration_v2_supervisor_custody_members";
const STATE_TABLE = "orchestration_v2_supervisor_custody_state";
const ABORTED_TRANSITIONS_TABLE = "orchestration_v2_supervisor_custody_aborted_transitions";

type CustodyStagePhase = "candidate" | "fenced" | "recovery";
type CustodyMemberRole =
  | "holder"
  | "staged"
  | "retired"
  | "previous"
  | "pending_archive"
  | "pending_bootstrap"
  | "pending_discard";

type CustodyFileReadOptions = {
  readonly readFileString?: (path: string) => Effect.Effect<string, PlatformError.PlatformError>;
};

export type ObservedSupervisorCustody = {
  readonly state: StartCustodyState;
  readonly reason: string;
};

type CustodyGuardOptions = CustodyFileReadOptions & {
  readonly onObservedCustodyHold?: (observation: ObservedSupervisorCustody) => void;
};

const CustodyCandidateRef = Schema.Struct({
  threadId: Schema.String,
});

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
        candidate: Schema.optionalKey(CustodyCandidateRef),
      }),
    ),
    committedTransitionId: Schema.optionalKey(Schema.String),
    pendingBootstrap: Schema.optionalKey(
      Schema.Struct({
        transitionId: Schema.String,
        briefing: Schema.optionalKey(Schema.String),
      }),
    ),
    lastAbort: Schema.optionalKey(
      Schema.Struct({
        transitionId: Schema.String,
      }),
    ),
    pendingDiscard: Schema.optionalKey(
      Schema.Struct({
        transitionId: Schema.String,
        candidate: Schema.optionalKey(CustodyCandidateRef),
      }),
    ),
  }),
);

const decodeCommittedCandidate = Schema.decodeEffect(CommittedCandidate);
const decodeStartCustody = Schema.decodeEffect(StartCustody);

type StartCustodyState = typeof StartCustody.Type;

type DurableCustodyStateRow = {
  readonly generation: number;
  readonly holder_thread_id: string;
  readonly previous_thread_id: string | null;
  readonly pending_archive: string | null;
  readonly stage_phase: CustodyStagePhase | null;
  readonly stage_old: string | null;
  readonly stage_generation: number | null;
  readonly stage_transition_id: string | null;
  readonly stage_candidate_thread_id: string | null;
  readonly committed_transition_id: string | null;
  readonly pending_bootstrap_transition_id: string | null;
  readonly consumed_bootstrap_transition_id: string | null;
  readonly last_abort_transition_id: string | null;
  readonly custody_source: "projection-reconcile" | "custody-file";
};

type DurableCustodySnapshot = {
  readonly state: DurableCustodyStateRow | null;
  readonly retiredIds: ReadonlySet<string>;
  readonly abortedTransitionIds: ReadonlySet<string>;
  readonly enrolledCount: number;
};

type RawReadResult =
  | { readonly ok: true; readonly content: string }
  | { readonly ok: false; readonly absent: true }
  | { readonly ok: false; readonly absent: false; readonly reason: string };

type ExternalCustodyReadResult =
  | { readonly kind: "absent" }
  | { readonly kind: "corrupt"; readonly reason: string }
  | { readonly kind: "ok"; readonly state: StartCustodyState };

export class SupervisorStartFencedError extends Schema.TaggedError<SupervisorStartFencedError>()(
  "SupervisorStartFencedError",
  {
    reason: Schema.optionalKey(Schema.String),
  },
) {}

const isSupervisorPrefixedThreadId = (threadId: string): boolean =>
  threadId.startsWith(SUPERVISOR_THREAD_PREFIX) || threadId.startsWith(SUPERVISOR_CANDIDATE_PREFIX);

const stagePhaseRank = (phase: CustodyStagePhase | null): number => {
  switch (phase) {
    case "candidate":
      return 1;
    case "fenced":
      return 2;
    case "recovery":
      return 3;
    case null:
      return 0;
  }
};

const describeError = (error: unknown): string => {
  if (typeof error === "object" && error !== null) {
    const tag = "_tag" in error && typeof error._tag === "string" ? error._tag : undefined;
    const reason =
      "reason" in error &&
      typeof error.reason === "object" &&
      error.reason !== null &&
      "_tag" in error.reason &&
      typeof error.reason._tag === "string"
        ? error.reason._tag
        : undefined;
    if (tag !== undefined && reason !== undefined) return `${tag}:${reason}`;
    if (tag !== undefined) return tag;
    if (error instanceof Error && error.name.length > 0) return error.name;
  }
  return "UnknownError";
};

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

const readFileString = (
  path: string,
  options?: CustodyFileReadOptions,
): Effect.Effect<string, PlatformError.PlatformError> =>
  options?.readFileString !== undefined
    ? options.readFileString(path)
    : Effect.flatMap(Effect.serviceOption(FileSystem.FileSystem), (ambientFs) =>
        Option.isSome(ambientFs)
          ? ambientFs.value.readFileString(path)
          : Effect.flatMap(FileSystem.FileSystem, (fs) => fs.readFileString(path)).pipe(
              Effect.provide(NodeFileSystem.layer),
            ),
      );

const validateStartCustody = (state: StartCustodyState): string | null => {
  if (state.generation < 1) {
    return "supervisor custody generation must be >= 1";
  }

  const referencedIds: Array<string> = [state.holder.threadId];
  if (state.previousThreadId !== undefined) referencedIds.push(state.previousThreadId);
  if (state.pendingArchive !== undefined && state.pendingArchive !== null) {
    referencedIds.push(state.pendingArchive);
  }
  if (state.retiredThreadIds !== undefined) {
    referencedIds.push(...state.retiredThreadIds);
  }
  if (state.stage !== undefined) {
    referencedIds.push(state.stage.old);
    if (state.stage.candidate !== undefined) {
      referencedIds.push(state.stage.candidate.threadId);
    }
  }
  if (state.pendingDiscard?.candidate !== undefined) {
    referencedIds.push(state.pendingDiscard.candidate.threadId);
  }

  for (const id of referencedIds) {
    if (!isSupervisorPrefixedThreadId(id)) {
      return "supervisor custody file references non-supervisor thread id";
    }
  }

  if (
    state.stage !== undefined &&
    (state.stage.old !== state.holder.threadId || state.stage.generation !== state.generation)
  ) {
    return "supervisor custody stage mismatch with active holder or generation";
  }

  if (
    state.stage !== undefined &&
    state.lastAbort !== undefined &&
    state.stage.transitionId === state.lastAbort.transitionId
  ) {
    return "supervisor custody stage transition matches lastAbort transitionId";
  }

  if (
    state.committedTransitionId !== undefined &&
    state.lastAbort !== undefined &&
    state.committedTransitionId === state.lastAbort.transitionId
  ) {
    return "supervisor custody committedTransitionId matches lastAbort transitionId";
  }

  if (
    state.pendingBootstrap !== undefined &&
    state.lastAbort !== undefined &&
    state.pendingBootstrap.transitionId === state.lastAbort.transitionId
  ) {
    return "supervisor custody pendingBootstrap transitionId matches lastAbort transitionId";
  }

  if (
    state.pendingBootstrap !== undefined &&
    state.pendingBootstrap.transitionId !== state.committedTransitionId
  ) {
    return "supervisor custody pendingBootstrap transitionId mismatch";
  }

  if (
    state.retiredThreadIds?.includes(state.holder.threadId) ||
    state.previousThreadId === state.holder.threadId ||
    state.pendingArchive === state.holder.threadId ||
    state.pendingDiscard?.candidate?.threadId === state.holder.threadId
  ) {
    return "supervisor custody holder is also listed as retired or pending archive";
  }

  return null;
};

type ParsedStartCustodyResult =
  | { readonly ok: true; readonly state: StartCustodyState }
  | { readonly ok: false; readonly reason: string };

const parseAndValidateStartCustody = Effect.fnUntraced(function* (
  content: string,
): Effect.fn.Return<ParsedStartCustodyResult> {
  const decoded: ParsedStartCustodyResult = yield* decodeStartCustody(content).pipe(
    Effect.map((state): ParsedStartCustodyResult => ({ ok: true, state })),
    Effect.catch((error): Effect.Effect<ParsedStartCustodyResult> =>
      Effect.succeed<ParsedStartCustodyResult>({
        ok: false,
        reason: `supervisor custody file malformed or schema mismatch: ${describeError(error)}`,
      }),
    ),
  );

  if (!decoded.ok) {
    return decoded;
  }

  const validationError = validateStartCustody(decoded.state);
  if (validationError !== null) {
    return { ok: false, reason: validationError };
  }

  return decoded;
});

const readExternalStartCustody = Effect.fnUntraced(function* (
  options?: CustodyFileReadOptions,
): Effect.fn.Return<ExternalCustodyReadResult> {
  const path = yield* supervisorCustodyPath;
  if (path === undefined) return { kind: "absent" };

  const rawResult: RawReadResult = yield* readFileString(path, options).pipe(
    Effect.map((content): RawReadResult => ({ ok: true, content })),
    Effect.catch((error): Effect.Effect<RawReadResult> =>
      error._tag === "PlatformError" && error.reason._tag === "NotFound"
        ? Effect.succeed<RawReadResult>({ ok: false, absent: true })
        : Effect.succeed<RawReadResult>({
            ok: false,
            absent: false,
            reason: `supervisor custody file unreadable: ${describeError(error)}`,
          }),
    ),
  );

  if (!rawResult.ok) {
    return rawResult.absent ? { kind: "absent" } : { kind: "corrupt", reason: rawResult.reason };
  }

  const parsed = yield* parseAndValidateStartCustody(rawResult.content);
  if (!parsed.ok) {
    return { kind: "corrupt", reason: parsed.reason };
  }

  return { kind: "ok", state: parsed.state };
});

const hasTable = (sql: SqlClient.SqlClient, tableName: string) =>
  sql<{ readonly present: number }>`
    SELECT 1 AS present
    FROM sqlite_master
    WHERE type = 'table' AND name = ${tableName}
    LIMIT 1
  `.pipe(Effect.map((rows) => rows.length > 0));

const ensureSupervisorCustodyTables = Effect.fnUntraced(function* (sql: SqlClient.SqlClient) {
  yield* sql`
    CREATE TABLE IF NOT EXISTS orchestration_v2_supervisor_custody_members (
      thread_id TEXT PRIMARY KEY,
      role TEXT NOT NULL,
      generation INTEGER NOT NULL,
      retired INTEGER NOT NULL DEFAULT 0,
      source TEXT NOT NULL,
      updated_at TEXT NOT NULL
    )
  `;
  yield* sql`
    CREATE TABLE IF NOT EXISTS orchestration_v2_supervisor_custody_state (
      singleton_id INTEGER PRIMARY KEY CHECK (singleton_id = 1),
      generation INTEGER NOT NULL,
      holder_thread_id TEXT NOT NULL,
      previous_thread_id TEXT,
      pending_archive TEXT,
      stage_phase TEXT,
      stage_old TEXT,
      stage_generation INTEGER,
      stage_transition_id TEXT,
      stage_candidate_thread_id TEXT,
      committed_transition_id TEXT,
      pending_bootstrap_transition_id TEXT,
      consumed_bootstrap_transition_id TEXT,
      last_abort_transition_id TEXT,
      last_decision TEXT NOT NULL,
      last_decision_reason TEXT,
      custody_source TEXT NOT NULL,
      updated_at TEXT NOT NULL
    )
  `;
  yield* sql`
    CREATE TABLE IF NOT EXISTS orchestration_v2_supervisor_custody_aborted_transitions (
      transition_id TEXT PRIMARY KEY,
      generation INTEGER NOT NULL,
      recorded_at TEXT NOT NULL
    )
  `;
});

const loadDurableCustodyReadOnly = Effect.fnUntraced(function* (sql: SqlClient.SqlClient) {
  const membersExists = yield* hasTable(sql, MEMBERS_TABLE);
  const stateExists = yield* hasTable(sql, STATE_TABLE);
  const abortedExists = yield* hasTable(sql, ABORTED_TRANSITIONS_TABLE);

  let enrolledCount = 0;
  const retiredIds = new Set<string>();
  if (membersExists) {
    const countRows = yield* sql<{ readonly count: number }>`
      SELECT COUNT(*) AS count
      FROM orchestration_v2_supervisor_custody_members
    `;
    enrolledCount = Number(countRows[0]?.count ?? 0);

    const retiredRows = yield* sql<{ readonly thread_id: string }>`
      SELECT thread_id
      FROM orchestration_v2_supervisor_custody_members
      WHERE retired = 1
    `;
    for (const row of retiredRows) {
      retiredIds.add(row.thread_id);
    }
  }

  let state: DurableCustodyStateRow | null = null;
  if (stateExists) {
    const stateRows = yield* sql<DurableCustodyStateRow>`
      SELECT
        generation,
        holder_thread_id,
        previous_thread_id,
        pending_archive,
        stage_phase,
        stage_old,
        stage_generation,
        stage_transition_id,
        stage_candidate_thread_id,
        committed_transition_id,
        pending_bootstrap_transition_id,
        consumed_bootstrap_transition_id,
        last_abort_transition_id,
        custody_source
      FROM orchestration_v2_supervisor_custody_state
      WHERE singleton_id = 1
      LIMIT 1
    `;
    state = stateRows[0] ?? null;
  }

  const abortedTransitionIds = new Set<string>();
  if (abortedExists) {
    const abortedRows = yield* sql<{ readonly transition_id: string }>`
      SELECT transition_id
      FROM orchestration_v2_supervisor_custody_aborted_transitions
    `;
    for (const row of abortedRows) {
      abortedTransitionIds.add(row.transition_id);
    }
  }
  if (state?.last_abort_transition_id !== null && state?.last_abort_transition_id !== undefined) {
    abortedTransitionIds.add(state.last_abort_transition_id);
  }

  const snapshot: DurableCustodySnapshot = {
    state,
    retiredIds,
    abortedTransitionIds,
    enrolledCount,
  };
  return snapshot;
});

const upsertCustodyMember = (
  sql: SqlClient.SqlClient,
  input: {
    readonly threadId: string;
    readonly role: CustodyMemberRole;
    readonly generation: number;
    readonly retired: boolean;
    readonly source: "custody-file" | "projection-reconcile" | "cold-candidate-create";
    readonly now: string;
  },
) => sql`
  INSERT INTO orchestration_v2_supervisor_custody_members (
    thread_id,
    role,
    generation,
    retired,
    source,
    updated_at
  )
  VALUES (
    ${input.threadId},
    ${input.role},
    ${input.generation},
    ${input.retired ? 1 : 0},
    ${input.source},
    ${input.now}
  )
  ON CONFLICT(thread_id)
  DO UPDATE SET
    role = CASE
      WHEN orchestration_v2_supervisor_custody_members.retired = 1
        AND excluded.source = 'projection-reconcile'
        AND orchestration_v2_supervisor_custody_members.source != 'projection-reconcile'
        THEN orchestration_v2_supervisor_custody_members.role
      WHEN orchestration_v2_supervisor_custody_members.retired = 1 THEN 'retired'
      WHEN excluded.source = 'projection-reconcile'
        AND orchestration_v2_supervisor_custody_members.source != 'projection-reconcile'
        AND excluded.retired = 0
        THEN orchestration_v2_supervisor_custody_members.role
      ELSE excluded.role
    END,
    generation = MAX(orchestration_v2_supervisor_custody_members.generation, excluded.generation),
    retired = MAX(orchestration_v2_supervisor_custody_members.retired, excluded.retired),
    source = CASE
      WHEN excluded.source = 'projection-reconcile'
        AND orchestration_v2_supervisor_custody_members.source != 'projection-reconcile'
        THEN orchestration_v2_supervisor_custody_members.source
      ELSE excluded.source
    END,
    updated_at = CASE
      WHEN excluded.source = 'projection-reconcile'
        AND orchestration_v2_supervisor_custody_members.source != 'projection-reconcile'
        AND orchestration_v2_supervisor_custody_members.retired = MAX(orchestration_v2_supervisor_custody_members.retired, excluded.retired)
        THEN orchestration_v2_supervisor_custody_members.updated_at
      ELSE excluded.updated_at
    END
`;

const isVerifiedSuccessorCommitForStage = (
  existing: DurableCustodyStateRow,
  fileState: StartCustodyState,
): boolean =>
  existing.stage_transition_id !== null &&
  fileState.committedTransitionId === existing.stage_transition_id &&
  fileState.holder.threadId !== existing.holder_thread_id &&
  (existing.stage_candidate_thread_id === null ||
    fileState.holder.threadId === existing.stage_candidate_thread_id) &&
  fileState.previousThreadId === existing.holder_thread_id &&
  (existing.stage_old === null || fileState.previousThreadId === existing.stage_old) &&
  (fileState.pendingArchive === existing.holder_thread_id ||
    (fileState.retiredThreadIds?.includes(existing.holder_thread_id) ?? false));

const isVerifiedSuccessorCommitForPendingBootstrap = (
  existing: DurableCustodyStateRow,
  fileState: StartCustodyState,
): boolean =>
  fileState.committedTransitionId !== undefined &&
  fileState.committedTransitionId !== existing.pending_bootstrap_transition_id &&
  fileState.committedTransitionId !== existing.committed_transition_id &&
  fileState.holder.threadId !== existing.holder_thread_id &&
  fileState.previousThreadId === existing.holder_thread_id &&
  (fileState.pendingArchive === existing.holder_thread_id ||
    (fileState.retiredThreadIds?.includes(existing.holder_thread_id) ?? false)) &&
  (existing.stage_transition_id === null ||
    fileState.committedTransitionId === existing.stage_transition_id) &&
  (existing.stage_candidate_thread_id === null ||
    fileState.holder.threadId === existing.stage_candidate_thread_id);

const validateMonotonicCustody = (
  durable: DurableCustodySnapshot,
  fileState: StartCustodyState,
): string | null => {
  if (durable.retiredIds.has(fileState.holder.threadId)) {
    return "supervisor custody file attempts to activate a durably retired holder";
  }

  if (
    (fileState.stage !== undefined &&
      durable.abortedTransitionIds.has(fileState.stage.transitionId)) ||
    (fileState.committedTransitionId !== undefined &&
      durable.abortedTransitionIds.has(fileState.committedTransitionId)) ||
    (fileState.pendingBootstrap !== undefined &&
      durable.abortedTransitionIds.has(fileState.pendingBootstrap.transitionId))
  ) {
    return "stale supervisor custody file replaying aborted transition";
  }

  const existing = durable.state;
  if (existing === null) return null;

  if (fileState.generation < existing.generation) {
    return "stale supervisor custody generation behind committed state";
  }

  if (existing.custody_source !== "custody-file") {
    return null;
  }

  if (fileState.generation === existing.generation) {
    if (fileState.holder.threadId !== existing.holder_thread_id) {
      return "conflicting supervisor custody holder for committed generation";
    }

    if (
      existing.committed_transition_id !== null &&
      fileState.committedTransitionId !== undefined &&
      fileState.committedTransitionId !== existing.committed_transition_id
    ) {
      return "conflicting supervisor custody committedTransitionId for committed generation";
    }

    if (existing.stage_phase !== null) {
      const hasMatchingAbort =
        existing.stage_transition_id !== null &&
        fileState.lastAbort?.transitionId === existing.stage_transition_id;

      if (fileState.stage === undefined) {
        if (!hasMatchingAbort) {
          return "stale supervisor custody file missing active stage without matching abort";
        }
      } else if (existing.stage_transition_id === fileState.stage.transitionId) {
        if (stagePhaseRank(fileState.stage.phase) < stagePhaseRank(existing.stage_phase)) {
          return "stale supervisor custody stage phase regression";
        }
      } else if (!hasMatchingAbort) {
        return "conflicting supervisor custody stage transition without matching abort";
      }
    }

    if (
      existing.pending_bootstrap_transition_id !== null &&
      existing.consumed_bootstrap_transition_id !== existing.pending_bootstrap_transition_id &&
      fileState.pendingBootstrap === undefined
    ) {
      return "supervisor custody file cleared pendingBootstrap before bootstrap seed committed";
    }

    if (
      existing.pending_bootstrap_transition_id !== null &&
      fileState.pendingBootstrap !== undefined &&
      fileState.pendingBootstrap.transitionId !== existing.pending_bootstrap_transition_id
    ) {
      return "conflicting supervisor custody pendingBootstrap transitionId for committed generation";
    }

    return null;
  }

  // Higher generation: an active unresolved stage or unconsumed pendingBootstrap cannot be
  // cleared without either a matching abort or a verified successor commit.
  if (existing.stage_phase !== null) {
    const hasMatchingStageAbort =
      existing.stage_transition_id !== null &&
      fileState.lastAbort?.transitionId === existing.stage_transition_id;
    const isValidPostAbortHolderChange =
      hasMatchingStageAbort &&
      (fileState.holder.threadId === existing.holder_thread_id ||
        (fileState.committedTransitionId !== undefined &&
          fileState.previousThreadId === existing.holder_thread_id &&
          (fileState.pendingArchive === existing.holder_thread_id ||
            (fileState.retiredThreadIds?.includes(existing.holder_thread_id) ?? false))));
    if (!isValidPostAbortHolderChange && !isVerifiedSuccessorCommitForStage(existing, fileState)) {
      return "higher-generation supervisor custody file cannot clear active stage without matching abort or verified successor commit";
    }
  }

  if (
    existing.pending_bootstrap_transition_id !== null &&
    existing.consumed_bootstrap_transition_id !== existing.pending_bootstrap_transition_id
  ) {
    const hasMatchingBootstrapAbort =
      fileState.lastAbort?.transitionId === existing.pending_bootstrap_transition_id;
    if (
      !hasMatchingBootstrapAbort &&
      !isVerifiedSuccessorCommitForPendingBootstrap(existing, fileState)
    ) {
      return "higher-generation supervisor custody file cannot clear pendingBootstrap before bootstrap seed committed";
    }
  }

  return null;
};

const collectRetiredIdsFromState = (state: StartCustodyState): Set<string> => {
  const retiredSet = new Set<string>();
  for (const id of state.retiredThreadIds ?? []) retiredSet.add(id);
  if (state.previousThreadId !== undefined) retiredSet.add(state.previousThreadId);
  if (state.pendingArchive !== undefined && state.pendingArchive !== null) {
    retiredSet.add(state.pendingArchive);
  }
  if (state.pendingDiscard?.candidate !== undefined) {
    retiredSet.add(state.pendingDiscard.candidate.threadId);
  }
  return retiredSet;
};

const needsCustodyObservationPersistence = (
  durable: DurableCustodySnapshot,
  state: StartCustodyState,
): boolean => {
  const existing = durable.state;
  if (existing === null || existing.custody_source !== "custody-file") return true;
  if (state.generation > existing.generation) return true;
  if (state.holder.threadId !== existing.holder_thread_id) return true;

  if (state.stage !== undefined) {
    if (
      existing.stage_transition_id !== state.stage.transitionId ||
      stagePhaseRank(state.stage.phase) > stagePhaseRank(existing.stage_phase) ||
      (state.stage.candidate?.threadId ?? null) !== existing.stage_candidate_thread_id
    ) {
      return true;
    }
  } else if (existing.stage_phase !== null) {
    return true;
  }

  if (
    state.lastAbort !== undefined &&
    (existing.last_abort_transition_id !== state.lastAbort.transitionId ||
      !durable.abortedTransitionIds.has(state.lastAbort.transitionId))
  ) {
    return true;
  }

  if ((state.pendingBootstrap?.transitionId ?? null) !== existing.pending_bootstrap_transition_id) {
    return true;
  }

  for (const retiredId of collectRetiredIdsFromState(state)) {
    if (!durable.retiredIds.has(retiredId)) {
      return true;
    }
  }

  return false;
};

const commitDurableCustodyState = Effect.fnUntraced(function* (
  sql: SqlClient.SqlClient,
  input: {
    readonly state: StartCustodyState;
    readonly durable: DurableCustodySnapshot;
    readonly lastDecision: "reconciled" | "admitted" | "verified" | "denied";
    readonly lastDecisionReason: string | null;
    readonly consumedBootstrapTransitionId?: string;
    readonly memberSource?: "custody-file" | "cold-candidate-create";
  },
) {
  const now = DateTime.formatIso(yield* DateTime.now);
  const { state, durable } = input;
  const memberSource = input.memberSource ?? "custody-file";
  const retiredSet = collectRetiredIdsFromState(state);

  yield* upsertCustodyMember(sql, {
    threadId: state.holder.threadId,
    role: state.pendingBootstrap !== undefined ? "pending_bootstrap" : "holder",
    generation: state.generation,
    retired: false,
    source: memberSource,
    now,
  });

  if (state.stage?.candidate !== undefined) {
    yield* upsertCustodyMember(sql, {
      threadId: state.stage.candidate.threadId,
      role: "staged",
      generation: state.generation,
      retired: false,
      source: memberSource,
      now,
    });
  }

  for (const retiredId of retiredSet) {
    const role: CustodyMemberRole =
      state.pendingDiscard?.candidate?.threadId === retiredId
        ? "pending_discard"
        : state.pendingArchive === retiredId
          ? "pending_archive"
          : state.previousThreadId === retiredId
            ? "previous"
            : "retired";
    yield* upsertCustodyMember(sql, {
      threadId: retiredId,
      role,
      generation: state.generation,
      retired: true,
      source: memberSource,
      now,
    });
  }

  const existing = durable.state;
  const preservedCommittedTransition =
    state.committedTransitionId ??
    (existing !== null &&
    existing.custody_source === "custody-file" &&
    existing.generation === state.generation
      ? existing.committed_transition_id
      : null);
  const preservedConsumedBootstrap =
    input.consumedBootstrapTransitionId ??
    (existing !== null &&
    existing.committed_transition_id !== null &&
    existing.committed_transition_id === preservedCommittedTransition
      ? existing.consumed_bootstrap_transition_id
      : null);
  const preservedAbortTransition =
    state.lastAbort?.transitionId ??
    (existing !== null && existing.generation === state.generation
      ? existing.last_abort_transition_id
      : null);

  yield* sql`
    INSERT INTO orchestration_v2_supervisor_custody_state (
      singleton_id,
      generation,
      holder_thread_id,
      previous_thread_id,
      pending_archive,
      stage_phase,
      stage_old,
      stage_generation,
      stage_transition_id,
      stage_candidate_thread_id,
      committed_transition_id,
      pending_bootstrap_transition_id,
      consumed_bootstrap_transition_id,
      last_abort_transition_id,
      last_decision,
      last_decision_reason,
      custody_source,
      updated_at
    )
    VALUES (
      1,
      ${state.generation},
      ${state.holder.threadId},
      ${state.previousThreadId ?? null},
      ${state.pendingArchive ?? null},
      ${state.stage?.phase ?? null},
      ${state.stage?.old ?? null},
      ${state.stage?.generation ?? null},
      ${state.stage?.transitionId ?? null},
      ${state.stage?.candidate?.threadId ?? null},
      ${preservedCommittedTransition},
      ${state.pendingBootstrap?.transitionId ?? null},
      ${preservedConsumedBootstrap},
      ${preservedAbortTransition},
      ${input.lastDecision},
      ${input.lastDecisionReason},
      'custody-file',
      ${now}
    )
    ON CONFLICT(singleton_id)
    DO UPDATE SET
      generation = excluded.generation,
      holder_thread_id = excluded.holder_thread_id,
      previous_thread_id = excluded.previous_thread_id,
      pending_archive = excluded.pending_archive,
      stage_phase = excluded.stage_phase,
      stage_old = excluded.stage_old,
      stage_generation = excluded.stage_generation,
      stage_transition_id = excluded.stage_transition_id,
      stage_candidate_thread_id = excluded.stage_candidate_thread_id,
      committed_transition_id = excluded.committed_transition_id,
      pending_bootstrap_transition_id = excluded.pending_bootstrap_transition_id,
      consumed_bootstrap_transition_id = excluded.consumed_bootstrap_transition_id,
      last_abort_transition_id = excluded.last_abort_transition_id,
      last_decision = excluded.last_decision,
      last_decision_reason = excluded.last_decision_reason,
      custody_source = excluded.custody_source,
      updated_at = excluded.updated_at
  `;

  if (
    existing?.last_abort_transition_id !== null &&
    existing?.last_abort_transition_id !== undefined
  ) {
    yield* sql`
      INSERT INTO orchestration_v2_supervisor_custody_aborted_transitions (
        transition_id,
        generation,
        recorded_at
      )
      VALUES (
        ${existing.last_abort_transition_id},
        ${existing.generation},
        ${now}
      )
      ON CONFLICT(transition_id) DO NOTHING
    `;
  }

  if (state.lastAbort !== undefined) {
    yield* sql`
      INSERT INTO orchestration_v2_supervisor_custody_aborted_transitions (
        transition_id,
        generation,
        recorded_at
      )
      VALUES (
        ${state.lastAbort.transitionId},
        ${state.generation},
        ${now}
      )
      ON CONFLICT(transition_id) DO NOTHING
    `;
  }
});

const findSupervisorScopedTargets = Effect.fnUntraced(function* (
  sql: SqlClient.SqlClient,
  targets: ReadonlySet<ThreadId>,
) {
  const scoped = new Set<ThreadId>();
  const nonPrefixed: Array<ThreadId> = [];

  for (const threadId of targets) {
    if (isSupervisorPrefixedThreadId(threadId)) {
      scoped.add(threadId);
    } else {
      nonPrefixed.push(threadId);
    }
  }

  if (nonPrefixed.length > 0 && (yield* hasTable(sql, MEMBERS_TABLE))) {
    const enrolledRows = yield* sql<{ readonly thread_id: ThreadId }>`
      SELECT thread_id
      FROM orchestration_v2_supervisor_custody_members
      WHERE ${sql.in("thread_id", nonPrefixed)}
    `;
    for (const row of enrolledRows) {
      scoped.add(row.thread_id);
    }
  }

  return scoped;
});

const failClosed = (
  reason: string,
  metadata: {
    readonly scopedTargets: ReadonlyArray<string>;
    readonly targetCount: number;
    readonly durableGeneration: number | null;
  },
) =>
  Effect.logError("Supervisor custody fenced start", {
    reason,
    scopedTargets: metadata.scopedTargets,
    targetCount: metadata.targetCount,
    durableGeneration: metadata.durableGeneration,
  }).pipe(Effect.andThen(Effect.fail(new SupervisorStartFencedError({ reason }))));

// Reconcile durable Supervisor membership from verified native T3 projections (and valid custody file if present).
export const persistObservedSupervisorCustody = Effect.fn(
  "SupervisorColdCandidate.persistObservedCustody",
)(function* (sql: SqlClient.SqlClient, observation: ObservedSupervisorCustody) {
  yield* ensureSupervisorCustodyTables(sql);
  const durable = yield* loadDurableCustodyReadOnly(sql);
  if (validateMonotonicCustody(durable, observation.state) !== null) {
    return;
  }
  if (!needsCustodyObservationPersistence(durable, observation.state)) {
    return;
  }
  yield* commitDurableCustodyState(sql, {
    state: observation.state,
    durable,
    lastDecision: "denied",
    lastDecisionReason: observation.reason,
  });
});

export const reconcileSupervisorCustodyEnrollment = Effect.fn(
  "SupervisorColdCandidate.reconcileEnrollment",
)(function* (sql: SqlClient.SqlClient, options?: CustodyFileReadOptions) {
  yield* ensureSupervisorCustodyTables(sql);
  const now = DateTime.formatIso(yield* DateTime.now);

  // Clean up any prior case-insensitive projection-reconcile enrollments of ordinary threads
  // without touching custody-file, cold-candidate-create, or verified migration records.
  yield* sql`
    DELETE FROM orchestration_v2_supervisor_custody_members
    WHERE source = 'projection-reconcile'
      AND NOT (
        thread_id GLOB 'supervisor:*'
        OR thread_id GLOB 'supervisor-candidate:*'
      )
  `;
  yield* sql`
    DELETE FROM orchestration_v2_supervisor_custody_state
    WHERE singleton_id = 1
      AND custody_source = 'projection-reconcile'
      AND NOT (holder_thread_id GLOB 'supervisor:*')
  `;

  if (yield* hasTable(sql, "orchestration_v2_projection_threads")) {
    const rows = yield* sql<{
      readonly thread_id: string;
      readonly archived_at: string | null;
      readonly deleted_at: string | null;
    }>`
      SELECT thread_id, archived_at, deleted_at
      FROM orchestration_v2_projection_threads
      WHERE thread_id GLOB 'supervisor:*'
         OR thread_id GLOB 'supervisor-candidate:*'
      ORDER BY created_at DESC
    `;

    const activeHolders: Array<string> = [];
    for (const row of rows) {
      if (!isSupervisorPrefixedThreadId(row.thread_id)) continue;
      const isRetired = row.archived_at !== null || row.deleted_at !== null;
      if (isRetired) {
        yield* upsertCustodyMember(sql, {
          threadId: row.thread_id,
          role: "retired",
          generation: 0,
          retired: true,
          source: "projection-reconcile",
          now,
        });
      } else {
        const isCandidate = row.thread_id.startsWith(SUPERVISOR_CANDIDATE_PREFIX);
        if (!isCandidate) activeHolders.push(row.thread_id);
        yield* upsertCustodyMember(sql, {
          threadId: row.thread_id,
          role: isCandidate ? "staged" : "holder",
          generation: 0,
          retired: false,
          source: "projection-reconcile",
          now,
        });
      }
    }

    if (activeHolders.length === 1) {
      const activeHolder = activeHolders[0]!;
      yield* sql`
        INSERT INTO orchestration_v2_supervisor_custody_state (
          singleton_id,
          generation,
          holder_thread_id,
          previous_thread_id,
          pending_archive,
          stage_phase,
          stage_old,
          stage_generation,
          stage_transition_id,
          stage_candidate_thread_id,
          committed_transition_id,
          pending_bootstrap_transition_id,
          consumed_bootstrap_transition_id,
          last_abort_transition_id,
          last_decision,
          last_decision_reason,
          custody_source,
          updated_at
        )
        VALUES (
          1,
          0,
          ${activeHolder},
          NULL,
          NULL,
          NULL,
          NULL,
          NULL,
          NULL,
          NULL,
          NULL,
          NULL,
          NULL,
          NULL,
          'reconciled',
          'reconciled active holder from projection threads',
          'projection-reconcile',
          ${now}
        )
        ON CONFLICT(singleton_id) DO NOTHING
      `;
    }
  }

  const durable = yield* loadDurableCustodyReadOnly(sql);
  const fileResult = yield* readExternalStartCustody(options);
  if (fileResult.kind === "corrupt") {
    yield* Effect.logError("Supervisor custody file corrupt during startup reconciliation", {
      reason: fileResult.reason,
      durableGeneration:
        durable.state && durable.state.generation > 0 ? durable.state.generation : null,
      enrolledCount: durable.enrolledCount,
    });
    return;
  }
  if (fileResult.kind === "ok") {
    const monotonicError = validateMonotonicCustody(durable, fileResult.state);
    if (monotonicError !== null) {
      yield* Effect.logError("Supervisor custody file rejected during startup reconciliation", {
        reason: monotonicError,
        durableGeneration:
          durable.state && durable.state.generation > 0 ? durable.state.generation : null,
        enrolledCount: durable.enrolledCount,
      });
      return;
    }
    yield* commitDurableCustodyState(sql, {
      state: fileResult.state,
      durable,
      lastDecision: "reconciled",
      lastDecisionReason: "reconciled verified custody file",
    });
  }
});

// Called inside T3's SQLite writer transaction, before it can publish any start.
export const guardSupervisorStarts = Effect.fn("SupervisorColdCandidate.guardStarts")(function* (
  sql: SqlClient.SqlClient,
  events: ReadonlyArray<OrchestrationV2DomainEvent>,
  effects: ReadonlyArray<PendingOrchestrationEffectV2>,
  commandId?: string,
  queueControlThreadId?: ThreadId,
  options?: CustodyGuardOptions,
) {
  const targets = new Set<ThreadId>();
  for (const event of events) {
    if (event.type === "run.created") targets.add(event.threadId);
  }
  for (const effect of effects) {
    if (
      effect.request.type === "provider-turn.start" ||
      effect.request.type === "provider-turn.restart"
    ) {
      targets.add(effect.threadId);
    }
  }
  if (queueControlThreadId !== undefined) targets.add(queueControlThreadId);
  if (targets.size === 0) return;

  // Scope check BEFORE touching T3CODE_SUPERVISOR_CUSTODY_PATH on disk.
  const scopedTargets = yield* findSupervisorScopedTargets(sql, targets);
  if (scopedTargets.size === 0) return;

  yield* ensureSupervisorCustodyTables(sql);
  const durable = yield* loadDurableCustodyReadOnly(sql);
  const durableGeneration =
    durable.state !== null && durable.state.generation > 0 ? durable.state.generation : null;
  const scopedTargetList = Array.from(scopedTargets);

  const fileResult = yield* readExternalStartCustody(options);
  if (fileResult.kind === "corrupt") {
    return yield* failClosed(fileResult.reason, {
      scopedTargets: scopedTargetList,
      targetCount: targets.size,
      durableGeneration,
    });
  }

  if (fileResult.kind === "absent") {
    for (const threadId of scopedTargets) {
      if (threadId.startsWith(SUPERVISOR_CANDIDATE_PREFIX)) {
        return yield* failClosed(
          "supervisor candidate thread cannot start while custody file absent",
          {
            scopedTargets: scopedTargetList,
            targetCount: targets.size,
            durableGeneration,
          },
        );
      }
      if (durable.retiredIds.has(threadId)) {
        return yield* failClosed("supervisor thread is durably retired", {
          scopedTargets: scopedTargetList,
          targetCount: targets.size,
          durableGeneration,
        });
      }
      if (durable.state !== null && durable.state.custody_source === "custody-file") {
        if (
          durable.state.stage_old === threadId &&
          durable.state.stage_phase !== null &&
          durable.state.stage_phase !== "candidate"
        ) {
          return yield* failClosed("durable supervisor fence active while custody file absent", {
            scopedTargets: scopedTargetList,
            targetCount: targets.size,
            durableGeneration,
          });
        }
        if (
          threadId === durable.state.holder_thread_id &&
          durable.state.pending_bootstrap_transition_id !== null &&
          durable.state.consumed_bootstrap_transition_id !==
            durable.state.pending_bootstrap_transition_id
        ) {
          return yield* failClosed(
            "durable supervisor pendingBootstrap unconsumed while custody file absent",
            {
              scopedTargets: scopedTargetList,
              targetCount: targets.size,
              durableGeneration,
            },
          );
        }
      }
    }
    return;
  }

  const state = fileResult.state;
  const monotonicError = validateMonotonicCustody(durable, state);
  if (monotonicError !== null) {
    return yield* failClosed(monotonicError, {
      scopedTargets: scopedTargetList,
      targetCount: targets.size,
      durableGeneration,
    });
  }

  const recordValidatedHoldAndFailClosed = Effect.fnUntraced(function* (reason: string) {
    if (needsCustodyObservationPersistence(durable, state)) {
      if (options?.onObservedCustodyHold !== undefined) {
        options.onObservedCustodyHold({ state, reason });
      } else {
        yield* commitDurableCustodyState(sql, {
          state,
          durable,
          lastDecision: "denied",
          lastDecisionReason: reason,
        });
      }
    }
    return yield* failClosed(reason, {
      scopedTargets: scopedTargetList,
      targetCount: targets.size,
      durableGeneration: state.generation,
    });
  });

  const { holder, stage, pendingBootstrap } = state;
  let consumedBootstrapTransitionId: string | undefined;

  for (const threadId of scopedTargets) {
    if (
      durable.retiredIds.has(threadId) ||
      state.retiredThreadIds?.includes(threadId) ||
      state.previousThreadId === threadId ||
      state.pendingArchive === threadId ||
      state.pendingDiscard?.candidate?.threadId === threadId
    ) {
      return yield* recordValidatedHoldAndFailClosed(
        "retired or discarded supervisor thread cannot start",
      );
    }
    if (stage?.old === threadId && stage.phase !== "candidate") {
      return yield* recordValidatedHoldAndFailClosed(
        `supervisor holder is fenced in stage phase '${stage.phase}'`,
      );
    }
    if (threadId !== holder.threadId || pendingBootstrap === undefined) continue;
    if (durable.state?.consumed_bootstrap_transition_id === pendingBootstrap.transitionId) {
      return yield* recordValidatedHoldAndFailClosed("supervisor bootstrap seed already consumed");
    }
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
          pendingBootstrap.briefing !== undefined &&
          event.payload.text === pendingBootstrap.briefing &&
          event.payload.attachments.length === 0,
      )
    ) {
      return yield* recordValidatedHoldAndFailClosed(
        "supervisor pendingBootstrap requires exact single-use seed",
      );
    }
    consumedBootstrapTransitionId = pendingBootstrap.transitionId;
  }

  yield* commitDurableCustodyState(sql, {
    state,
    durable,
    lastDecision: "admitted",
    lastDecisionReason:
      consumedBootstrapTransitionId !== undefined
        ? "admitted single-use supervisor bootstrap seed"
        : "admitted supervisor start",
    ...(consumedBootstrapTransitionId === undefined ? {} : { consumedBootstrapTransitionId }),
  });
});

// The caller takes the same writer lane as guardSupervisorStarts before reading the projection.
export const verifySupervisorStartFence = Effect.fn("SupervisorColdCandidate.verifyStartFence")(
  function* (
    sql: SqlClient.SqlClient,
    threadId: ThreadId,
    fence: { readonly generation: number; readonly transitionId: string },
    options?: CustodyFileReadOptions,
  ) {
    yield* ensureSupervisorCustodyTables(sql);
    const durable = yield* loadDurableCustodyReadOnly(sql);
    const durableGeneration =
      durable.state !== null && durable.state.generation > 0 ? durable.state.generation : null;

    const fileResult = yield* readExternalStartCustody(options);
    if (fileResult.kind !== "ok") {
      const reason =
        fileResult.kind === "corrupt"
          ? fileResult.reason
          : "supervisor custody file absent during fence verification";
      return yield* failClosed(reason, {
        scopedTargets: [threadId],
        targetCount: 1,
        durableGeneration,
      });
    }

    const state = fileResult.state;
    const monotonicError = validateMonotonicCustody(durable, state);
    if (monotonicError !== null) {
      return yield* failClosed(monotonicError, {
        scopedTargets: [threadId],
        targetCount: 1,
        durableGeneration,
      });
    }

    if (
      state.holder.threadId !== threadId ||
      state.generation !== fence.generation ||
      state.stage?.old !== threadId ||
      state.stage.generation !== fence.generation ||
      state.stage.transitionId !== fence.transitionId ||
      state.stage.phase !== "fenced"
    ) {
      return yield* failClosed("supervisor start fence verification mismatch", {
        scopedTargets: [threadId],
        targetCount: 1,
        durableGeneration: state.generation,
      });
    }

    yield* commitDurableCustodyState(sql, {
      state,
      durable,
      lastDecision: "verified",
      lastDecisionReason: `verified fenced stage transition ${fence.transitionId}`,
    });
  },
);

export const permitsColdCandidateCreate = Effect.fn("SupervisorColdCandidate.permitsCreate")(
  function* (
    sql: SqlClient.SqlClient,
    thread: OrchestrationV2AppThread,
    commandId: string | undefined,
    options?: CustodyFileReadOptions,
  ) {
    const path = yield* supervisorCustodyPath;
    if (path === undefined || commandId === undefined || !isSupervisorPrefixedThreadId(thread.id)) {
      return false;
    }

    const rawContent = yield* readFileString(path, options).pipe(Effect.orElseSucceed(() => null));
    if (rawContent === null) {
      return false;
    }

    const parsedFull = yield* parseAndValidateStartCustody(rawContent);
    if (!parsedFull.ok) {
      return false;
    }
    const fullState = parsedFull.state;

    const coldState = yield* decodeCommittedCandidate(rawContent).pipe(
      Effect.orElseSucceed(() => null),
    );
    if (
      coldState === null ||
      coldState.generation <= 1 ||
      coldState.generation !== fullState.generation ||
      !isSupervisorPrefixedThreadId(coldState.holder.threadId) ||
      !isSupervisorPrefixedThreadId(coldState.previousThreadId) ||
      coldState.previousThreadId !== coldState.pendingArchive ||
      coldState.previousThreadId === coldState.holder.threadId ||
      coldState.pendingBootstrap.transitionId !== coldState.committedTransitionId ||
      coldState.pendingBootstrap.inventoryDigest !== coldState.inventoryDigest ||
      commandId !== `supervisor-bootstrap-create:${coldState.committedTransitionId}` ||
      coldState.holder.threadId !== thread.id ||
      coldState.holder.projectId !== thread.projectId ||
      thread.title !== (coldState.pendingBootstrap.createTitle ?? "Lazerpug Supervisor") ||
      thread.linkOrigin !== undefined ||
      thread.delegatedFrom !== undefined ||
      thread.runtimeMode !== "full-access" ||
      thread.interactionMode !== "default" ||
      thread.branch !== null ||
      thread.worktreePath !== null ||
      !modelSelectionsEqual(thread.modelSelection, {
        instanceId: coldState.holder.provider,
        model: coldState.holder.model,
        options: coldState.holder.options,
      })
    ) {
      return false;
    }

    yield* ensureSupervisorCustodyTables(sql);
    const durable = yield* loadDurableCustodyReadOnly(sql);
    if (validateMonotonicCustody(durable, fullState) !== null) {
      return false;
    }

    yield* commitDurableCustodyState(sql, {
      state: fullState,
      durable,
      lastDecision: "admitted",
      lastDecisionReason: "admitted cold supervisor candidate create",
      memberSource: "cold-candidate-create",
    });

    return true;
  },
);

// Strictly read-only observability for server.getConfig: never mutates SQLite and never triggers starts.
export const readSupervisorCustodyStatus = Effect.fn("SupervisorColdCandidate.readStatus")(
  function* (
    sql: SqlClient.SqlClient,
    options?: CustodyFileReadOptions,
  ): Effect.fn.Return<SupervisorCustodyStatus> {
    const durable = yield* loadDurableCustodyReadOnly(sql).pipe(
      Effect.orElseSucceed((): DurableCustodySnapshot => ({
        state: null,
        retiredIds: new Set<string>(),
        abortedTransitionIds: new Set<string>(),
        enrolledCount: 0,
      })),
    );
    const durableGeneration =
      durable.state !== null && durable.state.generation > 0 ? durable.state.generation : null;

    const fileResult = yield* readExternalStartCustody(options);
    if (fileResult.kind === "absent") {
      return {
        status: "absent" as const,
        generation: durableGeneration,
        enrolledCount: durable.enrolledCount,
      };
    }
    if (fileResult.kind === "corrupt") {
      return {
        status: "corrupt" as const,
        generation: durableGeneration,
        enrolledCount: durable.enrolledCount,
      };
    }

    const monotonicError = validateMonotonicCustody(durable, fileResult.state);
    if (monotonicError !== null) {
      return {
        status: "corrupt" as const,
        generation: durableGeneration,
        enrolledCount: durable.enrolledCount,
      };
    }

    return {
      status: "ok" as const,
      generation: fileResult.state.generation,
      enrolledCount: durable.enrolledCount,
    };
  },
);
