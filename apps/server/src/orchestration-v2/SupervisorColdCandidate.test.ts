import * as NodeFileSystem from "@effect/platform-node/NodeFileSystem";
import * as NodePath from "@effect/platform-node/NodePath";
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
  type OrchestrationV2AppThread,
  type OrchestrationV2DomainEvent,
} from "@t3tools/contracts";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Logger from "effect/Logger";
import * as Path from "effect/Path";
import * as PlatformError from "effect/PlatformError";
import * as SqlClient from "effect/sql/SqlClient";

import * as SqlitePersistence from "../persistence/Sqlite.ts";
import type { PendingOrchestrationEffectV2 } from "./EffectOutbox.ts";
import * as EventSink from "./EventSink.ts";
import * as EventStore from "./EventStore.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import {
  guardSupervisorStarts,
  permitsColdCandidateCreate,
  readSupervisorCustodyStatus,
  reconcileSupervisorCustodyEnrollment,
  SupervisorStartFencedError,
  verifySupervisorStartFence,
} from "./SupervisorColdCandidate.ts";

const PROJECT_ID = ProjectId.make("project:supervisor-custody-test");
const PROVIDER_ID = ProviderInstanceId.make("codex");
const MODEL_SELECTION = {
  instanceId: PROVIDER_ID,
  model: "gpt-5.4",
  options: [{ id: "reasoningEffort", value: "high" }],
} as const;

const ACTIVE_SUPERVISOR = ThreadId.make("supervisor:synthetic-active-gen4");
const RETIRED_SUPERVISOR = ThreadId.make("supervisor:synthetic-retired-gen3");
const CANDIDATE_SUPERVISOR = ThreadId.make("supervisor-candidate:gen5-cold-1");
const ENGINEER_THREAD = ThreadId.make("thread:engineer-item2-1");
const BOOKKEEPER_THREAD = ThreadId.make("thread:bookkeeper-item2-1");
const DATA_THREAD = ThreadId.make("thread:data-item2-1");

const PR433_SEATD_JSON = JSON.stringify({
  generation: 3,
  holder: ACTIVE_SUPERVISOR,
  state: "active",
  seat: "supervisor",
});

const TRUNCATED_JSON = '{"generation": 4, "holder": {"threadId": "supervisor:';

let eventCounter = 0;
function nextEventId(prefix: string): EventId {
  eventCounter += 1;
  return EventId.make(`${prefix}:${eventCounter}`);
}

function makeValidCustody(overrides: Record<string, unknown> = {}): string {
  return JSON.stringify({
    generation: 4,
    holder: {
      threadId: ACTIVE_SUPERVISOR,
      provider: PROVIDER_ID,
      model: MODEL_SELECTION.model,
      options: MODEL_SELECTION.options,
    },
    previousThreadId: RETIRED_SUPERVISOR,
    retiredThreadIds: [RETIRED_SUPERVISOR],
    ...overrides,
  });
}

function makeRunCreatedEvent(
  threadId: ThreadId,
  now: DateTime.Utc,
  options?: {
    readonly userMessageId?: MessageId;
    readonly runId?: RunId;
    readonly eventId?: EventId;
    readonly ordinal?: number;
  },
): OrchestrationV2DomainEvent {
  const runId = options?.runId ?? RunId.make(`run:${threadId}:${options?.ordinal ?? 1}`);
  return {
    id: options?.eventId ?? nextEventId(`evt:run:${threadId}`),
    threadId,
    occurredAt: now,
    type: "run.created",
    payload: {
      id: runId,
      threadId,
      ordinal: options?.ordinal ?? 1,
      providerInstanceId: PROVIDER_ID,
      modelSelection: MODEL_SELECTION,
      providerThreadId: null,
      userMessageId: options?.userMessageId ?? MessageId.make(`msg:${threadId}`),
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

function makeStartEffect(
  threadId: ThreadId,
  type: "provider-turn.start" | "provider-turn.restart" = "provider-turn.start",
): PendingOrchestrationEffectV2 {
  const runId = RunId.make(`run:${threadId}:1`);
  return {
    id: `effect:${type}:${threadId}`,
    commandId: CommandId.make(`cmd:${type}:${threadId}`),
    threadId,
    request:
      type === "provider-turn.start"
        ? {
            type: "provider-turn.start",
            runId,
          }
        : {
            type: "provider-turn.restart",
            providerSessionId: ProviderSessionId.make(`session:${threadId}`),
            providerThreadId: ProviderThreadId.make(`provider-thread:${threadId}`),
            providerTurnId: ProviderTurnId.make(`provider-turn:${threadId}`),
            interruptedAttemptId: RunAttemptId.make(`attempt:${threadId}`),
            runId,
          },
  };
}

function makeAppThread(
  id: ThreadId,
  now: DateTime.Utc,
  overrides?: Partial<OrchestrationV2AppThread>,
): OrchestrationV2AppThread {
  return {
    id,
    projectId: PROJECT_ID,
    title: "Lazerpug Supervisor",
    providerInstanceId: PROVIDER_ID,
    modelSelection: MODEL_SELECTION,
    createdBy: "user",
    creationSource: "web",
    runtimeMode: "full-access",
    interactionMode: "default",
    branch: null,
    worktreePath: null,
    activeProviderThreadId: null,
    lineage: { parentThreadId: null, relationshipToParent: null, rootThreadId: id },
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
}

function withCustodyEnv<A, E, R>(custodyPath: string | undefined, effect: Effect.Effect<A, E, R>) {
  return effect.pipe(
    Effect.provideService(HostProcess.Platform, "linux"),
    Effect.provideService(
      HostProcess.Environment,
      custodyPath === undefined ? {} : { T3CODE_SUPERVISOR_CUSTODY_PATH: custodyPath },
    ),
  );
}

const layerFs = Layer.merge(NodeFileSystem.layer, NodePath.layer);
const layerMemoryWithFs = Layer.merge(SqlitePersistence.layerMemory, layerFs);

const makeTempCustodyPath = Effect.gen(function* () {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const dir = yield* fs.makeTempDirectoryScoped({ prefix: "t3-supervisor-custody-test-" });
  const custodyPath = path.join(dir, "supervisor-custody.json");
  yield* Effect.addFinalizer(() => fs.chmod(custodyPath, 0o600).pipe(Effect.ignore));
  return custodyPath;
});

const seedProjectionThread = (
  sql: SqlClient.SqlClient,
  input: {
    readonly threadId: ThreadId;
    readonly title: string;
    readonly archivedAt: string | null;
    readonly deletedAt?: string | null;
    readonly createdAt: string;
  },
) =>
  sql`
    INSERT INTO orchestration_v2_projection_threads (
      thread_id,
      project_id,
      title,
      default_provider,
      runtime_mode,
      interaction_mode,
      active_provider_thread_id,
      created_at,
      updated_at,
      archived_at,
      deleted_at,
      payload_json
    )
    VALUES (
      ${input.threadId},
      ${PROJECT_ID},
      ${input.title},
      ${PROVIDER_ID},
      'full-access',
      'default',
      NULL,
      ${input.createdAt},
      ${input.createdAt},
      ${input.archivedAt},
      ${input.deletedAt ?? null},
      ${JSON.stringify({ id: input.threadId, projectId: PROJECT_ID, title: input.title })}
    )
  `;

describe("SupervisorColdCandidate custody scoping", () => {
  it.effect("never reads custody disk file for unrelated threads across all fault classes", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const sql = yield* SqlClient.SqlClient;
        const now = yield* DateTime.now;
        const custodyPath = yield* makeTempCustodyPath;

        yield* seedProjectionThread(sql, {
          threadId: ACTIVE_SUPERVISOR,
          title: "Standing Supervisor",
          archivedAt: null,
          createdAt: "2026-12-01T16:26:00.000Z",
        });
        yield* seedProjectionThread(sql, {
          threadId: RETIRED_SUPERVISOR,
          title: "Retired Supervisor",
          archivedAt: "2026-12-01T16:30:00.000Z",
          createdAt: "2026-12-01T10:00:00.000Z",
        });
        yield* withCustodyEnv(custodyPath, reconcileSupervisorCustodyEnrollment(sql));

        const faultScenarios: ReadonlyArray<{
          readonly name: string;
          readonly reader: () => Effect.Effect<string, PlatformError.PlatformError>;
        }> = [
          { name: "PR #433 flat seatd JSON", reader: () => Effect.succeed(PR433_SEATD_JSON) },
          { name: "truncated JSON", reader: () => Effect.succeed(TRUNCATED_JSON) },
          {
            name: "missing file",
            reader: () =>
              Effect.fail(
                PlatformError.systemError({
                  _tag: "NotFound",
                  module: "FileSystem",
                  method: "readFileString",
                  description: "ENOENT",
                }),
              ),
          },
          {
            name: "EIO / permission denied",
            reader: () =>
              Effect.fail(
                PlatformError.systemError({
                  _tag: "PermissionDenied",
                  module: "FileSystem",
                  method: "readFileString",
                  description: "EACCES",
                }),
              ),
          },
          {
            name: "stage mismatch",
            reader: () =>
              Effect.succeed(
                makeValidCustody({
                  stage: {
                    generation: 99,
                    old: ACTIVE_SUPERVISOR,
                    transitionId: "tx-mismatch",
                    phase: "fenced",
                  },
                }),
              ),
          },
          {
            name: "valid fenced stage",
            reader: () =>
              Effect.succeed(
                makeValidCustody({
                  stage: {
                    generation: 4,
                    old: ACTIVE_SUPERVISOR,
                    transitionId: "tx-fenced",
                    phase: "fenced",
                  },
                }),
              ),
          },
        ];

        for (const scenario of faultScenarios) {
          let readCalls = 0;
          const instrumentedReader = () => {
            readCalls += 1;
            return scenario.reader();
          };

          yield* withCustodyEnv(
            custodyPath,
            guardSupervisorStarts(
              sql,
              [makeRunCreatedEvent(ENGINEER_THREAD, now)],
              [
                makeStartEffect(BOOKKEEPER_THREAD, "provider-turn.start"),
                makeStartEffect(DATA_THREAD, "provider-turn.restart"),
              ],
              undefined,
              ENGINEER_THREAD,
              { readFileString: instrumentedReader },
            ),
          );

          assert.strictEqual(
            readCalls,
            0,
            `expected 0 custody disk reads for unrelated threads under ${scenario.name}`,
          );
        }
      }),
    ).pipe(Effect.provide(layerMemoryWithFs)),
  );

  it.effect(
    "fails closed with structured error log for Supervisor-scoped and mixed-target batches without corrupting durable membership",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const sql = yield* SqlClient.SqlClient;
          const fs = yield* FileSystem.FileSystem;
          const now = yield* DateTime.now;
          const custodyPath = yield* makeTempCustodyPath;

          const loggedErrors: Array<unknown> = [];
          const captureLogger = Logger.make((opts) => {
            if (opts.logLevel === "Error") {
              loggedErrors.push(opts.message);
            }
          });

          // Establish durable Gen 4 state first from a valid custody file.
          yield* fs.writeFileString(custodyPath, makeValidCustody());
          yield* withCustodyEnv(custodyPath, reconcileSupervisorCustodyEnrollment(sql));

          const beforeStatus = yield* withCustodyEnv(custodyPath, readSupervisorCustodyStatus(sql));
          assert.deepStrictEqual(beforeStatus, {
            status: "ok",
            generation: 4,
            enrolledCount: 2,
          });

          const corruptPayloads: ReadonlyArray<{
            readonly name: string;
            readonly setup: Effect.Effect<void, PlatformError.PlatformError>;
          }> = [
            {
              name: "PR #433 flat seatd JSON",
              setup: fs
                .chmod(custodyPath, 0o600)
                .pipe(Effect.andThen(fs.writeFileString(custodyPath, PR433_SEATD_JSON))),
            },
            {
              name: "truncated JSON",
              setup: fs
                .chmod(custodyPath, 0o600)
                .pipe(Effect.andThen(fs.writeFileString(custodyPath, TRUNCATED_JSON))),
            },
            {
              name: "stage mismatch",
              setup: fs.chmod(custodyPath, 0o600).pipe(
                Effect.andThen(
                  fs.writeFileString(
                    custodyPath,
                    makeValidCustody({
                      stage: {
                        generation: 3,
                        old: ACTIVE_SUPERVISOR,
                        transitionId: "tx-bad-gen",
                        phase: "fenced",
                      },
                    }),
                  ),
                ),
              ),
            },
            {
              name: "untrusted non-supervisor ID injection",
              setup: fs.chmod(custodyPath, 0o600).pipe(
                Effect.andThen(
                  fs.writeFileString(
                    custodyPath,
                    makeValidCustody({
                      retiredThreadIds: [RETIRED_SUPERVISOR, ENGINEER_THREAD],
                    }),
                  ),
                ),
              ),
            },
            {
              name: "chmod 000 unreadable file",
              setup: fs
                .chmod(custodyPath, 0o600)
                .pipe(
                  Effect.andThen(fs.writeFileString(custodyPath, makeValidCustody())),
                  Effect.andThen(fs.chmod(custodyPath, 0o000)),
                ),
            },
          ];

          for (const fault of corruptPayloads) {
            yield* fault.setup;
            loggedErrors.length = 0;

            // Unrelated Engineer start MUST succeed even under this fault.
            yield* withCustodyEnv(
              custodyPath,
              guardSupervisorStarts(
                sql,
                [makeRunCreatedEvent(ENGINEER_THREAD, now)],
                [makeStartEffect(ENGINEER_THREAD)],
              ),
            );

            // Mixed batch [ENGINEER_THREAD, ACTIVE_SUPERVISOR] MUST fail closed with structured log.
            const mixedFailure = yield* withCustodyEnv(
              custodyPath,
              guardSupervisorStarts(
                sql,
                [
                  makeRunCreatedEvent(ENGINEER_THREAD, now),
                  makeRunCreatedEvent(ACTIVE_SUPERVISOR, now),
                ],
                [],
              ),
            ).pipe(Effect.provide(Logger.layer([captureLogger])), Effect.flip);

            assert.instanceOf(mixedFailure, SupervisorStartFencedError);
            assert.isTrue(
              (mixedFailure.reason ?? "").length > 0,
              `expected diagnostic reason for ${fault.name}`,
            );
            assert.isAbove(
              loggedErrors.length,
              0,
              `expected structured Effect.logError for ${fault.name}`,
            );

            // Status MUST report corrupt while preserving durable generation & enrolledCount.
            const status = yield* withCustodyEnv(custodyPath, readSupervisorCustodyStatus(sql));
            assert.deepStrictEqual(
              status,
              { status: "corrupt", generation: 4, enrolledCount: 2 },
              `unexpected status for ${fault.name}`,
            );
          }

          // Verify ENGINEER_THREAD was never enrolled from untrusted input.
          const enrolledRows = yield* sql<{ readonly thread_id: string }>`
            SELECT thread_id FROM orchestration_v2_supervisor_custody_members ORDER BY thread_id
          `;
          assert.deepStrictEqual(
            enrolledRows.map((row) => row.thread_id),
            [ACTIVE_SUPERVISOR, RETIRED_SUPERVISOR],
          );
        }),
      ).pipe(Effect.provide(layerMemoryWithFs)),
  );

  it.effect(
    "reconciles initial projection membership, denies retired holders permanently, enforces monotonic transitions, and supports legitimate aborts",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const sql = yield* SqlClient.SqlClient;
          const fs = yield* FileSystem.FileSystem;
          const now = yield* DateTime.now;
          const custodyPath = yield* makeTempCustodyPath;

          // Status before tables exist must be read-only and NOT create tables.
          const preStatus = yield* withCustodyEnv(custodyPath, readSupervisorCustodyStatus(sql));
          assert.deepStrictEqual(preStatus, {
            status: "absent",
            generation: null,
            enrolledCount: 0,
          });
          const tablesBefore = yield* sql<{ readonly name: string }>`
            SELECT name FROM sqlite_master WHERE type = 'table' AND name LIKE 'orchestration_v2_supervisor_custody_%'
          `;
          assert.strictEqual(tablesBefore.length, 0);

          // Seed projection threads matching live state (active Gen 4 + retired Gen 3 + Engineer).
          yield* seedProjectionThread(sql, {
            threadId: ACTIVE_SUPERVISOR,
            title: "Standing Supervisor | Gen 4",
            archivedAt: null,
            createdAt: "2026-12-01T16:26:00.000Z",
          });
          yield* seedProjectionThread(sql, {
            threadId: RETIRED_SUPERVISOR,
            title: "Standing Supervisor | Gen 3",
            archivedAt: "2026-12-01T16:30:00.000Z",
            createdAt: "2026-12-01T10:00:00.000Z",
          });
          yield* seedProjectionThread(sql, {
            threadId: ENGINEER_THREAD,
            title: "Engineer",
            archivedAt: null,
            createdAt: "2026-12-01T12:00:00.000Z",
          });

          // Reconcile while external custody file is absent (matches live production state).
          yield* withCustodyEnv(custodyPath, reconcileSupervisorCustodyEnrollment(sql));
          assert.deepStrictEqual(
            yield* withCustodyEnv(custodyPath, readSupervisorCustodyStatus(sql)),
            { status: "absent", generation: null, enrolledCount: 2 },
          );

          // Active holder succeeds when file is absent and no durable fence is active.
          yield* withCustodyEnv(
            custodyPath,
            guardSupervisorStarts(sql, [makeRunCreatedEvent(ACTIVE_SUPERVISOR, now)], []),
          );

          // Retired predecessor MUST fail closed even when custody file is absent.
          const retiredAbsentErr = yield* withCustodyEnv(
            custodyPath,
            guardSupervisorStarts(sql, [makeRunCreatedEvent(RETIRED_SUPERVISOR, now)], []),
          ).pipe(Effect.flip);
          assert.instanceOf(retiredAbsentErr, SupervisorStartFencedError);

          // Cold candidate MUST fail closed when custody file is absent.
          const candidateAbsentErr = yield* withCustodyEnv(
            custodyPath,
            guardSupervisorStarts(sql, [makeRunCreatedEvent(CANDIDATE_SUPERVISOR, now)], []),
          ).pipe(Effect.flip);
          assert.instanceOf(candidateAbsentErr, SupervisorStartFencedError);

          // Attempting to resurrect retired predecessor as holder via external file MUST fail closed.
          yield* fs.writeFileString(
            custodyPath,
            makeValidCustody({
              holder: {
                threadId: RETIRED_SUPERVISOR,
                provider: PROVIDER_ID,
                model: MODEL_SELECTION.model,
                options: MODEL_SELECTION.options,
              },
              previousThreadId: undefined,
              retiredThreadIds: [],
            }),
          );
          const resurrectErr = yield* withCustodyEnv(
            custodyPath,
            guardSupervisorStarts(sql, [makeRunCreatedEvent(RETIRED_SUPERVISOR, now)], []),
          ).pipe(Effect.flip);
          assert.instanceOf(resurrectErr, SupervisorStartFencedError);

          // Valid Gen 4 fenced stage -> verifySupervisorStartFence commits durable fence,
          // blocks ACTIVE_SUPERVISOR, and stays fenced even if external file disappears.
          yield* fs.writeFileString(
            custodyPath,
            makeValidCustody({
              stage: {
                generation: 4,
                old: ACTIVE_SUPERVISOR,
                transitionId: "tx-gen4-to-5",
                phase: "fenced",
                candidate: { threadId: CANDIDATE_SUPERVISOR },
              },
            }),
          );
          yield* withCustodyEnv(
            custodyPath,
            verifySupervisorStartFence(sql, ACTIVE_SUPERVISOR, {
              generation: 4,
              transitionId: "tx-gen4-to-5",
            }),
          );
          const fencedErr = yield* withCustodyEnv(
            custodyPath,
            guardSupervisorStarts(sql, [makeRunCreatedEvent(ACTIVE_SUPERVISOR, now)], []),
          ).pipe(Effect.flip);
          assert.instanceOf(fencedErr, SupervisorStartFencedError);

          // Removing custody file while fenced MUST keep ACTIVE_SUPERVISOR fenced!
          yield* fs.remove(custodyPath);
          const absentWhileFencedErr = yield* withCustodyEnv(
            custodyPath,
            guardSupervisorStarts(sql, [makeRunCreatedEvent(ACTIVE_SUPERVISOR, now)], []),
          ).pipe(Effect.flip);
          assert.instanceOf(absentWhileFencedErr, SupervisorStartFencedError);

          // Stage phase regression (fenced -> candidate on same transitionId) MUST fail closed.
          yield* fs.writeFileString(
            custodyPath,
            makeValidCustody({
              stage: {
                generation: 4,
                old: ACTIVE_SUPERVISOR,
                transitionId: "tx-gen4-to-5",
                phase: "candidate",
              },
            }),
          );
          const regressionErr = yield* withCustodyEnv(
            custodyPath,
            guardSupervisorStarts(sql, [makeRunCreatedEvent(ACTIVE_SUPERVISOR, now)], []),
          ).pipe(Effect.flip);
          assert.instanceOf(regressionErr, SupervisorStartFencedError);

          // Generation regression (4 -> 3) MUST fail closed.
          yield* fs.writeFileString(custodyPath, makeValidCustody({ generation: 3 }));
          const genRegressErr = yield* withCustodyEnv(
            custodyPath,
            guardSupervisorStarts(sql, [makeRunCreatedEvent(ACTIVE_SUPERVISOR, now)], []),
          ).pipe(Effect.flip);
          assert.instanceOf(genRegressErr, SupervisorStartFencedError);

          // Legitimate abort clears stage with matching lastAbort + pendingDiscard and retires candidate.
          yield* fs.writeFileString(
            custodyPath,
            makeValidCustody({
              lastAbort: {
                transitionId: "tx-gen4-to-5",
                reason: "smoke-timeout",
                abortedAt: "2026-12-01T17:00:00.000Z",
              },
              pendingDiscard: {
                transitionId: "tx-gen4-to-5",
                candidate: { threadId: CANDIDATE_SUPERVISOR },
              },
            }),
          );
          yield* withCustodyEnv(
            custodyPath,
            guardSupervisorStarts(sql, [makeRunCreatedEvent(ACTIVE_SUPERVISOR, now)], []),
          );

          // Discarded candidate is now durably retired and cannot start.
          const discardedCandidateErr = yield* withCustodyEnv(
            custodyPath,
            guardSupervisorStarts(sql, [makeRunCreatedEvent(CANDIDATE_SUPERVISOR, now)], []),
          ).pipe(Effect.flip);
          assert.instanceOf(discardedCandidateErr, SupervisorStartFencedError);
        }),
      ).pipe(Effect.provide(layerMemoryWithFs)),
  );

  it.effect(
    "preserves permitsColdCandidateCreate, single-use bootstrap seed, idempotent command replay, and non-Supervisor EventSink commits under fault",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const sql = yield* SqlClient.SqlClient;
          const fs = yield* FileSystem.FileSystem;
          const eventSink = yield* EventSink.EventSinkV2;
          const now = yield* DateTime.now;
          const custodyPath = yield* makeTempCustodyPath;

          const transitionId = "tx-gen5-commit";
          const briefing = "Gen 5 cold handover briefing";
          const committedCandidateJson = JSON.stringify({
            generation: 5,
            committedTransitionId: transitionId,
            previousThreadId: ACTIVE_SUPERVISOR,
            pendingArchive: ACTIVE_SUPERVISOR,
            inventoryDigest: "sha256:inv-gen5",
            pendingBootstrap: {
              transitionId,
              inventoryDigest: "sha256:inv-gen5",
              briefing,
              createTitle: "Supervisor",
            },
            holder: {
              threadId: CANDIDATE_SUPERVISOR,
              preparation: "cold",
              projectId: PROJECT_ID,
              provider: PROVIDER_ID,
              model: MODEL_SELECTION.model,
              options: MODEL_SELECTION.options,
            },
          });
          yield* fs.writeFileString(custodyPath, committedCandidateJson);

          const candidateThread = makeAppThread(CANDIDATE_SUPERVISOR, now, {
            title: "Supervisor",
          });
          const createCmdId = CommandId.make(`supervisor-bootstrap-create:${transitionId}`);

          // Wrong commandId is denied by permitsColdCandidateCreate.
          const wrongCreate = yield* withCustodyEnv(
            custodyPath,
            permitsColdCandidateCreate(sql, candidateThread, "wrong-command-id"),
          );
          assert.isFalse(wrongCreate);

          // Exact create command is admitted through EventSinkV2.
          yield* withCustodyEnv(
            custodyPath,
            eventSink.commitCommand({
              commandId: createCmdId,
              commandType: "thread.create",
              threadId: CANDIDATE_SUPERVISOR,
              acceptedAt: now,
              events: [
                {
                  id: nextEventId("evt:create:candidate"),
                  threadId: CANDIDATE_SUPERVISOR,
                  occurredAt: now,
                  type: "thread.created",
                  payload: candidateThread,
                },
              ],
              effects: [],
            }),
          );

          // Non-seed message.dispatch on pendingBootstrap candidate MUST fail closed.
          const nonSeedErr = yield* withCustodyEnv(
            custodyPath,
            eventSink.commitCommand({
              commandId: CommandId.make("cmd:normal-start-blocked"),
              commandType: "message.dispatch",
              threadId: CANDIDATE_SUPERVISOR,
              acceptedAt: now,
              events: [
                makeRunCreatedEvent(CANDIDATE_SUPERVISOR, now, {
                  eventId: nextEventId("evt:run:blocked"),
                  runId: RunId.make("run:blocked"),
                  userMessageId: MessageId.make("msg:blocked"),
                }),
              ],
              effects: [],
            }),
          ).pipe(Effect.flip);
          assert.strictEqual(nonSeedErr._tag, "EventSinkWriteError");
          assert.instanceOf(nonSeedErr.cause, SupervisorStartFencedError);

          // Single-use bootstrap seed command MUST succeed.
          const seedId = `supervisor-bootstrap-seed:${transitionId}`;
          const seedRunId = RunId.make("run:seed");
          const seedMessageEvent: OrchestrationV2DomainEvent = {
            id: nextEventId("evt:msg:seed"),
            threadId: CANDIDATE_SUPERVISOR,
            occurredAt: now,
            type: "message.updated",
            payload: {
              id: MessageId.make(seedId),
              threadId: CANDIDATE_SUPERVISOR,
              runId: seedRunId,
              nodeId: NodeId.make(`node:${seedRunId}`),
              role: "user",
              text: briefing,
              attachments: [],
              streaming: false,
              createdBy: "user",
              creationSource: "web",
              createdAt: now,
              updatedAt: now,
            },
          };
          const seedCommand = {
            commandId: CommandId.make(seedId),
            commandType: "message.dispatch" as const,
            threadId: CANDIDATE_SUPERVISOR,
            acceptedAt: now,
            events: [
              seedMessageEvent,
              makeRunCreatedEvent(CANDIDATE_SUPERVISOR, now, {
                eventId: nextEventId("evt:run:seed"),
                runId: seedRunId,
                userMessageId: MessageId.make(seedId),
              }),
            ],
            effects: [],
          };

          const firstSeedResult = yield* withCustodyEnv(
            custodyPath,
            eventSink.commitCommand(seedCommand),
          );
          assert.isTrue(firstSeedResult.committed);

          // Idempotent replay of the exact same commandId succeeds from receipt store.
          const replayResult = yield* withCustodyEnv(
            custodyPath,
            eventSink.commitCommand(seedCommand),
          );
          assert.isFalse(replayResult.committed);

          // Second distinct start while pendingBootstrap is un-cleared MUST fail closed (single-use).
          const secondBootstrapErr = yield* withCustodyEnv(
            custodyPath,
            guardSupervisorStarts(
              sql,
              [
                seedMessageEvent,
                makeRunCreatedEvent(CANDIDATE_SUPERVISOR, now, {
                  eventId: nextEventId("evt:run:seed-2"),
                  runId: RunId.make("run:seed-2"),
                  userMessageId: MessageId.make(seedId),
                  ordinal: 2,
                }),
              ],
              [],
              seedId,
            ),
          ).pipe(Effect.flip);
          assert.instanceOf(secondBootstrapErr, SupervisorStartFencedError);

          // Previous active holder (now pendingArchive) MUST be denied.
          const previousHolderErr = yield* withCustodyEnv(
            custodyPath,
            guardSupervisorStarts(sql, [makeRunCreatedEvent(ACTIVE_SUPERVISOR, now)], []),
          ).pipe(Effect.flip);
          assert.instanceOf(previousHolderErr, SupervisorStartFencedError);

          // Overwrite custody file with flat seatd JSON and prove an Engineer thread
          // creates and commits a run cleanly through EventSinkV2!
          yield* fs.writeFileString(custodyPath, PR433_SEATD_JSON);
          const engineerThread = makeAppThread(ENGINEER_THREAD, now, { title: "Engineer" });
          yield* withCustodyEnv(
            custodyPath,
            eventSink.commitCommand({
              commandId: CommandId.make("cmd:engineer-create-under-corrupt"),
              commandType: "thread.create",
              threadId: ENGINEER_THREAD,
              acceptedAt: now,
              events: [
                {
                  id: nextEventId("evt:create:engineer"),
                  threadId: ENGINEER_THREAD,
                  occurredAt: now,
                  type: "thread.created",
                  payload: engineerThread,
                },
              ],
              effects: [],
            }),
          );
          const engStart = yield* withCustodyEnv(
            custodyPath,
            eventSink.commitCommand({
              commandId: CommandId.make("cmd:engineer-start-under-corrupt"),
              commandType: "message.dispatch",
              threadId: ENGINEER_THREAD,
              acceptedAt: now,
              events: [
                makeRunCreatedEvent(ENGINEER_THREAD, now, {
                  eventId: nextEventId("evt:run:engineer"),
                  runId: RunId.make("run:engineer"),
                }),
              ],
              effects: [makeStartEffect(ENGINEER_THREAD)],
            }),
          );
          assert.isTrue(engStart.committed);

          // Status reports corrupt with durable Gen 5 and 2 enrolled threads, zero secret keys.
          const status = yield* withCustodyEnv(custodyPath, readSupervisorCustodyStatus(sql));
          assert.deepStrictEqual(status, {
            status: "corrupt",
            generation: 5,
            enrolledCount: 2,
          });
          assert.deepStrictEqual(Object.keys(status).sort(), [
            "enrolledCount",
            "generation",
            "status",
          ]);
        }),
      ).pipe(
        Effect.provide(
          (() => {
            const db = SqlitePersistence.layerMemory;
            const stores = Layer.merge(EventStore.layer, ProjectionStore.layer).pipe(
              Layer.provide(db),
            );
            const sink = EventSink.layer.pipe(Layer.provide(Layer.mergeAll(stores, db)));
            return Layer.mergeAll(db, stores, sink, layerFs);
          })(),
        ),
      ),
  );
  it.effect(
    "scopes durably enrolled non-prefixed Supervisor IDs fail-closed while leaving un-enrolled IDs disk-read-free",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const sql = yield* SqlClient.SqlClient;
          const fs = yield* FileSystem.FileSystem;
          const now = yield* DateTime.now;
          const custodyPath = yield* makeTempCustodyPath;

          const legacyEnrolledSupervisor = ThreadId.make("thread:legacy-enrolled-supervisor");
          yield* withCustodyEnv(custodyPath, reconcileSupervisorCustodyEnrollment(sql));
          yield* sql`
            INSERT INTO orchestration_v2_supervisor_custody_members (
              thread_id, role, generation, retired, source, updated_at
            )
            VALUES (
              ${legacyEnrolledSupervisor}, 'holder', 1, 0, 'verified-migration', '2026-12-01T00:00:00.000Z'
            )
          `;

          // Write flat seatd JSON to simulate schema mismatch corruption.
          yield* fs.writeFileString(custodyPath, PR433_SEATD_JSON);

          // Un-enrolled non-prefixed thread still incurs 0 disk reads and succeeds.
          let readCalls = 0;
          yield* withCustodyEnv(
            custodyPath,
            guardSupervisorStarts(
              sql,
              [makeRunCreatedEvent(BOOKKEEPER_THREAD, now)],
              [],
              undefined,
              undefined,
              {
                readFileString: () => {
                  readCalls += 1;
                  return Effect.succeed(PR433_SEATD_JSON);
                },
              },
            ),
          );
          assert.strictEqual(readCalls, 0);

          // Durably enrolled non-prefixed Supervisor ID MUST fail closed under corrupt custody.
          const err = yield* withCustodyEnv(
            custodyPath,
            guardSupervisorStarts(sql, [makeRunCreatedEvent(legacyEnrolledSupervisor, now)], []),
          ).pipe(Effect.flip);
          assert.instanceOf(err, SupervisorStartFencedError);
        }),
      ).pipe(Effect.provide(layerMemoryWithFs)),
  );

  it.effect(
    "preserves a verified same-generation hold against conflicting transitionIds across all update paths until matching abort or successor commit",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const sql = yield* SqlClient.SqlClient;
          const fs = yield* FileSystem.FileSystem;
          const now = yield* DateTime.now;
          const custodyPath = yield* makeTempCustodyPath;

          const holdStage = {
            generation: 4,
            old: ACTIVE_SUPERVISOR,
            transitionId: "tx-hold-1",
            phase: "fenced" as const,
            candidate: { threadId: CANDIDATE_SUPERVISOR },
          };
          yield* fs.writeFileString(custodyPath, makeValidCustody({ stage: holdStage }));
          yield* withCustodyEnv(
            custodyPath,
            sql.withTransaction(
              verifySupervisorStartFence(sql, ACTIVE_SUPERVISOR, {
                generation: 4,
                transitionId: holdStage.transitionId,
              }),
            ),
          );

          // Conflicting same-generation candidate stage with different transitionId and no abort.
          yield* fs.writeFileString(
            custodyPath,
            makeValidCustody({
              stage: {
                ...holdStage,
                transitionId: "tx-conflicting-candidate",
                phase: "candidate",
              },
            }),
          );
          const conflictGuardErr = yield* withCustodyEnv(
            custodyPath,
            sql.withTransaction(
              guardSupervisorStarts(sql, [makeRunCreatedEvent(ACTIVE_SUPERVISOR, now)], []),
            ),
          ).pipe(Effect.flip);
          assert.instanceOf(conflictGuardErr, SupervisorStartFencedError);

          // Startup reconciliation must also refuse the conflicting stage without clearing the hold.
          yield* withCustodyEnv(
            custodyPath,
            sql.withTransaction(reconcileSupervisorCustodyEnrollment(sql)),
          );

          // Explicit fence verification on a conflicting transitionId without abort must also fail.
          yield* fs.writeFileString(
            custodyPath,
            makeValidCustody({
              stage: {
                ...holdStage,
                transitionId: "tx-conflicting-fenced",
                phase: "fenced",
              },
            }),
          );
          const conflictVerifyErr = yield* withCustodyEnv(
            custodyPath,
            sql.withTransaction(
              verifySupervisorStartFence(sql, ACTIVE_SUPERVISOR, {
                generation: 4,
                transitionId: "tx-conflicting-fenced",
              }),
            ),
          ).pipe(Effect.flip);
          assert.instanceOf(conflictVerifyErr, SupervisorStartFencedError);

          // Status must report corrupt while keeping durable generation 4.
          assert.deepStrictEqual(
            yield* withCustodyEnv(custodyPath, readSupervisorCustodyStatus(sql)),
            { status: "corrupt", generation: 4, enrolledCount: 3 },
          );

          // Self-contradictory file where stage.transitionId equals lastAbort.transitionId is rejected.
          yield* fs.writeFileString(
            custodyPath,
            makeValidCustody({
              stage: { ...holdStage, phase: "candidate" },
              lastAbort: { transitionId: holdStage.transitionId },
            }),
          );
          const selfContradictoryErr = yield* withCustodyEnv(
            custodyPath,
            sql.withTransaction(
              guardSupervisorStarts(sql, [makeRunCreatedEvent(ACTIVE_SUPERVISOR, now)], []),
            ),
          ).pipe(Effect.flip);
          assert.instanceOf(selfContradictoryErr, SupervisorStartFencedError);

          // Cold create at the same generation without a matching abort cannot clear the recorded hold.
          const sameGenColdCommit = JSON.stringify({
            generation: 4,
            committedTransitionId: "tx-gen4-cold-replay",
            previousThreadId: RETIRED_SUPERVISOR,
            pendingArchive: RETIRED_SUPERVISOR,
            inventoryDigest: "sha256:inv-gen4",
            pendingBootstrap: {
              transitionId: "tx-gen4-cold-replay",
              inventoryDigest: "sha256:inv-gen4",
              createTitle: "Supervisor",
            },
            holder: {
              threadId: ACTIVE_SUPERVISOR,
              preparation: "cold",
              projectId: PROJECT_ID,
              provider: PROVIDER_ID,
              model: MODEL_SELECTION.model,
              options: MODEL_SELECTION.options,
            },
          });
          yield* fs.writeFileString(custodyPath, sameGenColdCommit);
          const sameGenCreateAllowed = yield* withCustodyEnv(
            custodyPath,
            permitsColdCandidateCreate(
              sql,
              makeAppThread(ACTIVE_SUPERVISOR, now, { title: "Supervisor" }),
              "supervisor-bootstrap-create:tx-gen4-cold-replay",
            ),
          );
          assert.isFalse(sameGenCreateAllowed);

          // Removing the file must still keep ACTIVE_SUPERVISOR durably fenced under tx-hold-1.
          yield* fs.remove(custodyPath);
          const absentAfterConflictErr = yield* withCustodyEnv(
            custodyPath,
            sql.withTransaction(
              guardSupervisorStarts(sql, [makeRunCreatedEvent(ACTIVE_SUPERVISOR, now)], []),
            ),
          ).pipe(Effect.flip);
          assert.instanceOf(absentAfterConflictErr, SupervisorStartFencedError);

          const stateAfterConflict = yield* sql<{
            readonly stage_phase: string | null;
            readonly stage_transition_id: string | null;
          }>`
            SELECT stage_phase, stage_transition_id
            FROM orchestration_v2_supervisor_custody_state
            WHERE singleton_id = 1
          `;
          assert.deepStrictEqual(stateAfterConflict, [
            { stage_phase: "fenced", stage_transition_id: "tx-hold-1" },
          ]);

          // A valid matching abort allows transitioning to a new same-generation transitionId.
          yield* fs.writeFileString(
            custodyPath,
            makeValidCustody({
              lastAbort: { transitionId: "tx-hold-1" },
              stage: {
                generation: 4,
                old: ACTIVE_SUPERVISOR,
                transitionId: "tx-hold-2",
                phase: "candidate",
                candidate: { threadId: CANDIDATE_SUPERVISOR },
              },
            }),
          );
          yield* withCustodyEnv(
            custodyPath,
            sql.withTransaction(
              guardSupervisorStarts(sql, [makeRunCreatedEvent(ACTIVE_SUPERVISOR, now)], []),
            ),
          );

          // Replaying the aborted transition tx-hold-1 must fail closed.
          yield* fs.writeFileString(custodyPath, makeValidCustody({ stage: holdStage }));
          const replayAbortedErr = yield* withCustodyEnv(
            custodyPath,
            sql.withTransaction(
              guardSupervisorStarts(sql, [makeRunCreatedEvent(ACTIVE_SUPERVISOR, now)], []),
            ),
          ).pipe(Effect.flip);
          assert.instanceOf(replayAbortedErr, SupervisorStartFencedError);

          // Fence tx-hold-2, then advance cleanly via a valid higher-generation successor commit.
          yield* fs.writeFileString(
            custodyPath,
            makeValidCustody({
              lastAbort: { transitionId: "tx-hold-1" },
              stage: {
                generation: 4,
                old: ACTIVE_SUPERVISOR,
                transitionId: "tx-hold-2",
                phase: "fenced",
                candidate: { threadId: CANDIDATE_SUPERVISOR },
              },
            }),
          );
          yield* withCustodyEnv(
            custodyPath,
            sql.withTransaction(
              verifySupervisorStartFence(sql, ACTIVE_SUPERVISOR, {
                generation: 4,
                transitionId: "tx-hold-2",
              }),
            ),
          );

          const successorCommit = JSON.stringify({
            generation: 5,
            committedTransitionId: "tx-hold-2",
            previousThreadId: ACTIVE_SUPERVISOR,
            pendingArchive: ACTIVE_SUPERVISOR,
            inventoryDigest: "sha256:inv-gen5",
            pendingBootstrap: {
              transitionId: "tx-hold-2",
              inventoryDigest: "sha256:inv-gen5",
              createTitle: "Supervisor",
            },
            holder: {
              threadId: CANDIDATE_SUPERVISOR,
              preparation: "cold",
              projectId: PROJECT_ID,
              provider: PROVIDER_ID,
              model: MODEL_SELECTION.model,
              options: MODEL_SELECTION.options,
            },
          });
          yield* fs.writeFileString(custodyPath, successorCommit);
          const successorAllowed = yield* withCustodyEnv(
            custodyPath,
            permitsColdCandidateCreate(
              sql,
              makeAppThread(CANDIDATE_SUPERVISOR, now, { title: "Supervisor" }),
              "supervisor-bootstrap-create:tx-hold-2",
            ),
          );
          assert.isTrue(successorAllowed);
        }),
      ).pipe(Effect.provide(layerMemoryWithFs)),
  );

  it.effect(
    "persists newly observed valid holds across EventSink denials and failed drain checks while never mutating on corrupt files",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const sql = yield* SqlClient.SqlClient;
          const fs = yield* FileSystem.FileSystem;
          const eventSink = yield* EventSink.EventSinkV2;
          const projectionStore = yield* ProjectionStore.ProjectionStoreV2;
          const now = yield* DateTime.now;
          const custodyPath = yield* makeTempCustodyPath;

          // Create active Supervisor thread and reconcile while custody file is absent.
          yield* eventSink.commitCommand({
            commandId: CommandId.make("cmd:create-active-for-hold-test"),
            commandType: "thread.create",
            threadId: ACTIVE_SUPERVISOR,
            acceptedAt: now,
            events: [
              {
                id: nextEventId("evt:create:active-hold"),
                threadId: ACTIVE_SUPERVISOR,
                occurredAt: now,
                type: "thread.created",
                payload: makeAppThread(ACTIVE_SUPERVISOR, now),
              },
            ],
            effects: [],
          });
          yield* withCustodyEnv(
            custodyPath,
            sql.withTransaction(reconcileSupervisorCustodyEnrollment(sql)),
          );

          const beforeCorrupt = yield* sql<{
            readonly custody_source: string;
            readonly stage_phase: string | null;
          }>`
            SELECT custody_source, stage_phase
            FROM orchestration_v2_supervisor_custody_state
            WHERE singleton_id = 1
          `;
          assert.deepStrictEqual(beforeCorrupt, [
            { custody_source: "projection-reconcile", stage_phase: null },
          ]);

          // Corrupt file denial MUST fail closed without mutating durable state.
          yield* fs.writeFileString(custodyPath, PR433_SEATD_JSON);
          const corruptAttempt = yield* withCustodyEnv(
            custodyPath,
            eventSink.commitCommand({
              commandId: CommandId.make("cmd:corrupt-denied-start"),
              commandType: "message.dispatch",
              threadId: ACTIVE_SUPERVISOR,
              acceptedAt: now,
              events: [makeRunCreatedEvent(ACTIVE_SUPERVISOR, now, { ordinal: 1 })],
              effects: [],
            }),
          ).pipe(Effect.flip);
          assert.instanceOf(corruptAttempt.cause, SupervisorStartFencedError);
          assert.deepStrictEqual(
            yield* sql<{
              readonly custody_source: string;
              readonly stage_phase: string | null;
            }>`
              SELECT custody_source, stage_phase
              FROM orchestration_v2_supervisor_custody_state
              WHERE singleton_id = 1
            `,
            beforeCorrupt,
          );

          // Install a newly observed valid fenced stage and attempt a start through EventSink.
          const fencedStage = {
            generation: 4,
            old: ACTIVE_SUPERVISOR,
            transitionId: "tx-first-denied-hold",
            phase: "fenced" as const,
            candidate: { threadId: CANDIDATE_SUPERVISOR },
          };
          yield* fs.writeFileString(custodyPath, makeValidCustody({ stage: fencedStage }));
          const deniedCommand = {
            commandId: CommandId.make("cmd:denied-start-missing-file-retry"),
            commandType: "message.dispatch" as const,
            threadId: ACTIVE_SUPERVISOR,
            acceptedAt: now,
            events: [makeRunCreatedEvent(ACTIVE_SUPERVISOR, now, { ordinal: 1 })],
            effects: [],
          };
          const firstDenial = yield* withCustodyEnv(
            custodyPath,
            eventSink.commitCommand(deniedCommand),
          ).pipe(Effect.flip);
          assert.instanceOf(firstDenial.cause, SupervisorStartFencedError);

          // Remove the custody file: retrying the exact same commandId AND writeWithEffects MUST stay fenced!
          yield* fs.remove(custodyPath);
          const retryAfterUnlink = yield* withCustodyEnv(
            custodyPath,
            eventSink.commitCommand(deniedCommand),
          ).pipe(Effect.flip);
          assert.instanceOf(retryAfterUnlink.cause, SupervisorStartFencedError);

          const writeWithEffectsAfterUnlink = yield* withCustodyEnv(
            custodyPath,
            eventSink.writeWithEffects({
              events: [makeRunCreatedEvent(ACTIVE_SUPERVISOR, now, { ordinal: 2 })],
              effects: [],
            }),
          ).pipe(Effect.flip);
          assert.instanceOf(writeWithEffectsAfterUnlink.cause, SupervisorStartFencedError);

          // After a valid matching abort, retrying the original commandId commits cleanly (proving rollback of receipt).
          yield* fs.writeFileString(
            custodyPath,
            makeValidCustody({
              lastAbort: { transitionId: fencedStage.transitionId },
              pendingDiscard: {
                transitionId: fencedStage.transitionId,
                candidate: { threadId: CANDIDATE_SUPERVISOR },
              },
            }),
          );
          const committedAfterAbort = yield* withCustodyEnv(
            custodyPath,
            eventSink.commitCommand(deniedCommand),
          );
          assert.isTrue(committedAfterAbort.committed);

          // Now ACTIVE_SUPERVISOR has an unsettled run (completedAt === null).
          // Verify explicit fence check + failed unsettled-work drain check (ws.ts flow) persists the new hold!
          const drainFenceStage = {
            generation: 4,
            old: ACTIVE_SUPERVISOR,
            transitionId: "tx-drain-check-hold",
            phase: "fenced" as const,
            candidate: { threadId: CANDIDATE_SUPERVISOR },
          };
          yield* fs.writeFileString(
            custodyPath,
            makeValidCustody({
              lastAbort: { transitionId: fencedStage.transitionId },
              stage: drainFenceStage,
            }),
          );

          const drainCheckError = yield* withCustodyEnv(
            custodyPath,
            Effect.gen(function* () {
              const hasUnsettledWork = yield* sql.withTransaction(
                Effect.gen(function* () {
                  yield* verifySupervisorStartFence(sql, ACTIVE_SUPERVISOR, {
                    generation: 4,
                    transitionId: drainFenceStage.transitionId,
                  });
                  const records = yield* projectionStore.getThreadRecords(ACTIVE_SUPERVISOR, [
                    "runs",
                    "runtimeRequests",
                  ]);
                  return (
                    records.runs.some((run) => run.completedAt === null) ||
                    records.runtimeRequests.some((request) => request.status === "pending")
                  );
                }),
              );
              if (hasUnsettledWork) {
                return yield* Effect.fail("The fenced Supervisor still has unsettled work.");
              }
            }),
          ).pipe(Effect.flip);
          assert.strictEqual(drainCheckError, "The fenced Supervisor still has unsettled work.");

          // Remove the custody file after the failed drain check: durable fence MUST still block starts!
          yield* fs.remove(custodyPath);
          const startAfterDrainUnlink = yield* withCustodyEnv(
            custodyPath,
            eventSink.commitCommand({
              commandId: CommandId.make("cmd:after-drain-check-unlink"),
              commandType: "message.dispatch",
              threadId: ACTIVE_SUPERVISOR,
              acceptedAt: now,
              events: [makeRunCreatedEvent(ACTIVE_SUPERVISOR, now, { ordinal: 2 })],
              effects: [],
            }),
          ).pipe(Effect.flip);
          assert.instanceOf(startAfterDrainUnlink.cause, SupervisorStartFencedError);
        }),
      ).pipe(
        Effect.provide(
          (() => {
            const db = SqlitePersistence.layerMemory;
            const stores = Layer.merge(EventStore.layer, ProjectionStore.layer).pipe(
              Layer.provide(db),
            );
            const sink = EventSink.layer.pipe(Layer.provide(Layer.mergeAll(stores, db)));
            return Layer.mergeAll(db, stores, sink, layerFs);
          })(),
        ),
      ),
  );

  it.effect(
    "uses exact case-sensitive prefixes at absent and corrupt startup and cleans up erroneous projection enrollments without touching verified records",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const sql = yield* SqlClient.SqlClient;
          const fs = yield* FileSystem.FileSystem;
          const now = yield* DateTime.now;
          const custodyPath = yield* makeTempCustodyPath;

          const mixedCaseSupervisor = ThreadId.make("Supervisor:ordinary");
          const mixedCaseCandidate = ThreadId.make("SUPERVISOR-CANDIDATE:ordinary");
          const legacyFileRetired = ThreadId.make("legacy:custody-file-retired");
          const legacyMigrationHolder = ThreadId.make("thread:verified-migration-supervisor");

          for (const thread of [
            { id: ACTIVE_SUPERVISOR, archivedAt: null },
            { id: RETIRED_SUPERVISOR, archivedAt: "2026-12-01T16:30:00.000Z" },
            { id: mixedCaseSupervisor, archivedAt: null },
            { id: mixedCaseCandidate, archivedAt: null },
            { id: ENGINEER_THREAD, archivedAt: null },
          ]) {
            yield* seedProjectionThread(sql, {
              threadId: thread.id,
              title: "Supervisor",
              archivedAt: thread.archivedAt,
              createdAt: "2026-12-01T12:00:00.000Z",
            });
          }

          // First initialize tables, then simulate pre-existing erroneous projection-reconcile rows
          // alongside legitimate file-backed and verified-migration non-prefixed rows.
          yield* withCustodyEnv(
            custodyPath,
            sql.withTransaction(reconcileSupervisorCustodyEnrollment(sql)),
          );
          yield* sql`
            INSERT OR REPLACE INTO orchestration_v2_supervisor_custody_members (
              thread_id, role, generation, retired, source, updated_at
            )
            VALUES
              (${mixedCaseSupervisor}, 'holder', 0, 0, 'projection-reconcile', '2026-12-01T00:00:00.000Z'),
              (${mixedCaseCandidate}, 'staged', 0, 0, 'projection-reconcile', '2026-12-01T00:00:00.000Z'),
              (${legacyFileRetired}, 'retired', 2, 1, 'custody-file', '2026-12-01T00:00:00.000Z'),
              (${legacyMigrationHolder}, 'holder', 1, 0, 'verified-migration', '2026-12-01T00:00:00.000Z')
          `;
          yield* sql`
            UPDATE orchestration_v2_supervisor_custody_state
            SET holder_thread_id = ${mixedCaseSupervisor}, custody_source = 'projection-reconcile'
            WHERE singleton_id = 1
          `;

          // Absent startup MUST clean up erroneous projection-reconcile rows, keep verified non-prefixed rows,
          // and seed the genuine sole active holder.
          yield* withCustodyEnv(
            custodyPath,
            sql.withTransaction(reconcileSupervisorCustodyEnrollment(sql)),
          );

          const expectedMembers = [
            ACTIVE_SUPERVISOR,
            RETIRED_SUPERVISOR,
            legacyFileRetired,
            legacyMigrationHolder,
          ].sort();
          const afterAbsentMembers = yield* sql<{ readonly thread_id: string }>`
            SELECT thread_id FROM orchestration_v2_supervisor_custody_members ORDER BY thread_id
          `;
          assert.deepStrictEqual(
            afterAbsentMembers.map((row) => row.thread_id),
            expectedMembers,
          );
          const afterAbsentState = yield* sql<{ readonly holder_thread_id: string }>`
            SELECT holder_thread_id FROM orchestration_v2_supervisor_custody_state WHERE singleton_id = 1
          `;
          assert.deepStrictEqual(afterAbsentState, [{ holder_thread_id: ACTIVE_SUPERVISOR }]);

          // Re-introduce erroneous projection-reconcile rows and run startup under a CORRUPT custody file.
          yield* sql`
            INSERT OR REPLACE INTO orchestration_v2_supervisor_custody_members (
              thread_id, role, generation, retired, source, updated_at
            )
            VALUES
              (${mixedCaseSupervisor}, 'holder', 0, 0, 'projection-reconcile', '2026-12-01T00:00:00.000Z'),
              (${mixedCaseCandidate}, 'staged', 0, 0, 'projection-reconcile', '2026-12-01T00:00:00.000Z')
          `;
          yield* fs.writeFileString(custodyPath, PR433_SEATD_JSON);
          yield* withCustodyEnv(
            custodyPath,
            sql.withTransaction(reconcileSupervisorCustodyEnrollment(sql)),
          );

          const afterCorruptMembers = yield* sql<{ readonly thread_id: string }>`
            SELECT thread_id FROM orchestration_v2_supervisor_custody_members ORDER BY thread_id
          `;
          assert.deepStrictEqual(
            afterCorruptMembers.map((row) => row.thread_id),
            expectedMembers,
          );

          // Mixed-case ordinary threads MUST incur 0 custody disk reads and succeed under corrupt custody.
          let reads = 0;
          yield* withCustodyEnv(
            custodyPath,
            sql.withTransaction(
              guardSupervisorStarts(
                sql,
                [
                  makeRunCreatedEvent(mixedCaseSupervisor, now),
                  makeRunCreatedEvent(mixedCaseCandidate, now),
                ],
                [],
                undefined,
                undefined,
                {
                  readFileString: (file) => {
                    reads += 1;
                    return fs.readFileString(file);
                  },
                },
              ),
            ),
          );
          assert.strictEqual(reads, 0);

          // Legitimate enrolled non-prefixed threads and exact-prefix Supervisor threads MUST still fail closed.
          for (const scopedId of [ACTIVE_SUPERVISOR, legacyFileRetired, legacyMigrationHolder]) {
            const err = yield* withCustodyEnv(
              custodyPath,
              sql.withTransaction(
                guardSupervisorStarts(sql, [makeRunCreatedEvent(scopedId, now)], []),
              ),
            ).pipe(Effect.flip);
            assert.instanceOf(err, SupervisorStartFencedError);
          }
        }),
      ).pipe(Effect.provide(layerMemoryWithFs)),
  );
  it.effect(
    "rejects higher-generation files that clear active holds or pending bootstrap without matching abort or verified successor commit",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const sql = yield* SqlClient.SqlClient;
          const fs = yield* FileSystem.FileSystem;
          const now = yield* DateTime.now;
          const custodyPath = yield* makeTempCustodyPath;

          const activeFence = {
            generation: 4,
            old: ACTIVE_SUPERVISOR,
            transitionId: "tx-gen4-hold-higher",
            phase: "fenced" as const,
            candidate: { threadId: CANDIDATE_SUPERVISOR },
          };
          yield* fs.writeFileString(custodyPath, makeValidCustody({ stage: activeFence }));
          yield* withCustodyEnv(
            custodyPath,
            sql.withTransaction(
              verifySupervisorStartFence(sql, ACTIVE_SUPERVISOR, {
                generation: 4,
                transitionId: activeFence.transitionId,
              }),
            ),
          );

          // Higher generation returning the same holder with no matching abort or successor commit MUST fail closed.
          yield* fs.writeFileString(custodyPath, makeValidCustody({ generation: 5 }));
          assert.strictEqual(
            (yield* withCustodyEnv(custodyPath, readSupervisorCustodyStatus(sql))).status,
            "corrupt",
          );
          const sameHolderHigherErr = yield* withCustodyEnv(
            custodyPath,
            sql.withTransaction(
              guardSupervisorStarts(sql, [makeRunCreatedEvent(ACTIVE_SUPERVISOR, now)], []),
            ),
          ).pipe(Effect.flip);
          assert.instanceOf(sameHolderHigherErr, SupervisorStartFencedError);

          // Startup reconciliation MUST also reject the higher-generation hold clear and preserve the Gen 4 fence.
          yield* withCustodyEnv(
            custodyPath,
            sql.withTransaction(reconcileSupervisorCustodyEnrollment(sql)),
          );
          const stateAfterReconcile = yield* sql<{
            readonly generation: number;
            readonly stage_phase: string | null;
            readonly stage_transition_id: string | null;
          }>`
            SELECT generation, stage_phase, stage_transition_id
            FROM orchestration_v2_supervisor_custody_state
            WHERE singleton_id = 1
          `;
          assert.deepStrictEqual(stateAfterReconcile, [
            { generation: 4, stage_phase: "fenced", stage_transition_id: activeFence.transitionId },
          ]);

          // Higher-generation successor with wrong candidate or wrong transitionId MUST also be rejected.
          const wrongCandidate = ThreadId.make("supervisor-candidate:gen5-wrong-candidate");
          yield* fs.writeFileString(
            custodyPath,
            makeValidCustody({
              generation: 5,
              holder: {
                threadId: wrongCandidate,
                provider: PROVIDER_ID,
                model: MODEL_SELECTION.model,
                options: MODEL_SELECTION.options,
              },
              previousThreadId: ACTIVE_SUPERVISOR,
              pendingArchive: ACTIVE_SUPERVISOR,
              committedTransitionId: activeFence.transitionId,
            }),
          );
          assert.strictEqual(
            (yield* withCustodyEnv(custodyPath, readSupervisorCustodyStatus(sql))).status,
            "corrupt",
          );

          yield* fs.writeFileString(
            custodyPath,
            makeValidCustody({
              generation: 5,
              holder: {
                threadId: CANDIDATE_SUPERVISOR,
                provider: PROVIDER_ID,
                model: MODEL_SELECTION.model,
                options: MODEL_SELECTION.options,
              },
              previousThreadId: ACTIVE_SUPERVISOR,
              pendingArchive: ACTIVE_SUPERVISOR,
              committedTransitionId: "tx-gen4-wrong-transition",
            }),
          );
          assert.strictEqual(
            (yield* withCustodyEnv(custodyPath, readSupervisorCustodyStatus(sql))).status,
            "corrupt",
          );

          // Removing the file MUST keep the Gen 4 durable fence active.
          yield* fs.remove(custodyPath);
          const absentStillFenced = yield* withCustodyEnv(
            custodyPath,
            sql.withTransaction(
              guardSupervisorStarts(sql, [makeRunCreatedEvent(ACTIVE_SUPERVISOR, now)], []),
            ),
          ).pipe(Effect.flip);
          assert.instanceOf(absentStillFenced, SupervisorStartFencedError);

          // A verified higher-generation successor commit matching holder, candidate, and transitionId succeeds.
          yield* fs.writeFileString(
            custodyPath,
            JSON.stringify({
              generation: 5,
              committedTransitionId: activeFence.transitionId,
              previousThreadId: ACTIVE_SUPERVISOR,
              pendingArchive: ACTIVE_SUPERVISOR,
              inventoryDigest: "sha256:inv-gen5-verified",
              pendingBootstrap: {
                transitionId: activeFence.transitionId,
                inventoryDigest: "sha256:inv-gen5-verified",
                briefing: "Gen 5 bootstrap briefing",
                createTitle: "Supervisor",
              },
              holder: {
                threadId: CANDIDATE_SUPERVISOR,
                preparation: "cold",
                projectId: PROJECT_ID,
                provider: PROVIDER_ID,
                model: MODEL_SELECTION.model,
                options: MODEL_SELECTION.options,
              },
            }),
          );
          const coldCreateAllowed = yield* withCustodyEnv(
            custodyPath,
            sql.withTransaction(
              permitsColdCandidateCreate(
                sql,
                makeAppThread(CANDIDATE_SUPERVISOR, now, { title: "Supervisor" }),
                `supervisor-bootstrap-create:${activeFence.transitionId}`,
              ),
            ),
          );
          assert.isTrue(coldCreateAllowed);

          // Unconsumed pendingBootstrap at Gen 5 MUST NOT be cleared by Gen 6 without matching abort or successor commit.
          yield* fs.writeFileString(
            custodyPath,
            makeValidCustody({
              generation: 6,
              holder: {
                threadId: CANDIDATE_SUPERVISOR,
                provider: PROVIDER_ID,
                model: MODEL_SELECTION.model,
                options: MODEL_SELECTION.options,
              },
            }),
          );
          assert.strictEqual(
            (yield* withCustodyEnv(custodyPath, readSupervisorCustodyStatus(sql))).status,
            "corrupt",
          );
          const clearedBootstrapErr = yield* withCustodyEnv(
            custodyPath,
            sql.withTransaction(
              guardSupervisorStarts(sql, [makeRunCreatedEvent(CANDIDATE_SUPERVISOR, now)], []),
            ),
          ).pipe(Effect.flip);
          assert.instanceOf(clearedBootstrapErr, SupervisorStartFencedError);

          // Matching abort at Gen 6 clears the unconsumed pendingBootstrap cleanly.
          yield* fs.writeFileString(
            custodyPath,
            makeValidCustody({
              generation: 6,
              holder: {
                threadId: CANDIDATE_SUPERVISOR,
                provider: PROVIDER_ID,
                model: MODEL_SELECTION.model,
                options: MODEL_SELECTION.options,
              },
              lastAbort: { transitionId: activeFence.transitionId },
            }),
          );
          assert.strictEqual(
            (yield* withCustodyEnv(custodyPath, readSupervisorCustodyStatus(sql))).status,
            "ok",
          );
        }),
      ).pipe(Effect.provide(layerMemoryWithFs)),
  );

  it.effect(
    "validates the full custody schema during cold create and preserves holds and retirements on commit",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const sql = yield* SqlClient.SqlClient;
          const fs = yield* FileSystem.FileSystem;
          const now = yield* DateTime.now;
          const custodyPath = yield* makeTempCustodyPath;

          const baseFence = {
            generation: 4,
            old: ACTIVE_SUPERVISOR,
            transitionId: "tx-gen4-cold-check",
            phase: "fenced" as const,
            candidate: { threadId: CANDIDATE_SUPERVISOR },
          };
          yield* fs.writeFileString(custodyPath, makeValidCustody({ stage: baseFence }));
          yield* withCustodyEnv(
            custodyPath,
            sql.withTransaction(reconcileSupervisorCustodyEnrollment(sql)),
          );

          // Contradictory cold commit (stage.transitionId equals lastAbort.transitionId) MUST be rejected.
          const contradictoryColdCommit = JSON.stringify({
            generation: 5,
            committedTransitionId: baseFence.transitionId,
            previousThreadId: ACTIVE_SUPERVISOR,
            pendingArchive: ACTIVE_SUPERVISOR,
            inventoryDigest: "sha256:inv-contradiction",
            pendingBootstrap: {
              transitionId: baseFence.transitionId,
              inventoryDigest: "sha256:inv-contradiction",
              briefing: "Contradictory seed",
              createTitle: "Supervisor",
            },
            holder: {
              threadId: CANDIDATE_SUPERVISOR,
              preparation: "cold",
              projectId: PROJECT_ID,
              provider: PROVIDER_ID,
              model: MODEL_SELECTION.model,
              options: MODEL_SELECTION.options,
            },
            stage: {
              generation: 5,
              old: CANDIDATE_SUPERVISOR,
              transitionId: "tx-gen5-contradiction",
              phase: "fenced",
            },
            lastAbort: { transitionId: "tx-gen5-contradiction" },
          });
          yield* fs.writeFileString(custodyPath, contradictoryColdCommit);
          assert.strictEqual(
            (yield* withCustodyEnv(custodyPath, readSupervisorCustodyStatus(sql))).status,
            "corrupt",
          );
          const contradictoryAllowed = yield* withCustodyEnv(
            custodyPath,
            sql.withTransaction(
              permitsColdCandidateCreate(
                sql,
                makeAppThread(CANDIDATE_SUPERVISOR, now, { title: "Supervisor" }),
                `supervisor-bootstrap-create:${baseFence.transitionId}`,
              ),
            ),
          );
          assert.isFalse(contradictoryAllowed);

          const stateAfterReject = yield* sql<{
            readonly generation: number;
            readonly stage_phase: string | null;
          }>`
            SELECT generation, stage_phase
            FROM orchestration_v2_supervisor_custody_state
            WHERE singleton_id = 1
          `;
          assert.deepStrictEqual(stateAfterReject, [{ generation: 4, stage_phase: "fenced" }]);

          // Valid cold commit with extra retirements, pendingDiscard, and a self-consistent stage preserves all of them.
          const discardedCandidate = ThreadId.make("supervisor-candidate:gen4-discarded");
          const validColdCommitWithExtras = JSON.stringify({
            generation: 5,
            committedTransitionId: baseFence.transitionId,
            previousThreadId: ACTIVE_SUPERVISOR,
            pendingArchive: ACTIVE_SUPERVISOR,
            retiredThreadIds: [RETIRED_SUPERVISOR],
            pendingDiscard: {
              transitionId: "tx-gen4-old-discard",
              candidate: { threadId: discardedCandidate },
            },
            inventoryDigest: "sha256:inv-valid-extras",
            pendingBootstrap: {
              transitionId: baseFence.transitionId,
              inventoryDigest: "sha256:inv-valid-extras",
              briefing: "Valid seed with extras",
              createTitle: "Supervisor",
            },
            holder: {
              threadId: CANDIDATE_SUPERVISOR,
              preparation: "cold",
              projectId: PROJECT_ID,
              provider: PROVIDER_ID,
              model: MODEL_SELECTION.model,
              options: MODEL_SELECTION.options,
            },
            stage: {
              generation: 5,
              old: CANDIDATE_SUPERVISOR,
              transitionId: "tx-gen5-active-hold",
              phase: "fenced",
            },
          });
          yield* fs.writeFileString(custodyPath, validColdCommitWithExtras);
          const validAllowed = yield* withCustodyEnv(
            custodyPath,
            sql.withTransaction(
              permitsColdCandidateCreate(
                sql,
                makeAppThread(CANDIDATE_SUPERVISOR, now, { title: "Supervisor" }),
                `supervisor-bootstrap-create:${baseFence.transitionId}`,
              ),
            ),
          );
          assert.isTrue(validAllowed);

          const stateAfterCommit = yield* sql<{
            readonly generation: number;
            readonly stage_phase: string | null;
            readonly stage_transition_id: string | null;
          }>`
            SELECT generation, stage_phase, stage_transition_id
            FROM orchestration_v2_supervisor_custody_state
            WHERE singleton_id = 1
          `;
          assert.deepStrictEqual(stateAfterCommit, [
            { generation: 5, stage_phase: "fenced", stage_transition_id: "tx-gen5-active-hold" },
          ]);

          const membersAfterCommit = yield* sql<{
            readonly thread_id: string;
            readonly role: string;
            readonly retired: number;
            readonly source: string;
          }>`
            SELECT thread_id, role, retired, source
            FROM orchestration_v2_supervisor_custody_members
            ORDER BY thread_id
          `;
          assert.deepStrictEqual(
            membersAfterCommit.map((row) => [row.thread_id, row.role, row.retired, row.source]),
            [
              [discardedCandidate, "pending_discard", 1, "cold-candidate-create"],
              [CANDIDATE_SUPERVISOR, "pending_bootstrap", 0, "cold-candidate-create"],
              [ACTIVE_SUPERVISOR, "pending_archive", 1, "cold-candidate-create"],
              [RETIRED_SUPERVISOR, "retired", 1, "cold-candidate-create"],
            ],
          );
        }),
      ).pipe(Effect.provide(layerMemoryWithFs)),
  );

  it.effect(
    "persists observed custody holds atomically via savepoint inside the outer EventSink transaction across concurrent starts and cancellation",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          for (const mode of ["concurrent", "cancellation"] as const) {
            const innerLayer = (() => {
              const db = SqlitePersistence.layerMemory;
              const stores = Layer.merge(EventStore.layer, ProjectionStore.layer).pipe(
                Layer.provide(db),
              );
              return Layer.mergeAll(db, stores, layerFs);
            })();

            yield* Effect.scoped(
              Effect.gen(function* () {
                const sql = yield* SqlClient.SqlClient;
                const fs = yield* FileSystem.FileSystem;
                const now = yield* DateTime.now;
                const custodyPath = yield* makeTempCustodyPath;

                const savepointRolledBack = yield* Deferred.make<void>();
                const releaseSavepointPause = yield* Deferred.make<void>();
                let pauseNextSavepointRollback = false;
                let withTransactionCalls = 0;

                // Pause right after ROLLBACK TO SAVEPOINT while the outer SQLite transaction still holds the writer.
                const wrappedSql = new Proxy(sql, {
                  get(target, prop, receiver) {
                    if (prop === "withTransaction") {
                      const wrapped: SqlClient.SqlClient["withTransaction"] = (effect) => {
                        withTransactionCalls += 1;
                        return target.withTransaction(effect);
                      };
                      return wrapped;
                    }
                    if (prop === "unsafe") {
                      const wrapped = <A extends object>(
                        statement: string,
                        params?: ReadonlyArray<unknown>,
                      ) => {
                        const result = target.unsafe<A>(statement, params);
                        if (
                          pauseNextSavepointRollback &&
                          statement.startsWith("ROLLBACK TO SAVEPOINT orchestration_v2_cmd_")
                        ) {
                          pauseNextSavepointRollback = false;
                          return Effect.tap(result, () =>
                            Deferred.succeed(savepointRolledBack, undefined).pipe(
                              Effect.andThen(Deferred.await(releaseSavepointPause)),
                            ),
                          );
                        }
                        return result;
                      };
                      return wrapped;
                    }
                    return Reflect.get(target, prop, receiver);
                  },
                });

                const sinkLayer = EventSink.layer.pipe(
                  Layer.provide(Layer.succeed(SqlClient.SqlClient, wrappedSql)),
                );

                yield* Effect.gen(function* () {
                  const sink = yield* EventSink.EventSinkV2;
                  yield* sink.commitCommand({
                    commandId: CommandId.make(`cmd:create-holder:${mode}`),
                    commandType: "thread.create",
                    threadId: ACTIVE_SUPERVISOR,
                    acceptedAt: now,
                    events: [
                      {
                        id: nextEventId(`evt:create:${mode}`),
                        threadId: ACTIVE_SUPERVISOR,
                        occurredAt: now,
                        type: "thread.created",
                        payload: makeAppThread(ACTIVE_SUPERVISOR, now),
                      },
                    ],
                    effects: [],
                  });

                  yield* fs.writeFileString(
                    custodyPath,
                    makeValidCustody({
                      stage: {
                        generation: 4,
                        old: ACTIVE_SUPERVISOR,
                        transitionId: `tx-savepoint-${mode}`,
                        phase: "fenced",
                        candidate: { threadId: CANDIDATE_SUPERVISOR },
                      },
                    }),
                  );

                  const dispatch = (cmdName: string) =>
                    sink.commitCommand({
                      commandId: CommandId.make(cmdName),
                      commandType: "message.dispatch",
                      threadId: ACTIVE_SUPERVISOR,
                      acceptedAt: now,
                      events: [makeRunCreatedEvent(ACTIVE_SUPERVISOR, now)],
                      effects: [],
                    });

                  withTransactionCalls = 0;
                  pauseNextSavepointRollback = true;
                  const deniedFiber = yield* Effect.forkScoped(dispatch(`cmd:denied:${mode}`));
                  yield* Deferred.await(savepointRolledBack);

                  // File disappears while the first command is mid-rollback inside the outer transaction.
                  yield* fs.remove(custodyPath);

                  let competingFiber:
                    | Fiber.Fiber<{ readonly _tag: "Success" | "Failure" }, never>
                    | undefined;
                  if (mode === "cancellation") {
                    deniedFiber.interruptUnsafe();
                  } else {
                    competingFiber = yield* Effect.forkScoped(
                      dispatch("cmd:competing-start").pipe(Effect.result),
                    );
                  }

                  yield* Deferred.succeed(releaseSavepointPause, undefined);
                  const deniedExit = yield* Fiber.await(deniedFiber);
                  assert.strictEqual(deniedExit._tag, "Failure");

                  if (mode === "cancellation") {
                    // Single outer transaction only: never released writer and opened a second tx.
                    assert.strictEqual(withTransactionCalls, 1);
                  } else {
                    const competingResult = yield* Fiber.join(competingFiber!);
                    assert.strictEqual(competingResult._tag, "Failure");
                    // Exactly 2 outer transactions total (one for denied, one for competing start).
                    assert.strictEqual(withTransactionCalls, 2);
                  }

                  const persistedState = yield* sql<{
                    readonly stage_phase: string | null;
                    readonly stage_transition_id: string | null;
                  }>`
                    SELECT stage_phase, stage_transition_id
                    FROM orchestration_v2_supervisor_custody_state
                    WHERE singleton_id = 1
                  `;
                  assert.deepStrictEqual(persistedState, [
                    { stage_phase: "fenced", stage_transition_id: `tx-savepoint-${mode}` },
                  ]);

                  const receipts = yield* sql<{ readonly command_id: string }>`
                    SELECT command_id
                    FROM orchestration_command_receipts
                    WHERE command_id IN (${`cmd:denied:${mode}`}, 'cmd:competing-start')
                  `;
                  assert.deepStrictEqual(receipts, []);

                  const afterErr = yield* dispatch(`cmd:after:${mode}`).pipe(Effect.flip);
                  assert.instanceOf(afterErr.cause, SupervisorStartFencedError);
                }).pipe(Effect.provide(sinkLayer), (effect) => withCustodyEnv(custodyPath, effect));
              }),
            ).pipe(Effect.provide(innerLayer));
          }
        }),
      ),
  );

  it.effect(
    "preserves explicitly verified fence even when the subsequent drain records read fails or is cancelled",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const sql = yield* SqlClient.SqlClient;
          const fs = yield* FileSystem.FileSystem;
          const now = yield* DateTime.now;
          const custodyPath = yield* makeTempCustodyPath;

          const fenceStage = {
            generation: 4,
            old: ACTIVE_SUPERVISOR,
            transitionId: "tx-fence-isolated-drain",
            phase: "fenced" as const,
            candidate: { threadId: CANDIDATE_SUPERVISOR },
          };
          yield* fs.writeFileString(custodyPath, makeValidCustody({ stage: fenceStage }));

          // Step 1 commits the verified fence in its own transaction before Step 2 reads drain records.
          const readFailure = yield* withCustodyEnv(
            custodyPath,
            Effect.gen(function* () {
              yield* sql.withTransaction(
                verifySupervisorStartFence(sql, ACTIVE_SUPERVISOR, {
                  generation: 4,
                  transitionId: fenceStage.transitionId,
                }),
              );
              return yield* sql.withTransaction(
                Effect.fail("synthetic drain projection read error"),
              );
            }),
          ).pipe(Effect.flip);
          assert.strictEqual(readFailure, "synthetic drain projection read error");

          // Removing the custody file after the read failure MUST still keep the verified fence active.
          yield* fs.remove(custodyPath);
          const deniedAfterReadError = yield* withCustodyEnv(
            custodyPath,
            sql.withTransaction(
              guardSupervisorStarts(sql, [makeRunCreatedEvent(ACTIVE_SUPERVISOR, now)], []),
            ),
          ).pipe(Effect.flip);
          assert.instanceOf(deniedAfterReadError, SupervisorStartFencedError);
        }),
      ).pipe(Effect.provide(layerMemoryWithFs)),
  );

  it.effect(
    "preserves verified cold-create and migration membership source and role during startup projection reconciliation",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const sql = yield* SqlClient.SqlClient;
          const fs = yield* FileSystem.FileSystem;
          const custodyPath = yield* makeTempCustodyPath;

          const verifiedMigration = ThreadId.make("supervisor:synthetic-verified-migration");
          const falseLookalike = ThreadId.make("Supervisor:synthetic-ordinary");

          yield* withCustodyEnv(
            custodyPath,
            sql.withTransaction(reconcileSupervisorCustodyEnrollment(sql)),
          );

          for (const id of [verifiedMigration, CANDIDATE_SUPERVISOR, falseLookalike]) {
            yield* seedProjectionThread(sql, {
              threadId: id,
              title: "Supervisor",
              archivedAt: null,
              createdAt: "2026-12-01T12:00:00.000Z",
            });
          }

          yield* sql`
            INSERT INTO orchestration_v2_supervisor_custody_members (
              thread_id, role, generation, retired, source, updated_at
            )
            VALUES
              (${verifiedMigration}, 'holder', 4, 0, 'verified-migration', '2026-12-01T12:00:00.000Z'),
              (${CANDIDATE_SUPERVISOR}, 'pending_bootstrap', 5, 0, 'cold-candidate-create', '2026-12-01T12:00:00.000Z'),
              (${falseLookalike}, 'holder', 0, 0, 'projection-reconcile', '2026-12-01T12:00:00.000Z')
          `;

          yield* fs.writeFileString(custodyPath, "{");
          yield* withCustodyEnv(
            custodyPath,
            sql.withTransaction(reconcileSupervisorCustodyEnrollment(sql)),
          );

          const members = yield* sql<{
            readonly thread_id: string;
            readonly role: string;
            readonly generation: number;
            readonly source: string;
          }>`
            SELECT thread_id, role, generation, source
            FROM orchestration_v2_supervisor_custody_members
            ORDER BY thread_id
          `;
          assert.deepStrictEqual(members, [
            {
              thread_id: CANDIDATE_SUPERVISOR,
              role: "pending_bootstrap",
              generation: 5,
              source: "cold-candidate-create",
            },
            {
              thread_id: verifiedMigration,
              role: "holder",
              generation: 4,
              source: "verified-migration",
            },
          ]);
        }),
      ).pipe(Effect.provide(layerMemoryWithFs)),
  );

  it.effect("keeps rejecting an aborted transition after higher generations omit lastAbort", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const sql = yield* SqlClient.SqlClient;
        const fs = yield* FileSystem.FileSystem;
        const now = yield* DateTime.now;
        const custodyPath = yield* makeTempCustodyPath;

        const abortedTransitionId = "tx-gen4-aborted-replay";
        const fenceStage = {
          generation: 4,
          old: ACTIVE_SUPERVISOR,
          transitionId: abortedTransitionId,
          phase: "fenced" as const,
          candidate: { threadId: CANDIDATE_SUPERVISOR },
        };

        yield* fs.writeFileString(custodyPath, makeValidCustody({ stage: fenceStage }));
        yield* withCustodyEnv(
          custodyPath,
          sql.withTransaction(reconcileSupervisorCustodyEnrollment(sql)),
        );

        yield* fs.writeFileString(
          custodyPath,
          makeValidCustody({ lastAbort: { transitionId: abortedTransitionId } }),
        );
        yield* withCustodyEnv(
          custodyPath,
          sql.withTransaction(reconcileSupervisorCustodyEnrollment(sql)),
        );

        // Higher generation omitting lastAbort clears current-generation last_abort_transition_id,
        // while the durable monotonic aborted transitions table retains abortedTransitionId.
        yield* fs.writeFileString(custodyPath, makeValidCustody({ generation: 5 }));
        yield* withCustodyEnv(
          custodyPath,
          sql.withTransaction(reconcileSupervisorCustodyEnrollment(sql)),
        );

        const stateAtGen5 = yield* sql<{
          readonly generation: number;
          readonly holder_thread_id: string;
          readonly last_abort_transition_id: string | null;
        }>`
            SELECT generation, holder_thread_id, last_abort_transition_id
            FROM orchestration_v2_supervisor_custody_state
            WHERE singleton_id = 1
          `;
        assert.deepStrictEqual(stateAtGen5, [
          {
            generation: 5,
            holder_thread_id: ACTIVE_SUPERVISOR,
            last_abort_transition_id: null,
          },
        ]);

        const abortedRows = yield* sql<{ readonly transition_id: string }>`
            SELECT transition_id
            FROM orchestration_v2_supervisor_custody_aborted_transitions
            ORDER BY transition_id
          `;
        assert.deepStrictEqual(abortedRows, [{ transition_id: abortedTransitionId }]);

        // Gen 6 replaying the aborted transition as committedTransitionId must be rejected as corrupt.
        yield* fs.writeFileString(
          custodyPath,
          makeValidCustody({
            generation: 6,
            holder: {
              threadId: CANDIDATE_SUPERVISOR,
              provider: PROVIDER_ID,
              model: MODEL_SELECTION.model,
              options: MODEL_SELECTION.options,
            },
            previousThreadId: ACTIVE_SUPERVISOR,
            pendingArchive: ACTIVE_SUPERVISOR,
            committedTransitionId: abortedTransitionId,
          }),
        );
        const replayStatus = yield* withCustodyEnv(custodyPath, readSupervisorCustodyStatus(sql));
        assert.strictEqual(replayStatus.status, "corrupt");

        yield* withCustodyEnv(
          custodyPath,
          sql.withTransaction(reconcileSupervisorCustodyEnrollment(sql)),
        );
        const stateAfterReplay = yield* sql<{
          readonly generation: number;
          readonly holder_thread_id: string;
        }>`
            SELECT generation, holder_thread_id
            FROM orchestration_v2_supervisor_custody_state
            WHERE singleton_id = 1
          `;
        assert.deepStrictEqual(stateAfterReplay, [
          { generation: 5, holder_thread_id: ACTIVE_SUPERVISOR },
        ]);

        const activeRetiredRows = yield* sql<{ readonly retired: number }>`
            SELECT retired
            FROM orchestration_v2_supervisor_custody_members
            WHERE thread_id = ${ACTIVE_SUPERVISOR}
          `;
        assert.deepStrictEqual(activeRetiredRows, [{ retired: 0 }]);

        // Replaying the aborted transition in a stage or cold-create pendingBootstrap is also rejected.
        yield* fs.writeFileString(
          custodyPath,
          makeValidCustody({
            generation: 6,
            stage: { ...fenceStage, generation: 6 },
          }),
        );
        assert.strictEqual(
          (yield* withCustodyEnv(custodyPath, readSupervisorCustodyStatus(sql))).status,
          "corrupt",
        );

        yield* fs.writeFileString(
          custodyPath,
          makeValidCustody({
            generation: 6,
            holder: {
              threadId: CANDIDATE_SUPERVISOR,
              projectId: PROJECT_ID,
              provider: PROVIDER_ID,
              model: MODEL_SELECTION.model,
              options: MODEL_SELECTION.options,
              preparation: "cold",
            },
            previousThreadId: ACTIVE_SUPERVISOR,
            pendingArchive: ACTIVE_SUPERVISOR,
            committedTransitionId: abortedTransitionId,
            inventoryDigest: "sha256:aborted-replay",
            pendingBootstrap: {
              transitionId: abortedTransitionId,
              inventoryDigest: "sha256:aborted-replay",
              briefing: "Aborted replay seed",
            },
          }),
        );
        const coldReplayPermitted = yield* withCustodyEnv(
          custodyPath,
          sql.withTransaction(
            permitsColdCandidateCreate(
              sql,
              makeAppThread(CANDIDATE_SUPERVISOR, now),
              `supervisor-bootstrap-create:${abortedTransitionId}`,
            ),
          ),
        );
        assert.isFalse(coldReplayPermitted);
      }),
    ).pipe(Effect.provide(layerMemoryWithFs)),
  );

  it.effect(
    "reads cold candidate create once via ambient Effect FileSystem and durably records fence, aborts, and retirements",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const sql = yield* SqlClient.SqlClient;
          const fs = yield* FileSystem.FileSystem;
          const now = yield* DateTime.now;
          const custodyPath = yield* makeTempCustodyPath;

          const transitionId = "tx-gen4-cold-single-read";
          const priorAbortId = "tx-gen4-prior-abort";
          const nextFenceId = "tx-gen5-next-fence";
          const discardedCandidate = ThreadId.make("supervisor-candidate:cold-discarded");
          const extraRetired = ThreadId.make("supervisor:cold-extra-retired");

          yield* fs.writeFileString(
            custodyPath,
            makeValidCustody({
              stage: {
                generation: 4,
                old: ACTIVE_SUPERVISOR,
                transitionId,
                phase: "fenced",
                candidate: { threadId: CANDIDATE_SUPERVISOR },
              },
            }),
          );
          yield* withCustodyEnv(
            custodyPath,
            sql.withTransaction(reconcileSupervisorCustodyEnrollment(sql)),
          );

          yield* fs.writeFileString(
            custodyPath,
            makeValidCustody({
              generation: 5,
              holder: {
                threadId: CANDIDATE_SUPERVISOR,
                projectId: PROJECT_ID,
                provider: PROVIDER_ID,
                model: MODEL_SELECTION.model,
                options: MODEL_SELECTION.options,
                preparation: "cold",
              },
              previousThreadId: ACTIVE_SUPERVISOR,
              pendingArchive: ACTIVE_SUPERVISOR,
              committedTransitionId: transitionId,
              inventoryDigest: "sha256:cold-single-read",
              pendingBootstrap: {
                transitionId,
                inventoryDigest: "sha256:cold-single-read",
                briefing: "Cold single read seed",
              },
              stage: {
                generation: 5,
                old: CANDIDATE_SUPERVISOR,
                transitionId: nextFenceId,
                phase: "fenced",
              },
              pendingDiscard: {
                transitionId: priorAbortId,
                candidate: { threadId: discardedCandidate },
              },
              lastAbort: { transitionId: priorAbortId },
              retiredThreadIds: [extraRetired],
            }),
          );

          let reads = 0;
          const countedFs: FileSystem.FileSystem = {
            ...fs,
            readFileString: (...args) =>
              Effect.sync(() => {
                reads += 1;
              }).pipe(Effect.andThen(fs.readFileString(...args))),
          };

          const permitted = yield* withCustodyEnv(
            custodyPath,
            sql.withTransaction(
              permitsColdCandidateCreate(
                sql,
                makeAppThread(CANDIDATE_SUPERVISOR, now),
                `supervisor-bootstrap-create:${transitionId}`,
              ),
            ),
          ).pipe(Effect.provideService(FileSystem.FileSystem, countedFs));

          assert.isTrue(permitted);
          assert.strictEqual(reads, 1);

          const persistedState = yield* sql<{
            readonly generation: number;
            readonly stage_phase: string | null;
            readonly stage_transition_id: string | null;
            readonly last_abort_transition_id: string | null;
            readonly pending_bootstrap_transition_id: string | null;
          }>`
            SELECT
              generation,
              stage_phase,
              stage_transition_id,
              last_abort_transition_id,
              pending_bootstrap_transition_id
            FROM orchestration_v2_supervisor_custody_state
            WHERE singleton_id = 1
          `;
          assert.deepStrictEqual(persistedState, [
            {
              generation: 5,
              stage_phase: "fenced",
              stage_transition_id: nextFenceId,
              last_abort_transition_id: priorAbortId,
              pending_bootstrap_transition_id: transitionId,
            },
          ]);

          const persistedAborts = yield* sql<{ readonly transition_id: string }>`
            SELECT transition_id
            FROM orchestration_v2_supervisor_custody_aborted_transitions
            ORDER BY transition_id
          `;
          assert.deepStrictEqual(persistedAborts, [{ transition_id: priorAbortId }]);

          const members = yield* sql<{
            readonly thread_id: string;
            readonly retired: number;
          }>`
            SELECT thread_id, retired
            FROM orchestration_v2_supervisor_custody_members
          `;
          for (const id of [
            RETIRED_SUPERVISOR,
            ACTIVE_SUPERVISOR,
            discardedCandidate,
            extraRetired,
          ]) {
            assert.strictEqual(members.find((row) => row.thread_id === id)?.retired, 1);
          }
        }),
      ).pipe(Effect.provide(layerMemoryWithFs)),
  );
});
