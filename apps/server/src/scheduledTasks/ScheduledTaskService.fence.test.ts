import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { assert, it } from "@effect/vitest";
import {
  ProjectId,
  ProviderInstanceId,
  ScheduledTaskError,
  ScheduledTaskId,
  ThreadId,
  type ScheduledTaskUpsertInput,
} from "@t3tools/contracts";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as SqlClient from "effect/sql/SqlClient";

import * as ThreadLaunchService from "../orchestration-v2/ThreadLaunchService.ts";
import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import { setThreadAdmissionFence } from "../orchestration-v2/ThreadAdmissionFence.ts";
import * as ManagedProjectFolders from "../project/ManagedProjectFolders.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as Scheduler from "../scheduling/Scheduler.ts";
import * as SecretRequests from "../secrets/SecretRequests.ts";
import * as ScheduledTaskService from "./ScheduledTaskService.ts";

const PROJECT_ID = ProjectId.make("project:schedule-fence");
const OUTGOING = ThreadId.make("engineer:schedule-fence-epoch15");
const SUCCESSOR = ThreadId.make("engineer:schedule-fence-epoch16");
const OTHER = ThreadId.make("thread:unrelated-schedule");
const VERIFIED = { instanceId: ProviderInstanceId.make("codex"), model: "gpt-5.4" };
const APPROVED = { instanceId: ProviderInstanceId.make("codex"), model: "approved-relief" };
const FENCE = {
  threadId: OUTGOING,
  seat: "System Engineer",
  generation: 15,
  fenceId: "engineer-fence:epoch15:a",
} as const;

const seedThread = (sql: SqlClient.SqlClient, threadId: ThreadId) =>
  sql`
    INSERT INTO orchestration_v2_projection_threads (
      thread_id, project_id, title, default_provider, runtime_mode, interaction_mode,
      active_provider_thread_id, created_at, updated_at, archived_at, deleted_at, payload_json
    )
    VALUES (
      ${threadId}, ${PROJECT_ID}, 'seat', 'codex', 'full-access', 'default',
      NULL, '2026-12-03T00:00:00.000Z', '2026-12-03T00:00:00.000Z', NULL, NULL, '{}'
    )
  `;

const wake = (
  id: string,
  threadId: ThreadId | null,
  modelSelection: ScheduledTaskUpsertInput["modelSelection"],
  prompt = "Wake the System Engineer",
): ScheduledTaskUpsertInput => ({
  id: ScheduledTaskId.make(id),
  title: "Engineer wake",
  prompt,
  enabled: true,
  schedule: { type: "interval", everyMs: 60_000 },
  projectId: PROJECT_ID,
  threadId,
  workspaceStrategy: { type: "root" },
  modelSelection,
  runtimeMode: "full-access",
  interactionMode: "default",
});

const layer = ScheduledTaskService.layer.pipe(
  Layer.provide(
    Layer.mergeAll(
      Layer.mock(ThreadLaunchService.ThreadLaunchService)({}),
      Layer.mock(ThreadManagementService.ThreadManagementService)({}),
      Layer.mock(SecretRequests.SecretRequests)({}),
      Layer.mock(ManagedProjectFolders.ManagedProjectFolders)({
        namedProjectsRoot: "/projects",
        isScratchProject: () => Effect.succeed(false),
      }),
      NodeCrypto.layer,
      Scheduler.layer,
    ),
  ),
);

it.effect("refuses a model change on a wake still bound to a fenced root", () =>
  Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient;
    yield* seedThread(sql, OUTGOING);
    yield* Effect.gen(function* () {
      const service = yield* ScheduledTaskService.ScheduledTaskService;
      yield* service.upsert(wake("task:engineer-wake", OUTGOING, VERIFIED));
      yield* service.upsert(wake("task:other", OTHER, VERIFIED));
      yield* sql.withTransaction(setThreadAdmissionFence(sql, { ...FENCE, state: "drain_only" }));

      const refused = yield* service
        .upsert(wake("task:engineer-wake", OUTGOING, APPROVED))
        .pipe(Effect.flip);
      assert.instanceOf(refused, ScheduledTaskError);
      assert.strictEqual(refused.rejection, "thread-admission-fenced");
      const stored = (yield* service.list()).tasks.find((task) => task.id === "task:engineer-wake");
      assert.strictEqual(stored?.modelSelection.model, VERIFIED.model);
      assert.strictEqual(stored?.threadId, OUTGOING);

      // A stale save cannot bind another wake to the fenced root either.
      const bound = yield* service.upsert(wake("task:other", OUTGOING, VERIFIED)).pipe(Effect.flip);
      assert.strictEqual(bound.rejection, "thread-admission-fenced");

      // Edits that keep the verified model, unrelated wakes and the rebind to the successor
      // still save.
      yield* service.upsert(wake("task:engineer-wake", OUTGOING, VERIFIED, "Edited prompt"));
      yield* service.upsert(wake("task:other", OTHER, APPROVED));
      const rebound = yield* service.upsert(wake("task:engineer-wake", SUCCESSOR, VERIFIED));
      assert.strictEqual(rebound.task.threadId, SUCCESSOR);
      // Once the wake follows the successor, the approved change routes to it.
      const routed = yield* service.upsert(wake("task:engineer-wake", SUCCESSOR, APPROVED));
      assert.strictEqual(routed.task.modelSelection.model, APPROVED.model);
    }).pipe(Effect.provide(layer));
  }).pipe(Effect.provide(SqlitePersistence.layerMemory)),
);

it.effect("saves a wake's model change again once the root's fence clears", () =>
  Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient;
    yield* seedThread(sql, OUTGOING);
    yield* Effect.gen(function* () {
      const service = yield* ScheduledTaskService.ScheduledTaskService;
      yield* service.upsert(wake("task:engineer-wake", OUTGOING, VERIFIED));
      yield* sql.withTransaction(setThreadAdmissionFence(sql, { ...FENCE, state: "drain_only" }));
      yield* service.upsert(wake("task:engineer-wake", OUTGOING, APPROVED)).pipe(Effect.flip);
      yield* sql.withTransaction(setThreadAdmissionFence(sql, { ...FENCE, state: "cleared" }));
      const saved = yield* service.upsert(wake("task:engineer-wake", OUTGOING, APPROVED));
      assert.strictEqual(saved.task.modelSelection.model, APPROVED.model);
    }).pipe(Effect.provide(layer));
  }).pipe(Effect.provide(SqlitePersistence.layerMemory)),
);

it.effect("keeps a wake's model read after the fence stable while saves race it", () =>
  Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient;
    yield* seedThread(sql, OUTGOING);
    yield* Effect.gen(function* () {
      const service = yield* ScheduledTaskService.ScheduledTaskService;
      yield* service.upsert(wake("task:engineer-wake", OUTGOING, VERIFIED));
      // The fence goes on after the third save commits, while the rest are still in flight.
      const thirdSaved = yield* Deferred.make<void>();
      const saves = yield* Effect.forEach(
        Array.from({ length: 24 }, (_, index) => index),
        (index) =>
          service
            .upsert(
              wake("task:engineer-wake", OUTGOING, {
                instanceId: VERIFIED.instanceId,
                model: `relief-${index}`,
              }),
            )
            .pipe(
              Effect.tap(() =>
                index === 2 ? Deferred.succeed(thirdSaved, undefined) : Effect.void,
              ),
              Effect.as("saved" as const),
              Effect.catchIf(
                (error) => error.rejection === "thread-admission-fenced",
                () => Effect.succeed("fenced" as const),
              ),
            ),
        { concurrency: 2 },
      ).pipe(Effect.forkChild);
      const read = () =>
        service
          .list()
          .pipe(
            Effect.map(
              ({ tasks }) => tasks.find((task) => task.id === "task:engineer-wake")?.modelSelection,
            ),
          );
      yield* Deferred.await(thirdSaved);
      yield* sql.withTransaction(setThreadAdmissionFence(sql, { ...FENCE, state: "drain_only" }));
      const atFence = yield* read();
      const results = yield* Fiber.join(saves);
      assert.deepStrictEqual(yield* read(), atFence);
      assert.notStrictEqual(atFence?.model, VERIFIED.model);
      assert.include(results, "saved");
      assert.include(results, "fenced");
    }).pipe(Effect.provide(layer));
  }).pipe(Effect.provide(SqlitePersistence.layerMemory)),
);
