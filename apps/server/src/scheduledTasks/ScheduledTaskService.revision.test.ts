// Contract for the T3 #11 follow-up: conditional schedule saves for managed seat wakes. Two writers move
// the System Engineer wake: the succession runner (arm, pause, rebind, enable) and seatd (model). Each
// reads the task, then saves the whole row. A save or toggle sent with expectedRevision applies only
// when the stored task still has that revision, and an accepted one always moves it, so a caller can
// retire its own lost write without changing the task. An armed wake refuses every write without a
// revision and every save whose model is not its bound thread's saved selection, checked in the
// writer transaction. Revisions come from one clock, so moves and delete-then-recreate never reuse one.
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { assert, it } from "@effect/vitest";
import {
  ProjectId,
  ProviderInstanceId,
  ScheduledTaskId,
  ThreadId,
  type ScheduledTask,
  type ScheduledTaskError,
  type ScheduledTaskUpsertInput,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";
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

type Service = ScheduledTaskService.ScheduledTaskService["Service"];
type Selection = ScheduledTaskUpsertInput["modelSelection"];

const PROJECT_ID = ProjectId.make("project:schedule-revision");
const OUTGOING = ThreadId.make("engineer:schedule-revision-epoch15");
const SUCCESSOR = ThreadId.make("engineer:schedule-revision-epoch16");
const WAKE = ScheduledTaskId.make("task:engineer-wake");
const VERIFIED: Selection = { instanceId: ProviderInstanceId.make("codex"), model: "gpt-5.4" };
const APPROVED: Selection = { instanceId: ProviderInstanceId.make("codex"), model: "approved-relief" };
const NEWER: Selection = { instanceId: ProviderInstanceId.make("antigravity"), model: "gemini-4-neon" };
const FENCE = {
  threadId: OUTGOING,
  seat: "System Engineer",
  generation: 15,
  fenceId: "engineer-fence:epoch15:revision",
} as const;

const seedThread = (sql: SqlClient.SqlClient, threadId: ThreadId, modelSelection: Selection) =>
  sql`
    INSERT INTO orchestration_v2_projection_threads (
      thread_id, project_id, title, default_provider, runtime_mode, interaction_mode,
      active_provider_thread_id, created_at, updated_at, archived_at, deleted_at, payload_json
    )
    VALUES (
      ${threadId}, ${PROJECT_ID}, 'seat', 'codex', 'full-access', 'default',
      NULL, '2026-12-03T00:00:00.000Z', '2026-12-03T00:00:00.000Z', NULL, NULL,
      ${JSON.stringify({ modelSelection })}
    )
  `;

// The approved model writer saves the thread's selection first, then the wake.
const saveThreadSelection = (sql: SqlClient.SqlClient, threadId: ThreadId, modelSelection: Selection) =>
  sql`
    UPDATE orchestration_v2_projection_threads
    SET payload_json = json_set(payload_json, '$.modelSelection', json(${JSON.stringify(modelSelection)}))
    WHERE thread_id = ${threadId}
  `;

const wake = (threadId: ThreadId, modelSelection: Selection, enabled = true): ScheduledTaskUpsertInput => ({
  id: WAKE,
  title: "Engineer wake",
  prompt: "Wake the System Engineer",
  enabled,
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

const revisionOf = (task: ScheduledTask | undefined): number => {
  const revision = task?.revision;
  assert.isTrue(Number.isInteger(revision), "every task reports an integer revision");
  return revision ?? -1;
};

interface Harness {
  readonly service: Service;
  readonly sql: SqlClient.SqlClient;
  readonly stored: () => Effect.Effect<ScheduledTask | undefined, ScheduledTaskError>;
}

const withService = <A, E>(body: (harness: Harness) => Effect.Effect<A, E>) =>
  Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient;
    yield* seedThread(sql, OUTGOING, VERIFIED);
    yield* seedThread(sql, SUCCESSOR, VERIFIED);
    return yield* Effect.gen(function* () {
      const service = yield* ScheduledTaskService.ScheduledTaskService;
      const stored = () =>
        service.list().pipe(Effect.map((result) => result.tasks.find((task) => task.id === WAKE)));
      return yield* body({ service, sql, stored });
    }).pipe(Effect.provide(layer));
  }).pipe(Effect.provide(SqlitePersistence.layerMemory));

const edit = (service: Service, input: ScheduledTaskUpsertInput) =>
  service.upsert({ ...input, requireExisting: true });

const toggle = (service: Service, enabled: boolean, expectedRevision?: number, requireRevision?: boolean) =>
  service.setEnabled({
    id: WAKE,
    enabled,
    ...(expectedRevision === undefined ? {} : { expectedRevision }),
    ...(requireRevision === undefined ? {} : { requireRevision }),
  });

const refusal = <A>(effect: Effect.Effect<A, ScheduledTaskError>) =>
  effect.pipe(
    Effect.flip,
    Effect.map((error) => error.rejection),
  );

// The runner arms the wake from a fresh read: a conditional no-op toggle that sets the requirement.
const arm = ({ service, stored }: Harness) =>
  Effect.gen(function* () {
    const task = yield* stored();
    yield* toggle(service, task?.enabled === true, revisionOf(task), true);
    const armed = yield* stored();
    assert.isTrue(armed?.revisionRequired);
    return revisionOf(armed);
  });

it.effect("refuses the review's stale disabled wake save after the enable", () =>
  withService(({ service, sql, stored }) =>
    Effect.gen(function* () {
      yield* service.upsert(wake(OUTGOING, VERIFIED));
      yield* sql.withTransaction(setThreadAdmissionFence(sql, { ...FENCE, state: "drain_only" }));
      const before = revisionOf(yield* stored());
      yield* edit(service, { ...wake(SUCCESSOR, VERIFIED, false), expectedRevision: before });
      const snapshot = revisionOf(yield* stored());
      assert.isAbove(snapshot, before, "a save moves the revision");
      yield* toggle(service, true, snapshot);
      const enabled = revisionOf(yield* stored());
      assert.isAbove(enabled, snapshot, "a toggle moves the revision");
      const late = yield* refusal(
        edit(service, { ...wake(SUCCESSOR, APPROVED, false), expectedRevision: snapshot }),
      );
      assert.strictEqual(late, "revision-mismatch");
      const row = yield* stored();
      assert.isTrue(row?.enabled);
      assert.strictEqual(row?.threadId, SUCCESSOR);
      assert.deepStrictEqual(row?.modelSelection, VERIFIED);
      assert.strictEqual(revisionOf(row), enabled, "a refused save writes nothing");
      const current = yield* edit(service, { ...wake(SUCCESSOR, APPROVED), expectedRevision: enabled });
      assert.isAbove(revisionOf(current.task), enabled, "the answer carries the new revision");
      assert.deepStrictEqual((yield* stored())?.modelSelection, APPROVED);
    }),
  ),
);

it.effect("a delayed save or toggle cannot restore an older model, binding or enabled value", () =>
  withService(({ service, stored }) =>
    Effect.gen(function* () {
      yield* service.upsert(wake(SUCCESSOR, VERIFIED, false));
      const first = revisionOf(yield* stored());
      yield* toggle(service, true, first);
      const second = revisionOf(yield* stored());
      yield* edit(service, { ...wake(SUCCESSOR, NEWER), expectedRevision: second });
      assert.strictEqual(yield* refusal(toggle(service, false, first)), "revision-mismatch");
      assert.strictEqual(
        yield* refusal(edit(service, { ...wake(OUTGOING, VERIFIED, false), expectedRevision: second })),
        "revision-mismatch",
      );
      const row = yield* stored();
      assert.deepStrictEqual([row?.threadId, row?.enabled, row?.modelSelection], [SUCCESSOR, true, NEWER]);
    }),
  ),
);

// Review: a same-value toggle did not move the revision, so a pause lost at R stayed deliverable
// after the runner read the wake already enabled and closed the handover.
it.effect("an accepted no-op conditional write moves the revision and retires a lost write", () =>
  withService(({ service, stored }) =>
    Effect.gen(function* () {
      yield* service.upsert(wake(OUTGOING, VERIFIED));
      const read = revisionOf(yield* stored());
      // The pause at `read` timed out before T3 saw it. The abort reads the wake still enabled and
      // sends the barrier: the same enabled value, conditional on that read.
      const barrier = yield* toggle(service, true, read);
      assert.isAbove(revisionOf(barrier.task), read);
      assert.strictEqual(yield* refusal(toggle(service, false, read)), "revision-mismatch");
      assert.isTrue((yield* stored())?.enabled);
      // A conditional save that changes nothing moves it too.
      const now = revisionOf(yield* stored());
      yield* edit(service, { ...wake(OUTGOING, VERIFIED), expectedRevision: now });
      assert.isAbove(revisionOf(yield* stored()), now);
      // An unconditional same-value toggle on an unarmed task still writes nothing, as before.
      const unarmed = revisionOf(yield* stored());
      yield* toggle(service, true);
      assert.strictEqual(revisionOf(yield* stored()), unarmed);
    }),
  ),
);

// Review: an older client's unconditional full-row save, and the settings toggle, bypassed the check.
it.effect("an armed wake refuses every save and toggle without a revision, sent before or after arming", () =>
  withService((harness) =>
    Effect.gen(function* () {
      const { service, stored } = harness;
      yield* service.upsert(wake(SUCCESSOR, VERIFIED, false));
      // Arming itself needs a revision.
      assert.strictEqual(yield* refusal(toggle(service, false, undefined, true)), "revision-required");
      assert.isFalse((yield* stored())?.revisionRequired);
      const armed = yield* arm(harness);
      yield* toggle(service, true, armed);
      const enabled = revisionOf(yield* stored());
      // Settings draft save of a stale disabled snapshot, the settings toggle, and the same toggle
      // with the value it already has: each was built without a revision, so none applies.
      assert.strictEqual(
        yield* refusal(edit(service, { ...wake(SUCCESSOR, APPROVED, false) })),
        "revision-required",
      );
      assert.strictEqual(yield* refusal(toggle(service, false)), "revision-required");
      assert.strictEqual(yield* refusal(toggle(service, true)), "revision-required");
      const row = yield* stored();
      assert.deepStrictEqual([row?.enabled, row?.modelSelection, revisionOf(row)], [true, VERIFIED, enabled]);
      // The retry path for any caller: read again and send expectedRevision from that read.
      yield* toggle(service, false, enabled);
      assert.isFalse((yield* stored())?.enabled);
      assert.isTrue((yield* stored())?.revisionRequired, "a save that omits requireRevision keeps it");
      // Disarming is a conditional write too; then unconditional writes apply again.
      yield* toggle(service, false, revisionOf(yield* stored()), false);
      yield* toggle(service, true);
      assert.deepStrictEqual([(yield* stored())?.enabled, (yield* stored())?.revisionRequired], [true, false]);
    }),
  ),
);

// Review blocker 2: a save built from an older model choice landed with a fresh revision.
it.effect("an armed wake's save must carry its bound thread's saved selection at the write", () =>
  withService((harness) =>
    Effect.gen(function* () {
      const { service, sql, stored } = harness;
      yield* service.upsert(wake(SUCCESSOR, VERIFIED));
      yield* arm(harness);
      // A newer approved choice saves the thread; its wake save is still to come.
      yield* saveThreadSelection(sql, SUCCESSOR, NEWER);
      const current = revisionOf(yield* stored());
      // An older move derives its model from saved intent and saves onto the current revision.
      assert.strictEqual(
        yield* refusal(edit(service, { ...wake(SUCCESSOR, APPROVED), expectedRevision: current })),
        "model-mismatch",
      );
      assert.strictEqual(
        yield* refusal(edit(service, { ...wake(SUCCESSOR, VERIFIED), expectedRevision: current })),
        "model-mismatch",
      );
      // Rebinding to a thread with another saved selection is refused the same way.
      assert.strictEqual(
        yield* refusal(edit(service, { ...wake(OUTGOING, NEWER), expectedRevision: current })),
        "model-mismatch",
      );
      assert.strictEqual(revisionOf(yield* stored()), current, "a refused save writes nothing");
      yield* edit(service, { ...wake(SUCCESSOR, NEWER), expectedRevision: current });
      assert.deepStrictEqual((yield* stored())?.modelSelection, NEWER);
      // Toggles never change the model and are not checked against the thread.
      yield* saveThreadSelection(sql, SUCCESSOR, APPROVED);
      yield* toggle(service, false, revisionOf(yield* stored()));
      assert.isFalse((yield* stored())?.enabled);
    }),
  ),
);

it.effect("an unarmed task keeps saving any model", () =>
  withService(({ service, stored }) =>
    Effect.gen(function* () {
      yield* service.upsert(wake(SUCCESSOR, VERIFIED));
      yield* edit(service, { ...wake(SUCCESSOR, APPROVED), expectedRevision: revisionOf(yield* stored()) });
      yield* edit(service, wake(SUCCESSOR, NEWER));
      assert.deepStrictEqual((yield* stored())?.modelSelection, NEWER);
    }),
  ),
);

// Review: moveThreadTasks changed the project without moving the revision.
it.effect("a project move takes a fresh revision, so an older conditional save cannot undo it", () =>
  withService(({ service, stored }) =>
    Effect.gen(function* () {
      yield* service.upsert(wake(SUCCESSOR, VERIFIED));
      const before = revisionOf(yield* stored());
      const promoted = ProjectId.make("project:promoted");
      yield* service.moveThreadTasks({ threadIds: [SUCCESSOR], projectId: promoted });
      assert.isAbove(revisionOf(yield* stored()), before);
      assert.strictEqual(
        yield* refusal(edit(service, { ...wake(SUCCESSOR, APPROVED), expectedRevision: before })),
        "revision-mismatch",
      );
      assert.strictEqual((yield* stored())?.projectId, promoted);
    }),
  ),
);

// Review: deleting and recreating a task with the same id reused revision zero.
it.effect("a task recreated under the same id never reuses a revision", () =>
  withService(({ service, stored }) =>
    Effect.gen(function* () {
      yield* service.upsert(wake(SUCCESSOR, VERIFIED));
      const first = revisionOf(yield* stored());
      yield* toggle(service, false, first);
      const second = revisionOf(yield* stored());
      yield* service.delete({ id: WAKE });
      // A conditional write to a missing task creates nothing.
      assert.strictEqual(
        yield* refusal(edit(service, { ...wake(SUCCESSOR, APPROVED), expectedRevision: second })),
        "revision-mismatch",
      );
      assert.strictEqual(yield* refusal(toggle(service, true, second)), "revision-mismatch");
      assert.isUndefined(yield* stored());
      yield* service.upsert(wake(SUCCESSOR, NEWER, false));
      const recreated = revisionOf(yield* stored());
      assert.isAbove(recreated, second);
      for (const old of [0, first, second]) {
        assert.strictEqual(
          yield* refusal(edit(service, { ...wake(SUCCESSOR, APPROVED), expectedRevision: old })),
          "revision-mismatch",
        );
        assert.strictEqual(yield* refusal(toggle(service, true, old)), "revision-mismatch");
      }
      const row = yield* stored();
      assert.deepStrictEqual([row?.enabled, row?.modelSelection, revisionOf(row)], [false, NEWER, recreated]);
    }),
  ),
);
