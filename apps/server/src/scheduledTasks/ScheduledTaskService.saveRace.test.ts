import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { expect, it } from "@effect/vitest";
import { ScheduledTaskUpsertInput, ThreadId } from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";
import * as TestClock from "effect/testing/TestClock";

import * as ThreadLaunchService from "../orchestration-v2/ThreadLaunchService.ts";
import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ManagedProjectFolders from "../project/ManagedProjectFolders.ts";
import * as Scheduler from "../scheduling/Scheduler.ts";
import * as SecretRequests from "../secrets/SecretRequests.ts";
import * as ScheduledTaskService from "./ScheduledTaskService.ts";

const decode = Schema.decodeUnknownEffect(ScheduledTaskUpsertInput);
const prior = ThreadId.make("fixture-original-thread");
const current = ThreadId.make("fixture-edited-thread");
const dueAt = DateTime.makeZonedUnsafe(
  { year: 2026, month: 12, day: 7, hour: 9, minute: 15, second: 0, millisecond: 0 },
  { timeZone: DateTime.zoneMakeLocal(), adjustForTimeZone: true },
);
const due = DateTime.toEpochMillis(dueAt);
const tomorrow = DateTime.toEpochMillis(DateTime.add(dueAt, { days: 1 }));
const isoAt = (millis: number) => DateTime.formatIso(DateTime.makeUnsafe(millis));

const setup = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  let beforeSave: Effect.Effect<void> | undefined;
  const interceptedSql = new Proxy(sql, {
    get(target, key, receiver) {
      if (key !== "withTransaction") return Reflect.get(target, key, receiver);
      const withTransaction: typeof sql.withTransaction = (body) => {
        const hold = beforeSave;
        beforeSave = undefined;
        return hold === undefined
          ? sql.withTransaction(body)
          : hold.pipe(Effect.andThen(sql.withTransaction(body)));
      };
      return withTransaction;
    },
  });

  const pauseSave = Effect.gen(function* () {
    const started = yield* Deferred.make<void>();
    const resume = yield* Deferred.make<void>();
    beforeSave = Deferred.succeed(started, undefined).pipe(Effect.andThen(Deferred.await(resume)));
    return { started: Deferred.await(started), resume: Deferred.succeed(resume, undefined) };
  });

  const sent: Array<{ threadId: string; commandId: string }> = [];
  const poll = yield* Deferred.make<Effect.Effect<void>>();
  const dependencies = Layer.mergeAll(
    NodeCrypto.layer,
    Layer.succeed(SqlClient.SqlClient, interceptedSql),
    Layer.mock(Scheduler.Scheduler)({
      register: <E, R>(name: string, runDueWork: Effect.Effect<void, E, R>) =>
        name === "scheduled-tasks"
          ? Effect.context<R>().pipe(
              Effect.flatMap((context) =>
                Deferred.succeed(
                  poll,
                  runDueWork.pipe(Effect.provideContext(context), Effect.orDie),
                ),
              ),
              Effect.asVoid,
            )
          : Effect.void,
    }),
    Layer.mock(ThreadLaunchService.ThreadLaunchService)({}),
    Layer.mock(ThreadManagementService.ThreadManagementService)({
      sendToThread: (input) =>
        Effect.sync(() => {
          sent.push({ threadId: input.threadId, commandId: input.commandId });
          return {} as never;
        }),
    }),
    Layer.mock(ManagedProjectFolders.ManagedProjectFolders)({ namedProjectsRoot: "/projects" }),
    Layer.mock(SecretRequests.SecretRequests)({}),
  );

  const settings = yield* decode({
    id: "scheduled-task:save-race",
    title: "Daily review",
    prompt: "Review the open work.",
    enabled: true,
    schedule: { type: "fixed_time", timeOfDay: "09:15" },
    projectId: "schedule-race-fixture",
    threadId: prior,
    workspaceStrategy: { type: "root" },
    modelSelection: { instanceId: "codex", model: "gpt-6.2-sol" },
    runtimeMode: "approval-required",
    interactionMode: "default",
    creationSource: "mcp",
  });
  return {
    settings,
    pauseSave,
    sent,
    poll: Deferred.await(poll).pipe(Effect.flatten),
    layer: ScheduledTaskService.layer.pipe(Layer.provide(dependencies)),
  };
});

it.effect("does not dispatch a completed occurrence again after a concurrent save", () =>
  Effect.gen(function* () {
    const { settings, pauseSave, sent, poll, layer } = yield* setup;
    yield* TestClock.setTime(due - 1_000);
    yield* Effect.gen(function* () {
      const service = yield* ScheduledTaskService.ScheduledTaskService;
      const otherSettings = yield* decode({
        ...settings,
        id: "scheduled-task:unrelated-fixture",
        enabled: false,
      });
      const other = (yield* service.upsert(otherSettings)).task;
      const created = (yield* service.upsert(settings)).task;
      const findCreated = service
        .list()
        .pipe(Effect.map(({ tasks }) => tasks.find(({ id }) => id === created.id)));
      const edit = {
        ...settings,
        id: created.id,
        threadId: current,
        schedule: { type: "fixed_time", timeOfDay: "9:15" } as const,
        expectedRevision: created.revision!,
        requireExisting: true,
      };
      expect(created.nextRunAt).toBe(isoAt(due));

      const save = yield* pauseSave;
      const writing = yield* service.upsert(edit).pipe(Effect.forkChild);
      yield* save.started;
      yield* TestClock.setTime(due);
      yield* poll;
      const completed = yield* findCreated;
      expect(sent.map(({ threadId }) => threadId)).toEqual([prior]);
      expect(completed?.nextRunAt).toBe(isoAt(tomorrow));
      expect(completed?.revision).toBe(created.revision);

      yield* save.resume;
      const edited = (yield* Fiber.join(writing)).task;
      yield* TestClock.setTime(due + 5_000);
      yield* poll;
      expect.soft(sent.map(({ threadId }) => threadId)).toEqual([prior]);
      expect(edited).toEqual({
        ...completed,
        threadId: current,
        schedule: edit.schedule,
        revision: edited.revision,
        updatedAt: edited.updatedAt,
      });
      expect(edited.revision).toBeGreaterThan(created.revision!);
      expect(yield* findCreated).toEqual(edited);
      expect((yield* service.list()).tasks.find(({ id }) => id === other.id)).toEqual(other);
      expect((yield* service.upsert(edit).pipe(Effect.flip)).rejection).toBe("revision-mismatch");
      expect(yield* findCreated).toEqual(edited);

      yield* TestClock.setTime(tomorrow);
      yield* poll;
      expect(sent.map(({ threadId }) => threadId)).toEqual([prior, current]);
      expect(new Set(sent.map(({ commandId }) => commandId)).size).toBe(2);
    }).pipe(Effect.provide(layer));
  }).pipe(Effect.provide(SqlitePersistence.layerMemory)),
);

const interval = (everyMs: number) => ({ type: "interval", everyMs }) as const;
const initial = { schedule: interval(60_000), enabled: true };
const slower = { ...initial, schedule: interval(120_000) };
const disabled = { ...initial, enabled: false };

it.effect.each([
  {
    name: "a matching schedule",
    before: initial,
    concurrent: slower,
    edit: slower,
    offset: 130_000,
  },
  {
    name: "a different schedule",
    before: initial,
    concurrent: slower,
    edit: initial,
    offset: 65_000,
  },
  {
    name: "a matching enabled state",
    before: disabled,
    concurrent: initial,
    edit: initial,
    offset: 70_000,
  },
  {
    name: "a different enabled state",
    before: initial,
    concurrent: disabled,
    edit: initial,
    offset: 65_000,
  },
])(
  "uses the saved clock when it finds $name during the write",
  ({ before, concurrent, edit, offset }) =>
    Effect.gen(function* () {
      const { settings, pauseSave, layer } = yield* setup;
      const now = due;
      yield* TestClock.setTime(now);
      yield* Effect.gen(function* () {
        const service = yield* ScheduledTaskService.ScheduledTaskService;
        yield* service.upsert({ ...settings, ...before });
        yield* TestClock.setTime(now + 5_000);

        const save = yield* pauseSave;
        const writing = yield* service.upsert({ ...settings, ...edit }).pipe(Effect.forkChild);
        yield* save.started;
        yield* TestClock.setTime(now + 10_000);
        yield* service.upsert({ ...settings, ...concurrent });
        yield* save.resume;

        const { task } = yield* Fiber.join(writing);
        expect(task).toMatchObject({
          ...edit,
          nextRunAt: isoAt(now + offset),
        });
      }).pipe(Effect.provide(layer));
    }).pipe(Effect.provide(SqlitePersistence.layerMemory)),
);
