import { assert, it } from "@effect/vitest";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

import { runMigrations } from "../Migrations.ts";

const layer = it.layer(NodeSqliteClient.layer({ filename: ":memory:" }));

// A build from before 077 can run on a migrated database after a rollback. It writes schedules
// without knowing the revision. These statements are the writers of T3 #11 at a0cac080, minus
// columns that do not matter here: its full-row save, its toggle, its project move, its delete,
// and its run bookkeeping.
const olderBuild = (sql: SqlClient.SqlClient) => ({
  save: (id: string, fields: { enabled: number; threadId: string | null; model: string }) => sql`
    INSERT INTO scheduled_tasks (
      task_id, title, prompt, enabled, schedule_json, project_id, thread_id, workspace_strategy_json,
      model_selection_json, runtime_mode, interaction_mode, created_by, creation_source, created_at,
      updated_at, next_run_at, last_run_at, last_run_status, last_run_error, run_count,
      webhook_token, webhook_secret
    )
    SELECT ${id}, 'Wake', 'Wake the seat', ${fields.enabled}, '{"type":"interval","everyMs":60000}',
      'project-1', ${fields.threadId}, '{"type":"root"}', ${fields.model}, 'full-access', 'default',
      'user', 'web', '2026-11-01T00:00:00.000Z', '2026-12-03T00:00:00.000Z', NULL, NULL, 'never',
      NULL, 0, NULL, NULL
    ON CONFLICT (task_id) DO UPDATE SET
      title = excluded.title,
      prompt = excluded.prompt,
      enabled = excluded.enabled,
      schedule_json = excluded.schedule_json,
      project_id = excluded.project_id,
      thread_id = excluded.thread_id,
      workspace_strategy_json = excluded.workspace_strategy_json,
      model_selection_json = excluded.model_selection_json,
      runtime_mode = excluded.runtime_mode,
      interaction_mode = excluded.interaction_mode,
      creation_source = excluded.creation_source,
      updated_at = excluded.updated_at,
      next_run_at = excluded.next_run_at
  `,
  toggle: (id: string, enabled: number) => sql`
    UPDATE scheduled_tasks
    SET enabled = ${enabled}, next_run_at = NULL, updated_at = '2026-12-03T01:00:00.000Z'
    WHERE task_id = ${id}
  `,
  move: (threadId: string, projectId: string) => sql`
    UPDATE scheduled_tasks SET project_id = ${projectId}
    WHERE project_id != ${projectId} AND thread_id IN (${threadId})
  `,
  remove: (id: string) => sql`DELETE FROM scheduled_tasks WHERE task_id = ${id}`,
  bookkeeping: (id: string) =>
    Effect.all([
      sql`UPDATE scheduled_tasks SET updated_at = '2026-12-03T02:00:00.000Z',
            last_run_at = '2026-12-03T02:00:00.000Z', last_run_webhook_delivery_id = NULL,
            last_run_status = 'running', last_run_error = NULL WHERE task_id = ${id}`,
      sql`UPDATE scheduled_tasks SET updated_at = '2026-12-03T02:01:00.000Z',
            next_run_at = '2026-12-03T03:00:00.000Z', last_run_status = 'succeeded',
            last_run_error = NULL, run_count = run_count + 1 WHERE task_id = ${id}`,
      sql`UPDATE scheduled_tasks SET next_run_at = '2026-12-03T04:00:00.000Z',
            updated_at = '2026-12-03T02:02:00.000Z' WHERE task_id = ${id}`,
      sql`UPDATE scheduled_tasks SET webhook_token = 'rotated', updated_at = '2026-12-03T02:03:00.000Z'
            WHERE task_id = ${id}`,
    ]),
});

const guard = (sql: SqlClient.SqlClient, id: string) =>
  sql<{ readonly revision: number; readonly revision_required: number }>`
    SELECT revision, revision_required FROM scheduled_tasks WHERE task_id = ${id}
  `.pipe(Effect.map((rows) => rows[0]));

layer("077_ScheduledTaskRevision", (it) => {
  it.effect("keeps existing tasks, and older builds' settings writes still move the revision", () =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      yield* runMigrations({ toMigrationInclusive: 76 });
      const older = olderBuild(sql);
      yield* older.save("legacy", { enabled: 1, threadId: "thread-1", model: '{"model":"a"}' });
      yield* sql`UPDATE scheduled_tasks SET run_count = 41, last_run_status = 'succeeded' WHERE task_id = 'legacy'`;

      yield* runMigrations();

      const [legacy] = yield* sql<Record<string, unknown>>`
        SELECT enabled, thread_id, run_count, last_run_status, revision, revision_required
        FROM scheduled_tasks WHERE task_id = 'legacy'
      `;
      assert.deepStrictEqual(legacy, {
        enabled: 1,
        thread_id: "thread-1",
        run_count: 41,
        last_run_status: "succeeded",
        revision: 0,
        revision_required: 0,
      });

      // The new build arms the wake: a fresh revision from the clock, then the requirement.
      yield* sql`
        UPDATE scheduled_task_revision_clock SET value = value + 1 WHERE id = 1
      `;
      yield* sql`
        UPDATE scheduled_tasks
        SET revision = (SELECT value FROM scheduled_task_revision_clock WHERE id = 1),
            revision_required = 1
        WHERE task_id = 'legacy'
      `;
      const armed = yield* guard(sql, "legacy");
      assert.deepStrictEqual(armed, { revision: 1, revision_required: 1 });

      // Rolled back: run bookkeeping and token rotation leave the revision alone.
      yield* older.bookkeeping("legacy");
      assert.deepStrictEqual(yield* guard(sql, "legacy"), armed);
      // A full-row save that changes nothing leaves it too.
      yield* older.save("legacy", { enabled: 1, threadId: "thread-1", model: '{"model":"a"}' });
      assert.deepStrictEqual(yield* guard(sql, "legacy"), armed);

      // Each settings change takes a fresh revision and keeps the arming.
      const seen = [armed!.revision];
      const expectFresh = Effect.fn("expectFresh")(function* (label: string) {
        const row = yield* guard(sql, "legacy");
        assert.isAbove(row!.revision, Math.max(...seen), label);
        assert.strictEqual(row!.revision_required, 1, label);
        seen.push(row!.revision);
      });
      yield* older.save("legacy", { enabled: 0, threadId: "thread-2", model: '{"model":"b"}' });
      yield* expectFresh("full-row save");
      yield* older.toggle("legacy", 1);
      yield* expectFresh("toggle");
      yield* older.move("thread-2", "project-2");
      yield* expectFresh("project move");

      // Deleted and recreated under the same id: never a revision an earlier read carried.
      yield* older.remove("legacy");
      yield* older.save("legacy", { enabled: 1, threadId: "thread-1", model: '{"model":"a"}' });
      const recreated = yield* guard(sql, "legacy");
      assert.isAbove(recreated!.revision, Math.max(0, ...seen));
      assert.strictEqual(recreated!.revision_required, 0);

      // The new build's own writes set the revision themselves; the triggers leave them alone.
      yield* sql`UPDATE scheduled_tasks SET enabled = 0, revision = 1000 WHERE task_id = 'legacy'`;
      assert.strictEqual((yield* guard(sql, "legacy"))!.revision, 1000);
    }),
  );
});
