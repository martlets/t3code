import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

// revision moves on every settings write. Values come from one clock row, so a task id deleted and
// recreated never gets a revision an earlier client read. revision_required arms a managed wake:
// unconditional saves and toggles are refused.
export default Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  yield* sql`ALTER TABLE scheduled_tasks ADD COLUMN revision INTEGER NOT NULL DEFAULT 0`;
  yield* sql`ALTER TABLE scheduled_tasks ADD COLUMN revision_required INTEGER NOT NULL DEFAULT 0`;
  yield* sql`
    CREATE TABLE scheduled_task_revision_clock (
      id INTEGER PRIMARY KEY CHECK (id = 1),
      value INTEGER NOT NULL
    )
  `;
  yield* sql`INSERT INTO scheduled_task_revision_clock (id, value) VALUES (1, 0)`;
});
