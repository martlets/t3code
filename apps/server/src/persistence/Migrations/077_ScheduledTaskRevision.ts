import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

// revision moves on every settings write. Values come from one clock row, so a task id deleted and
// recreated never gets a revision an earlier client read. revision_required arms a managed wake:
// unconditional saves and toggles are refused.
//
// A build from before this migration can still run on the database after a rollback, and it writes
// schedules without knowing the revision. The two triggers keep the revision moving for it: a row
// inserted with revision 0 takes the next clock value, and a change to a settings column that left
// the revision as it was takes one too. So a read taken before a rollback stays stale after this
// build returns. Run bookkeeping, next_run_at, updated_at and webhook token columns are not settings
// and never move it. This build always sets the revision itself, so neither trigger fires for it.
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
  yield* sql`
    CREATE TRIGGER scheduled_tasks_revision_on_insert
    AFTER INSERT ON scheduled_tasks
    WHEN NEW.revision = 0
    BEGIN
      UPDATE scheduled_task_revision_clock SET value = value + 1 WHERE id = 1;
      UPDATE scheduled_tasks
      SET revision = (SELECT value FROM scheduled_task_revision_clock WHERE id = 1)
      WHERE task_id = NEW.task_id;
    END
  `;
  yield* sql`
    CREATE TRIGGER scheduled_tasks_revision_on_settings_update
    AFTER UPDATE ON scheduled_tasks
    WHEN NEW.revision = OLD.revision AND (
      NEW.title IS NOT OLD.title
      OR NEW.prompt IS NOT OLD.prompt
      OR NEW.enabled IS NOT OLD.enabled
      OR NEW.schedule_json IS NOT OLD.schedule_json
      OR NEW.project_id IS NOT OLD.project_id
      OR NEW.thread_id IS NOT OLD.thread_id
      OR NEW.workspace_strategy_json IS NOT OLD.workspace_strategy_json
      OR NEW.model_selection_json IS NOT OLD.model_selection_json
      OR NEW.runtime_mode IS NOT OLD.runtime_mode
      OR NEW.interaction_mode IS NOT OLD.interaction_mode
    )
    BEGIN
      UPDATE scheduled_task_revision_clock SET value = value + 1 WHERE id = 1;
      UPDATE scheduled_tasks
      SET revision = (SELECT value FROM scheduled_task_revision_clock WHERE id = 1)
      WHERE task_id = NEW.task_id;
    END
  `;
});
