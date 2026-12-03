import * as NodeSqlite from "node:sqlite";

function readSnapshot(path) {
  const db = new NodeSqlite.DatabaseSync(path, { readOnly: true });
  try {
    db.exec("PRAGMA query_only = ON; PRAGMA busy_timeout = 0; BEGIN");
    const hasTable = (name) =>
      db.prepare("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?").get(name) !==
      undefined;
    const count = (query) => db.prepare(query).get().count;
    const hasRevision =
      db
        .prepare(
          "SELECT 1 FROM pragma_table_info('scheduled_tasks') WHERE name = 'revision_required'",
        )
        .get() !== undefined;

    const blockers = {
      seatFences: hasTable("orchestration_v2_thread_fences")
        ? count("SELECT COUNT(*) AS count FROM orchestration_v2_thread_fences")
        : 0,
      linkedLaunchReservations: hasTable("orchestration_v2_linked_delegation_reservations")
        ? count("SELECT COUNT(*) AS count FROM orchestration_v2_linked_delegation_reservations")
        : 0,
      armedWakes: hasRevision
        ? count("SELECT COUNT(*) AS count FROM scheduled_tasks WHERE revision_required = 1")
        : 0,
      runningSchedules: count(
        "SELECT COUNT(*) AS count FROM scheduled_tasks WHERE last_run_status = 'running'",
      ),
      unsettledRuns: count(`
        SELECT COUNT(*) AS count FROM orchestration_v2_projection_runs
        WHERE completed_at IS NULL OR status NOT IN ('completed','failed','cancelled','interrupted','rolled_back')
      `),
      pendingRequests: count(`
        SELECT COUNT(*) AS count
        FROM orchestration_v2_projection_runtime_requests AS request
        LEFT JOIN orchestration_v2_projection_threads AS owner ON owner.thread_id = request.thread_id
        WHERE request.status = 'pending' AND owner.archived_at IS NULL AND owner.deleted_at IS NULL
      `),
      unsettledProviderEffects: count(`
        SELECT COUNT(*) AS count FROM orchestration_v2_effect_outbox
        WHERE status IN ('pending','running') AND effect_type IN
          ('provider-turn.start','provider-turn.restart','provider-turn.steer','provider-runtime.continue')
      `),
    };
    const nextDue = db
      .prepare("SELECT MIN(next_run_at) AS time FROM scheduled_tasks WHERE enabled = 1")
      .get().time;
    return { clear: Object.values(blockers).every((count) => count === 0), ...blockers, nextDue };
  } finally {
    db.close();
  }
}

const [, , path, ...extra] = process.argv;
if (!path || extra.length > 0) {
  process.stderr.write("Usage: node no-mid-fence.mjs <statev2.sqlite>\n");
  process.exitCode = 2;
} else {
  try {
    const snapshot = readSnapshot(path);
    process.stdout.write(`${JSON.stringify(snapshot)}\n`);
    if (!snapshot.clear) process.exitCode = 3;
  } catch (cause) {
    process.stderr.write(`T3 release preflight failed: ${String(cause)}\n`);
    process.exitCode = 1;
  }
}
