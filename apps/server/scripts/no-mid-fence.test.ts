// @effect-diagnostics nodeBuiltinImport:off -- Runs the host CLI on disposable SQLite files.
import * as NodeChildProcess from "node:child_process";
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";
import * as NodeSqlite from "node:sqlite";

import { afterEach, beforeEach, expect, it } from "vite-plus/test";

const script = NodePath.join(import.meta.dirname, "no-mid-fence.mjs");
let directory: string;
let databasePath: string;

const write = (sql: string) => {
  const db = new NodeSqlite.DatabaseSync(databasePath);
  try {
    db.exec(sql);
  } finally {
    db.close();
  }
};

const preflight = (path = databasePath) =>
  NodeChildProcess.spawnSync(process.execPath, [script, path], { encoding: "utf8" });

beforeEach(() => {
  directory = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t3-release-preflight-"));
  databasePath = NodePath.join(directory, "statev2.sqlite");
  write(`
    CREATE TABLE scheduled_tasks (enabled INTEGER, next_run_at TEXT, last_run_status TEXT);
    CREATE TABLE orchestration_v2_projection_threads (
      thread_id TEXT PRIMARY KEY, archived_at TEXT, deleted_at TEXT
    );
    CREATE TABLE orchestration_v2_projection_runs (status TEXT, completed_at TEXT);
    CREATE TABLE orchestration_v2_projection_runtime_requests (thread_id TEXT, status TEXT);
    CREATE TABLE orchestration_v2_effect_outbox (status TEXT, effect_type TEXT);
  `);
});

afterEach(() => {
  NodeFS.rmSync(directory, { recursive: true, force: true });
});

it("ignores pending requests on archived and deleted threads and reports the next enabled schedule", () => {
  write(`
    INSERT INTO orchestration_v2_projection_threads VALUES
      ('archived', '2026-12-03', NULL), ('deleted', NULL, '2026-12-03'), ('live', NULL, NULL);
    INSERT INTO orchestration_v2_projection_runtime_requests VALUES
      ('archived', 'pending'), ('archived', 'pending'), ('archived', 'pending'),
      ('archived', 'pending'), ('archived', 'pending'), ('archived', 'pending'),
      ('deleted', 'pending'), ('live', 'resolved');
    INSERT INTO scheduled_tasks VALUES
      (1, '2026-12-04T16:00:00Z', 'completed'), (0, '2026-12-03T12:00:00Z', NULL);
  `);
  const run = preflight();
  expect(run.status).toBe(0);
  expect(JSON.parse(run.stdout)).toEqual({
    clear: true,
    seatFences: 0,
    linkedLaunchReservations: 0,
    armedWakes: 0,
    runningSchedules: 0,
    unsettledRuns: 0,
    pendingRequests: 0,
    unsettledProviderEffects: 0,
    nextDue: "2026-12-04T16:00:00Z",
  });
  write(
    "UPDATE orchestration_v2_projection_threads SET archived_at = NULL WHERE thread_id = 'archived'",
  );
  const reopened = preflight();
  expect(reopened.status).toBe(3);
  expect(JSON.parse(reopened.stdout)).toMatchObject({ clear: false, pendingRequests: 6 });
});

it.each([
  ["live", "INSERT INTO orchestration_v2_projection_threads VALUES ('owner', NULL, NULL)"],
  ["missing", ""],
])("blocks a pending request with a %s owner", (_owner, createOwner) => {
  write(
    `${createOwner}; INSERT INTO orchestration_v2_projection_runtime_requests VALUES ('owner', 'pending')`,
  );
  const run = preflight();
  expect(run.status).toBe(3);
  expect(JSON.parse(run.stdout)).toMatchObject({ clear: false, pendingRequests: 1 });
});

it.each([
  [
    "seatFences",
    `CREATE TABLE orchestration_v2_thread_fences (thread_id TEXT, state TEXT);
     INSERT INTO orchestration_v2_thread_fences VALUES ('archived', 'retired')`,
  ],
  [
    "linkedLaunchReservations",
    `CREATE TABLE orchestration_v2_linked_delegation_reservations (parent_thread_id TEXT);
     INSERT INTO orchestration_v2_linked_delegation_reservations VALUES ('archived')`,
  ],
  [
    "armedWakes",
    `ALTER TABLE scheduled_tasks ADD COLUMN revision_required INTEGER;
     INSERT INTO scheduled_tasks VALUES (0, NULL, NULL, 1)`,
  ],
  ["runningSchedules", "INSERT INTO scheduled_tasks VALUES (0, NULL, 'running')"],
  ["unsettledRuns", "INSERT INTO orchestration_v2_projection_runs VALUES ('completed', NULL)"],
  [
    "unsettledRuns",
    "INSERT INTO orchestration_v2_projection_runs VALUES ('unknown', '2026-12-03')",
  ],
  [
    "unsettledProviderEffects",
    "INSERT INTO orchestration_v2_effect_outbox VALUES ('running', 'provider-runtime.continue')",
  ],
])("blocks on %s even when the only pending request is archived", (blocker, seed) => {
  write(`
    INSERT INTO orchestration_v2_projection_threads VALUES ('archived', '2026-12-03', NULL);
    INSERT INTO orchestration_v2_projection_runtime_requests VALUES ('archived', 'pending');
    ${seed};
  `);
  const run = preflight();
  expect(run.status).toBe(3);
  expect(JSON.parse(run.stdout)).toMatchObject({ clear: false, [blocker]: 1, pendingRequests: 0 });
});

it.each([
  ["missing owner table", "DROP TABLE orchestration_v2_projection_threads"],
  [
    "missing owner column",
    "ALTER TABLE orchestration_v2_projection_threads DROP COLUMN deleted_at",
  ],
  ["missing schedules table", "DROP TABLE scheduled_tasks"],
])("refuses to give a verdict with a %s", (_problem, changeSchema) => {
  write(changeSchema);
  const run = preflight();
  expect(run.status).toBe(1);
  expect(run.stdout).toBe("");
  expect(run.stderr).toContain("release preflight");
});

it("fails on a missing database without creating it", () => {
  const missingPath = NodePath.join(directory, "missing.sqlite");
  const run = preflight(missingPath);
  expect(run.status).toBe(1);
  expect(run.stdout).toBe("");
  expect(NodeFS.existsSync(missingPath)).toBe(false);
});

it("fails instead of reporting clear when the database is locked", () => {
  const writer = new NodeSqlite.DatabaseSync(databasePath);
  try {
    writer.exec("BEGIN EXCLUSIVE");
    const run = preflight();
    expect(run.status).toBe(1);
    expect(run.stdout).toBe("");
    expect(run.stderr).toContain("database is locked");
  } finally {
    writer.close();
  }
});
