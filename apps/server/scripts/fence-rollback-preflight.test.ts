// @effect-diagnostics nodeBuiltinImport:off -- Runs the script as the host would, in child processes on temporary files.
import * as NodeChildProcess from "node:child_process";
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

import { RunId, ThreadId } from "@t3tools/contracts";
import { assert, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import {
  ensureThreadAdmissionFenceTables,
  reserveLinkedDelegation,
} from "../src/orchestration-v2/ThreadAdmissionFence.ts";
import { runMigrations } from "../src/persistence/Migrations.ts";

const script = NodePath.join(import.meta.dirname, "fence-rollback-preflight.ts");

const preflight = (databasePath: string) => {
  const run = NodeChildProcess.spawnSync(process.execPath, [script, databasePath], {
    encoding: "utf8",
  });
  return { exit: run.status, report: JSON.parse(run.stdout || "{}") as Record<string, unknown> };
};

/** A database written by this build's own fence and reservation code. */
const database = <E>(
  write: Effect.Effect<void, E, SqlClient.SqlClient> = Effect.void,
): Effect.Effect<string> =>
  Effect.gen(function* () {
    const directory = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "fence-preflight-"));
    const databasePath = NodePath.join(directory, "statev2.sqlite");
    yield* Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      yield* sql`PRAGMA journal_mode = WAL`;
      yield* ensureThreadAdmissionFenceTables(sql);
      yield* write;
    }).pipe(Effect.provide(NodeSqliteClient.layer({ filename: databasePath })), Effect.orDie);
    return databasePath;
  });

// A reservation needs its parent's run to be the thread's active one, as the server records it.
const reserve = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  yield* runMigrations();
  yield* sql`
    INSERT INTO orchestration_v2_projection_runs
      (run_id, thread_id, ordinal, provider, status, requested_at, payload_json)
    VALUES ('run:engineer-root', 'thread:engineer-root', 1, 'codex', 'running',
      '2026-12-03T10:00:00Z', '{"rootNodeId":"node:engineer-root"}')
  `;
  yield* sql.withTransaction(
    reserveLinkedDelegation(sql, {
      commandId: "command:mcp:remote-delegate:lost",
      parentThreadId: ThreadId.make("thread:engineer-root"),
      parentRunId: RunId.make("run:engineer-root"),
      environmentId: "environment-box",
      linkGeneration: "peer-link-token-1",
      requestNamespace: "provider-session:engineer",
      launchJson: "{}",
    }),
  );
});

const fence = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  yield* sql`
    INSERT INTO orchestration_v2_thread_fences
      (thread_id, seat, generation, fence_id, state, created_at, updated_at)
    VALUES ('thread:engineer-root', 'System Engineer', 15, 'fence-1', 'drain_only', 'now', 'now')
  `;
});

it.effect("refuses a rollback while a linked launch is owed, even with no fence", () =>
  Effect.gen(function* () {
    const { exit, report } = preflight(yield* database(reserve));
    assert.equal(exit, 3);
    assert.equal(report.fenceRows, 0);
    assert.equal(report.reservationRows, 1);
  }),
);

it.effect("refuses a rollback while a fence exists", () =>
  Effect.gen(function* () {
    const { exit, report } = preflight(yield* database(fence));
    assert.equal(exit, 3);
    assert.equal(report.fenceRows, 1);
    assert.equal(report.reservationRows, 0);
  }),
);

it.effect("refuses a rollback while a wake requires schedule revisions", () =>
  Effect.gen(function* () {
    const path = yield* database(
      Effect.gen(function* () {
        const sql = yield* SqlClient.SqlClient;
        yield* sql`CREATE TABLE scheduled_tasks (task_id TEXT, thread_id TEXT, revision_required INTEGER)`;
        yield* sql`INSERT INTO scheduled_tasks VALUES ('wake', 'thread:engineer-root', 1)`;
      }),
    );
    const { exit, report } = preflight(path);
    assert.equal(exit, 3);
    assert.deepEqual([report.fenceRows, report.reservationRows, report.armedWakeRows], [0, 0, 1]);
  }),
);

it.effect("allows a rollback with no protected state, or a database from before this build", () =>
  Effect.gen(function* () {
    const empty = preflight(yield* database());
    assert.equal(empty.exit, 0);
    assert.deepEqual([empty.report.fenceRows, empty.report.reservationRows], [0, 0]);
    assert.isTrue(empty.report.writersStopped);

    const directory = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "fence-preflight-old-"));
    const old = NodePath.join(directory, "statev2.sqlite");
    NodeFS.writeFileSync(old, "");
    assert.equal(preflight(old).exit, 0);
  }),
);

it.effect("refuses while another process has the database open, however empty", () =>
  Effect.gen(function* () {
    const databasePath = yield* database();
    const holder = NodeChildProcess.spawn(
      process.execPath,
      [
        "-e",
        `const { DatabaseSync } = require("node:sqlite");
         const db = new DatabaseSync(process.argv[1]);
         db.prepare("SELECT 1").get();
         console.log("open");
         setInterval(() => {}, 1000);`,
        databasePath,
      ],
      { stdio: ["ignore", "pipe", "inherit"] },
    );
    try {
      yield* Effect.callback<void>((resume) => {
        holder.stdout.once("data", () => resume(Effect.void));
      });
      const { exit, report } = preflight(databasePath);
      assert.equal(exit, 4);
      assert.isFalse(report.writersStopped);
    } finally {
      holder.kill();
    }
    yield* Effect.callback<void>((resume) => {
      if (holder.exitCode !== null || holder.signalCode !== null) return resume(Effect.void);
      holder.once("exit", () => resume(Effect.void));
    });
    assert.equal(preflight(databasePath).exit, 0);
  }),
);
