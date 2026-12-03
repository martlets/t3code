#!/usr/bin/env node
// @effect-diagnostics nodeBuiltinImport:off -- Runs with a bare node on the host, against a stopped server's database.
// Rollback below the fence floor needs no fence, linked launch reservation or armed wake, read in one
// write transaction while no process of this user has the database open. Run as the server's
// user with writers stopped through the swap: `node fence-rollback-preflight.ts <statev2.sqlite>`.
// Exit 0 clear, 3 rows block (listed), 4 a writer may be live, 2 usage.
import * as NodeFS from "node:fs";
import * as NodePath from "node:path";
import * as NodeSqlite from "node:sqlite";

const FENCES = "orchestration_v2_thread_fences";
const RESERVATIONS = "orchestration_v2_linked_delegation_reservations";

const report = (line: string) => process.stdout.write(`${line}\n`);

interface OpenFiles {
  /** This user's other processes with the database or a journal file open. */
  readonly holders: ReadonlyArray<number>;
  /** This user's processes that hide their open files, such as gpg-agent; reported, not refused. */
  readonly uninspectable: ReadonlyArray<number>;
}

/** Undefined when this host has no /proc to read. */
const openFiles = (databasePath: string): OpenFiles | undefined => {
  const uid = process.getuid?.();
  if (uid === undefined) return undefined;
  const targets = new Set(["", "-wal", "-shm", "-journal"].map((suffix) => databasePath + suffix));
  let pids: ReadonlyArray<string>;
  try {
    pids = NodeFS.readdirSync("/proc").filter((entry) => /^\d+$/.test(entry));
  } catch {
    return undefined;
  }
  const holders: Array<number> = [];
  const uninspectable: Array<number> = [];
  for (const pid of pids) {
    if (Number(pid) === process.pid) continue;
    let fds: ReadonlyArray<string>;
    try {
      // Other users' processes cannot open this user's database unless they are root.
      if (NodeFS.statSync(`/proc/${pid}`).uid !== uid) continue;
      fds = NodeFS.readdirSync(`/proc/${pid}/fd`);
    } catch {
      if (NodeFS.existsSync(`/proc/${pid}`)) uninspectable.push(Number(pid));
      continue;
    }
    const holds = fds.some((fd) => {
      try {
        return targets.has(NodeFS.readlinkSync(`/proc/${pid}/fd/${fd}`));
      } catch {
        return false;
      }
    });
    if (holds) holders.push(Number(pid));
  }
  return { holders, uninspectable };
};

const main = (argv: ReadonlyArray<string>): number => {
  const [given] = argv;
  if (given === undefined || argv.length !== 1) {
    process.stderr.write("usage: fence-rollback-preflight.ts <statev2.sqlite>\n");
    return 2;
  }
  const databasePath = NodeFS.realpathSync(NodePath.resolve(given));
  const before = openFiles(databasePath);
  if (before === undefined || before.holders.length > 0) {
    report(JSON.stringify({ writersStopped: false, openFiles: before ?? "unknown" }));
    return 4;
  }
  const db = new NodeSqlite.DatabaseSync(databasePath);
  try {
    db.exec("PRAGMA busy_timeout = 0");
    try {
      db.exec("BEGIN IMMEDIATE");
    } catch (cause) {
      report(JSON.stringify({ writersStopped: false, lock: String(cause) }));
      return 4;
    }
    try {
      const hasTable = (name: string) =>
        db.prepare("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?").get(name) !==
        undefined;
      const fences = hasTable(FENCES)
        ? db.prepare(`SELECT thread_id, seat, generation, fence_id, state FROM ${FENCES}`).all()
        : [];
      const reservations = hasTable(RESERVATIONS)
        ? db
            .prepare(
              `SELECT command_id, parent_thread_id, environment_id, created_at FROM ${RESERVATIONS}`,
            )
            .all()
        : [];
      const armedWakes =
        db
          .prepare(
            "SELECT 1 FROM pragma_table_info('scheduled_tasks') WHERE name = 'revision_required'",
          )
          .get() !== undefined
          ? db
              .prepare("SELECT task_id, thread_id FROM scheduled_tasks WHERE revision_required = 1")
              .all()
          : [];
      // A process that opened the database since the first look would be a writer too.
      const after = openFiles(databasePath);
      const writersStopped = after !== undefined && after.holders.length === 0;
      report(
        JSON.stringify({
          writersStopped,
          fenceRows: fences.length,
          reservationRows: reservations.length,
          armedWakeRows: armedWakes.length,
          fences,
          reservations,
          armedWakes,
          ...(after === undefined || after.uninspectable.length === 0
            ? {}
            : { uninspectable: after.uninspectable }),
        }),
      );
      if (!writersStopped) return 4;
      return fences.length === 0 && reservations.length === 0 && armedWakes.length === 0 ? 0 : 3;
    } finally {
      db.exec("ROLLBACK");
    }
  } finally {
    db.close();
  }
};

process.exitCode = main(process.argv.slice(2));
