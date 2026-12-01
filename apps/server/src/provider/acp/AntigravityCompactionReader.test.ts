// @effect-diagnostics nodeBuiltinImport:off - Tests exercise real node:sqlite WAL/locking/immutable controls and temp fixture files.
import * as NodeChildProcess from "node:child_process";
import * as NodeCrypto from "node:crypto";
import * as NodeFS from "node:fs";
import * as NodeFSP from "node:fs/promises";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";
import * as NodeSqlite from "node:sqlite";
import * as NodeURL from "node:url";
import * as NodeWorkerThreads from "node:worker_threads";

import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, describe, it, vi } from "@effect/vitest";
import * as Clock from "effect/Clock";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Option from "effect/Option";
import * as Schedule from "effect/Schedule";

import { fields } from "../Drivers/antigravityProtobuf.ts";
import { executeCompactionWorkerRequest } from "./antigravityCompactionReaderWorker.ts";
import {
  getAntigravityCompactionWorkerPoolStats,
  readAntigravityCompactions,
  shutdownAntigravityCompactionReaderPool,
  sweepStaleAntigravityCompactionSnapshotDirs,
  waitForAntigravityCompactionWorkersDrained,
} from "./AntigravityCompactionReader.ts";

const VALID_UUID_1 = "11111111-2222-4333-8444-555555555555";
const VALID_UUID_2 = "aaaaaaaa-bbbb-4ccc-9ddd-eeeeeeeeeeee";

function protoVarint(value: number): number[] {
  const bytes: number[] = [];
  let n = value;
  do {
    const byte = n % 128;
    n = Math.floor(n / 128);
    bytes.push(byte + (n > 0 ? 128 : 0));
  } while (n > 0);
  return bytes;
}

function protoNumber(field: number, value: number): number[] {
  return [...protoVarint(field * 8), ...protoVarint(value)];
}

function protoBytes(field: number, payload: readonly number[]): number[] {
  return [...protoVarint(field * 8 + 2), ...protoVarint(payload.length), ...payload];
}

function protoTimestamp(epochSeconds: number, nanos = 0): number[] {
  return [...protoNumber(1, epochSeconds), ...(nanos > 0 ? protoNumber(2, nanos) : [])];
}

function makeStepMetadata(options: {
  readonly createdSec?: number;
  readonly startedSec?: number;
  readonly completedSec?: number;
  readonly uncachedInput?: number;
  readonly cachedInput?: number;
}): Uint8Array {
  const bytes: number[] = [];
  if (options.createdSec !== undefined) {
    bytes.push(...protoBytes(1, protoTimestamp(options.createdSec, 250_000_000)));
  }
  if (options.completedSec !== undefined) {
    bytes.push(...protoBytes(8, protoTimestamp(options.completedSec, 500_000_000)));
  }
  if (options.uncachedInput !== undefined || options.cachedInput !== undefined) {
    const usage: number[] = [];
    if (options.uncachedInput !== undefined) usage.push(...protoNumber(2, options.uncachedInput));
    if (options.cachedInput !== undefined) usage.push(...protoNumber(5, options.cachedInput));
    bytes.push(...protoBytes(9, usage));
  }
  if (options.startedSec !== undefined) {
    bytes.push(...protoBytes(32, protoTimestamp(options.startedSec, 100_000_000)));
  }
  return new Uint8Array(bytes);
}

const makeProfileFixture = Effect.fn("AntigravityCompactionReaderTest.makeProfileFixture")(
  function* (sessionId: string) {
    const fs = yield* FileSystem.FileSystem;
    const profileDir = yield* fs.makeTempDirectoryScoped({ prefix: "ag-compaction-reader-" });
    const convDir = NodePath.join(profileDir, "antigravity-acp", "conversations");
    yield* Effect.tryPromise(() => NodeFSP.mkdir(convDir, { recursive: true }));
    const dbPath = NodePath.join(convDir, `${sessionId}.db`);
    return { profileDir, dbPath };
  },
);

function createStepsSchema(db: NodeSqlite.DatabaseSync): void {
  db.exec(`
    PRAGMA journal_mode = WAL;
    CREATE TABLE steps (
      idx INTEGER PRIMARY KEY,
      step_type INTEGER NOT NULL DEFAULT 0,
      status INTEGER NOT NULL DEFAULT 0,
      metadata BLOB,
      error_details BLOB,
      step_payload BLOB
    );
    CREATE INDEX idx_steps_step_type ON steps(step_type);
  `);
}

describe("antigravityProtobuf", () => {
  it("rejects corrupt, truncated, oversized, and invalid wire protobuf payloads", () => {
    // Truncated varint
    assert.throws(() => fields(new Uint8Array([0x08, 0x80])));
    // Truncated length-delimited field
    assert.throws(() => fields(new Uint8Array([0x0a, 0x10, 0x01, 0x02])));
    // Invalid wire type 3 (start group)
    assert.throws(() => fields(new Uint8Array([0x0b])));
    // Field number 0
    assert.throws(() => fields(new Uint8Array([0x00, 0x01])));
    // Exceeds maxBytes bound
    assert.throws(() => fields(new Uint8Array(64), { maxBytes: 16 }));
    // Exceeds maxFields bound
    const repeated = new Uint8Array(40);
    for (let i = 0; i < 40; i += 2) {
      repeated[i] = 0x08;
      repeated[i + 1] = 0x01;
    }
    assert.throws(() => fields(repeated, { maxFields: 5 }));
  });
});

describe("AntigravityCompactionReader", () => {
  it.effect(
    "applies exact status matrix and excludes error_details and non-checkpoint step types",
    () =>
      Effect.gen(function* () {
        const { profileDir, dbPath } = yield* makeProfileFixture(VALID_UUID_1);
        const db = new NodeSqlite.DatabaseSync(dbPath);
        try {
          createStepsSchema(db);
          const insert = db.prepare(
            "INSERT INTO steps (idx, step_type, status, metadata, error_details, step_payload) VALUES (?, ?, ?, ?, ?, ?)",
          );
          const meta1 = makeStepMetadata({
            createdSec: 1_795_900_000,
            startedSec: 1_795_900_001,
            completedSec: 1_795_900_045,
            uncachedInput: 4_000,
            cachedInput: 250_000,
          });
          const meta2 = makeStepMetadata({
            createdSec: 1_795_901_000,
            completedSec: 1_795_901_030,
            uncachedInput: 3_000,
            cachedInput: 260_000,
          });
          // Non-checkpoint step types must be ignored.
          for (const [idx, stepType] of [
            [10, 14],
            [11, 15],
            [12, 21],
            [13, 38],
            [14, 101],
            [15, 132],
          ] as const) {
            insert.run(idx, stepType, 3, meta1, null, null);
          }
          // Completed checkpoints: status 5 (CLEARED) and status 3 (DONE).
          insert.run(100, 23, 5, meta1, null, null);
          insert.run(200, 23, 3, meta2, null, null);
          // Rejected terminal checkpoints: INVALID(4), CANCELED(6), ERROR(7), INTERRUPTED(12).
          insert.run(210, 23, 4, meta1, null, null);
          insert.run(220, 23, 6, meta1, null, null);
          insert.run(230, 23, 7, meta1, new Uint8Array([1, 2, 3]), null);
          insert.run(240, 23, 12, meta1, null, null);
          // Status 3 with non-null error_details must also be rejected!
          insert.run(250, 23, 3, meta1, new Uint8Array([9, 9]), null);
        } finally {
          db.close();
        }

        const result = yield* readAntigravityCompactions({
          profileDirectory: profileDir,
          sessionId: VALID_UUID_1,
          afterStepIndex: -1,
        });
        assert.equal(result.state, "ok");
        if (result.state !== "ok") return;
        assert.equal(result.compactions.length, 2);
        assert.equal(result.nextTerminalStepIndex, 250);
        assert.equal(result.compactions[0]!.stepIndex, 100);
        assert.equal(result.compactions[0]!.nativeItemId, `${VALID_UUID_1}:checkpoint:100`);
        assert.equal(result.compactions[0]!.beforeTokenCount, 254_000);
        assert.equal(DateTime.toEpochMillis(result.compactions[0]!.startedAt), 1_795_900_001_100);
        assert.equal(DateTime.toEpochMillis(result.compactions[0]!.completedAt), 1_795_900_045_500);
        assert.equal(result.compactions[1]!.stepIndex, 200);
        assert.equal(result.compactions[1]!.nativeItemId, `${VALID_UUID_1}:checkpoint:200`);
        assert.equal(result.compactions[1]!.beforeTokenCount, 263_000);
      }).pipe(Effect.provide(NodeServices.layer), Effect.scoped),
  );

  it.effect(
    "holds watermark strictly below RUNNING checkpoints and handles 2->3 and 3->5 transitions cleanly",
    () =>
      Effect.gen(function* () {
        const { profileDir, dbPath } = yield* makeProfileFixture(VALID_UUID_1);
        const db = new NodeSqlite.DatabaseSync(dbPath);
        try {
          createStepsSchema(db);
          const meta = makeStepMetadata({
            createdSec: 1_795_902_000,
            completedSec: 1_795_902_040,
            uncachedInput: 2_500,
            cachedInput: 240_000,
          });
          db.prepare(
            "INSERT INTO steps (idx, step_type, status, metadata) VALUES (?, 23, ?, ?)",
          ).run(180, 3, meta);
          // In-flight RUNNING checkpoint at idx = 500
          db.prepare(
            "INSERT INTO steps (idx, step_type, status, metadata) VALUES (?, 23, ?, ?)",
          ).run(500, 2, null);

          const scan1 = yield* readAntigravityCompactions({
            profileDirectory: profileDir,
            sessionId: VALID_UUID_1,
            afterStepIndex: -1,
          });
          assert.equal(scan1.state, "ok");
          if (scan1.state !== "ok") return;
          assert.deepEqual(
            scan1.compactions.map((c) => c.stepIndex),
            [180],
          );
          assert.equal(scan1.nextTerminalStepIndex, 180);

          // Flip 500 from RUNNING(2) -> DONE(3)
          db.prepare("UPDATE steps SET status = 3, metadata = ? WHERE idx = 500").run(meta);

          const scan2 = yield* readAntigravityCompactions({
            profileDirectory: profileDir,
            sessionId: VALID_UUID_1,
            afterStepIndex: scan1.nextTerminalStepIndex,
          });
          assert.equal(scan2.state, "ok");
          if (scan2.state !== "ok") return;
          assert.deepEqual(
            scan2.compactions.map((c) => c.stepIndex),
            [500],
          );
          assert.equal(scan2.nextTerminalStepIndex, 500);

          // Later Antigravity prunes payload and flips 500 from DONE(3) -> CLEARED(5)
          db.prepare("UPDATE steps SET status = 5 WHERE idx = 500").run();

          const scan3 = yield* readAntigravityCompactions({
            profileDirectory: profileDir,
            sessionId: VALID_UUID_1,
            afterStepIndex: scan2.nextTerminalStepIndex,
          });
          assert.equal(scan3.state, "ok");
          if (scan3.state !== "ok") return;
          assert.equal(scan3.compactions.length, 0);
          assert.equal(scan3.nextTerminalStepIndex, 500);

          // Full replay from -1 yields identical fields with zero churn
          const replay = yield* readAntigravityCompactions({
            profileDirectory: profileDir,
            sessionId: VALID_UUID_1,
            afterStepIndex: -1,
          });
          assert.equal(replay.state, "ok");
          if (replay.state !== "ok") return;
          assert.deepEqual(replay.compactions[1], scan2.compactions[0]);
        } finally {
          db.close();
        }
      }).pipe(Effect.provide(NodeServices.layer), Effect.scoped),
  );

  it.effect(
    "rejects empty non-null error_details blobs/strings and pins watermark below RUNNING rows even when error_details is non-null",
    () =>
      Effect.gen(function* () {
        const { profileDir, dbPath } = yield* makeProfileFixture(VALID_UUID_1);
        const db = new NodeSqlite.DatabaseSync(dbPath);
        try {
          createStepsSchema(db);
          const meta1 = makeStepMetadata({
            createdSec: 1_795_903_000,
            completedSec: 1_795_903_010,
            uncachedInput: 1_000,
            cachedInput: 200_000,
          });
          const meta2 = makeStepMetadata({
            createdSec: 1_795_903_100,
            completedSec: 1_795_903_120,
            uncachedInput: 2_000,
            cachedInput: 210_000,
          });
          const meta3 = makeStepMetadata({
            createdSec: 1_795_903_200,
            completedSec: 1_795_903_220,
            uncachedInput: 3_000,
            cachedInput: 220_000,
          });

          const insert = db.prepare(
            "INSERT INTO steps (idx, step_type, status, metadata, error_details) VALUES (?, 23, ?, ?, ?)",
          );
          // Step 1: DONE with empty non-null Uint8Array(0) error_details -> MUST NOT qualify
          insert.run(1, 3, meta1, new Uint8Array(0));
          // Step 2: RUNNING with non-null error_details -> MUST still pin watermark at 1
          insert.run(2, 2, meta2, new Uint8Array([0x0a, 0x01, 0x01]));
          // Step 3: DONE with strict SQL NULL error_details -> qualifies on scan 1
          insert.run(3, 3, meta3, null);

          const scan1 = yield* readAntigravityCompactions({
            profileDirectory: profileDir,
            sessionId: VALID_UUID_1,
            afterStepIndex: -1,
          });
          assert.equal(scan1.state, "ok");
          if (scan1.state !== "ok") return;
          assert.deepEqual(
            scan1.compactions.map((c) => c.stepIndex),
            [3],
          );
          assert.equal(scan1.nextTerminalStepIndex, 1);

          // Track emitted nativeItemIds as reconciler/adapter consumers do.
          const emittedNativeIds = new Set(scan1.compactions.map((c) => c.nativeItemId));

          // Step 2 now finishes cleanly (DONE + error_details IS NULL)
          db.prepare("UPDATE steps SET status = 3, error_details = NULL WHERE idx = 2").run();

          const scan2 = yield* readAntigravityCompactions({
            profileDirectory: profileDir,
            sessionId: VALID_UUID_1,
            afterStepIndex: scan1.nextTerminalStepIndex,
          });
          assert.equal(scan2.state, "ok");
          if (scan2.state !== "ok") return;
          const newlyEmittedOnScan2 = scan2.compactions.filter(
            (c) => !emittedNativeIds.has(c.nativeItemId),
          );
          assert.deepEqual(
            newlyEmittedOnScan2.map((c) => c.stepIndex),
            [2],
          );
          assert.equal(scan2.nextTerminalStepIndex, 3);

          // Additional strict error_details IS NULL negative controls: Buffer.alloc(0) and ""
          insert.run(4, 3, meta1, Buffer.alloc(0));
          insert.run(5, 5, meta1, "");
          insert.run(6, 5, meta1, new Uint8Array(0));

          const scan3 = yield* readAntigravityCompactions({
            profileDirectory: profileDir,
            sessionId: VALID_UUID_1,
            afterStepIndex: scan2.nextTerminalStepIndex,
          });
          assert.equal(scan3.state, "ok");
          if (scan3.state !== "ok") return;
          assert.deepEqual(scan3.compactions, []);
          assert.equal(scan3.nextTerminalStepIndex, 6);
        } finally {
          db.close();
        }
      }).pipe(Effect.provide(NodeServices.layer), Effect.scoped),
  );

  it.effect(
    "sees uncheckpointed WAL frames under mode=ro while immutable=1 negative control misses them",
    () =>
      Effect.gen(function* () {
        const { profileDir, dbPath } = yield* makeProfileFixture(VALID_UUID_2);
        const writer = new NodeSqlite.DatabaseSync(dbPath);
        try {
          createStepsSchema(writer);
          writer.exec("PRAGMA wal_checkpoint(TRUNCATE);");
          writer.exec("PRAGMA wal_autocheckpoint = 0;");
          // Commit a new DONE checkpoint purely into the uncheckpointed -wal file.
          const meta = makeStepMetadata({
            createdSec: 1_795_905_000,
            completedSec: 1_795_905_025,
            uncachedInput: 5_000,
            cachedInput: 255_000,
          });
          writer
            .prepare("INSERT INTO steps (idx, step_type, status, metadata) VALUES (77, 23, 3, ?)")
            .run(meta);

          const walStat = yield* Effect.tryPromise(() => NodeFSP.stat(`${dbPath}-wal`));
          assert.isAbove(walStat.size, 0, "expected uncheckpointed WAL frames");

          // Negative control: immutable=1 misses the WAL frame.
          const immutableDb = new NodeSqlite.DatabaseSync(`file:${dbPath}?immutable=1`, {
            readOnly: true,
          });
          try {
            const immutableRows = immutableDb
              .prepare("SELECT idx FROM steps WHERE step_type = 23")
              .all();
            assert.equal(immutableRows.length, 0);
          } finally {
            immutableDb.close();
          }

          // Our reader MUST see the uncheckpointed WAL frame!
          const result = yield* readAntigravityCompactions({
            profileDirectory: profileDir,
            sessionId: VALID_UUID_2,
            afterStepIndex: -1,
          });
          assert.equal(result.state, "ok");
          if (result.state !== "ok") return;
          assert.deepEqual(
            result.compactions.map((c) => c.stepIndex),
            [77],
          );
          assert.equal(result.compactions[0]!.beforeTokenCount, 260_000);
        } finally {
          writer.close();
        }
      }).pipe(Effect.provide(NodeServices.layer), Effect.scoped),
  );

  it.effect(
    "returns unknown without throwing on invalid UUID, ENOENT, missing steps table, corrupt protobuf, corrupt DB, and SQLITE_BUSY",
    () =>
      Effect.gen(function* () {
        const { profileDir, dbPath } = yield* makeProfileFixture(VALID_UUID_1);

        // 1. Invalid UUID / path traversal
        for (const badId of [
          "../etc/passwd",
          "not-a-uuid",
          "11111111-2222-1333-8444-555555555555", // v1, not v4
          `${VALID_UUID_1}/../../secret`,
        ]) {
          const res = yield* readAntigravityCompactions({
            profileDirectory: profileDir,
            sessionId: badId,
            afterStepIndex: -1,
          });
          assert.deepEqual(res, { state: "unknown", reason: "invalid-session-uuid" });
        }

        // 2. ENOENT (DB file missing)
        const missing = yield* readAntigravityCompactions({
          profileDirectory: profileDir,
          sessionId: VALID_UUID_1,
          afterStepIndex: -1,
        });
        assert.deepEqual(missing, { state: "unknown", reason: "db-not-found" });

        // 3. Missing steps table
        const noStepsDb = new NodeSqlite.DatabaseSync(dbPath);
        noStepsDb.exec("CREATE TABLE other (id INTEGER PRIMARY KEY);");
        noStepsDb.close();
        const missingTable = yield* readAntigravityCompactions({
          profileDirectory: profileDir,
          sessionId: VALID_UUID_1,
          afterStepIndex: -1,
        });
        assert.deepEqual(missingTable, { state: "unknown", reason: "missing-steps-table" });

        // 4. Corrupt protobuf metadata
        yield* Effect.tryPromise(() => NodeFSP.rm(dbPath, { force: true }));
        const corruptMetaDb = new NodeSqlite.DatabaseSync(dbPath);
        createStepsSchema(corruptMetaDb);
        corruptMetaDb
          .prepare("INSERT INTO steps (idx, step_type, status, metadata) VALUES (1, 23, 3, ?)")
          .run(new Uint8Array([0x0a, 0x7f, 0x01])); // truncated length-delimited field
        corruptMetaDb.close();
        const corruptMeta = yield* readAntigravityCompactions({
          profileDirectory: profileDir,
          sessionId: VALID_UUID_1,
          afterStepIndex: -1,
        });
        assert.deepEqual(corruptMeta, { state: "unknown", reason: "corrupt-step-metadata" });

        // 5. SQLITE_BUSY (exclusive lock in rollback journal mode)
        yield* Effect.tryPromise(() => NodeFSP.rm(dbPath, { force: true }));
        yield* Effect.tryPromise(() => NodeFSP.rm(`${dbPath}-wal`, { force: true }));
        yield* Effect.tryPromise(() => NodeFSP.rm(`${dbPath}-shm`, { force: true }));
        const locker = new NodeSqlite.DatabaseSync(dbPath);
        try {
          locker.exec(
            "PRAGMA journal_mode = DELETE; CREATE TABLE steps (idx INTEGER PRIMARY KEY, step_type INTEGER, status INTEGER, metadata BLOB, error_details BLOB);",
          );
          locker.exec("BEGIN EXCLUSIVE; INSERT INTO steps VALUES (1, 23, 3, NULL, NULL);");
          const busy = yield* readAntigravityCompactions({
            profileDirectory: profileDir,
            sessionId: VALID_UUID_1,
            afterStepIndex: -1,
          });
          assert.equal(busy.state, "unknown");
          if (busy.state === "unknown") {
            assert.equal(busy.reason, "sqlite-busy");
          }
        } finally {
          locker.exec("ROLLBACK;");
          locker.close();
        }

        // 6. Corrupt non-SQLite file
        yield* Effect.tryPromise(() =>
          NodeFSP.writeFile(dbPath, Buffer.from("not a sqlite file!")),
        );
        const corruptFile = yield* readAntigravityCompactions({
          profileDirectory: profileDir,
          sessionId: VALID_UUID_1,
          afterStepIndex: -1,
        });
        assert.equal(corruptFile.state, "unknown");
      }).pipe(Effect.provide(NodeServices.layer), Effect.scoped),
  );

  it.effect("scans a 200k-row synthetic DB incrementally well under latency budget", () =>
    Effect.gen(function* () {
      const { profileDir, dbPath } = yield* makeProfileFixture(VALID_UUID_2);
      const db = new NodeSqlite.DatabaseSync(dbPath);
      try {
        createStepsSchema(db);
        const meta = makeStepMetadata({
          createdSec: 1_795_910_000,
          completedSec: 1_795_910_020,
          uncachedInput: 3_000,
          cachedInput: 250_000,
        });
        db.exec(`
          WITH RECURSIVE cnt(x) AS (
            SELECT 1
            UNION ALL
            SELECT x + 1 FROM cnt WHERE x < 200000
          )
          INSERT INTO steps (idx, step_type, status)
          SELECT x, CASE WHEN x % 25000 = 0 THEN 23 ELSE 14 END, 3 FROM cnt;
        `);
        db.prepare("UPDATE steps SET metadata = ? WHERE step_type = 23").run(meta);
      } finally {
        db.close();
      }

      const full = yield* readAntigravityCompactions({
        profileDirectory: profileDir,
        sessionId: VALID_UUID_2,
        afterStepIndex: -1,
      });
      assert.equal(full.state, "ok");
      if (full.state !== "ok") return;
      assert.equal(full.compactions.length, 8);
      assert.equal(full.nextTerminalStepIndex, 200_000);

      // Verify incremental watermark read skips all 200k rows and emits zero duplicates
      const incremental = yield* readAntigravityCompactions({
        profileDirectory: profileDir,
        sessionId: VALID_UUID_2,
        afterStepIndex: full.nextTerminalStepIndex,
      });
      assert.equal(incremental.state, "ok");
      if (incremental.state === "ok") {
        assert.equal(incremental.compactions.length, 0);
        assert.equal(incremental.nextTerminalStepIndex, full.nextTerminalStepIndex);
      }
      // Verify the indexed query plan uses idx_steps_step_type without a full table scan or temp sort
      const verifyDb = new NodeSqlite.DatabaseSync(dbPath, { readOnly: true });
      try {
        const planRows = verifyDb
          .prepare(
            "EXPLAIN QUERY PLAN SELECT idx, status, metadata, error_details FROM steps WHERE step_type = 23 AND idx > ? ORDER BY idx ASC LIMIT 128",
          )
          .all(full.nextTerminalStepIndex) as ReadonlyArray<{ readonly detail?: string }>;
        const planText = planRows.map((row) => row.detail ?? "").join(" ");
        assert.include(planText, "idx_steps_step_type");
        assert.notInclude(planText.toUpperCase(), "USE TEMP B-TREE");
      } finally {
        verifyDb.close();
      }
    }).pipe(Effect.provide(NodeServices.layer), Effect.scoped),
  );

  it.live(
    "enforces nested 250ms/350ms timeouts off-thread during a >=650ms SQLite stall without blocking the event loop and recovers cleanly on the same session",
    () =>
      Effect.gen(function* () {
        const { profileDir, dbPath } = yield* makeProfileFixture(VALID_UUID_1);

        // Calibrate a recursive CTE view so a real read-only node:sqlite query stalls for >=650ms.
        const probeDb = new NodeSqlite.DatabaseSync(":memory:");
        let targetIterations: number;
        try {
          const probeIterations = 500_000;
          const probeStart = yield* Clock.currentTimeMillis;
          probeDb
            .prepare(
              `WITH RECURSIVE slow(n) AS (
                 SELECT 1
                 UNION ALL
                 SELECT n + 1 FROM slow WHERE n < ?
               )
               SELECT COUNT(*) AS cnt FROM slow`,
            )
            .get(probeIterations);
          const probeEnd = yield* Clock.currentTimeMillis;
          const probeMs = Math.max(1, probeEnd - probeStart);
          targetIterations = Math.max(
            probeIterations,
            Math.ceil((probeIterations / probeMs) * 800),
          );
        } finally {
          probeDb.close();
        }

        const slowDb = new NodeSqlite.DatabaseSync(dbPath);
        try {
          slowDb.exec(`
            CREATE VIEW steps AS
            WITH RECURSIVE slow(n) AS (
              SELECT 1
              UNION ALL
              SELECT n + 1 FROM slow WHERE n < ${targetIterations}
            )
            SELECT 1 AS idx, 23 AS step_type, 3 AS status, NULL AS metadata, NULL AS error_details
            FROM (SELECT COUNT(*) FROM slow);
          `);
        } finally {
          slowDb.close();
        }

        // Warm the worker pool on a separate tiny DB so this assertion measures pure read timeout.
        const warmup = yield* makeProfileFixture(VALID_UUID_2);
        const warmDb = new NodeSqlite.DatabaseSync(warmup.dbPath);
        try {
          createStepsSchema(warmDb);
        } finally {
          warmDb.close();
        }
        const warmRes = yield* readAntigravityCompactions({
          profileDirectory: warmup.profileDir,
          sessionId: VALID_UUID_2,
          afterStepIndex: -1,
        });
        assert.equal(warmRes.state, "ok");

        // Track 20ms live event-loop timer ticks while the >=650ms SQLite query runs off-thread under nested 250ms/350ms timeouts.
        let eventLoopTicks = 0;
        const tickerFiber = yield* Effect.forkChild(
          Effect.repeat(
            Effect.sync(() => {
              eventLoopTicks += 1;
            }),
            // oxlint-disable-next-line t3code/no-real-time-wait-in-tests -- Intentionally verifies that real 20ms event-loop timers keep firing while a >=650ms SQLite stall runs off-thread.
            Schedule.spaced("20 millis"),
          ),
        );
        const startedAt = yield* Clock.currentTimeMillis;
        const outcome = yield* readAntigravityCompactions({
          profileDirectory: profileDir,
          sessionId: VALID_UUID_1,
          afterStepIndex: -1,
        }).pipe(
          Effect.timeoutOption(250),
          Effect.timeoutOption(350),
          Effect.ensuring(Fiber.interrupt(tickerFiber)),
        );
        const elapsedMs = (yield* Clock.currentTimeMillis) - startedAt;

        // Outer 350ms timeout must NOT fire (inner 250ms timeout must fire first and return None).
        assert.isTrue(Option.isSome(outcome));
        if (Option.isSome(outcome)) {
          assert.isTrue(Option.isNone(outcome.value));
        }
        assert.isAtLeast(elapsedMs, 220);
        assert.isBelow(elapsedMs, 400);
        // Main event loop stayed responsive throughout the off-thread SQLite stall.
        assert.isAtLeast(eventLoopTicks, 5);

        // Replace with a normal multi-page DB (256 checkpoint rows) for the SAME sessionId and verify immediate recovery.
        yield* Effect.tryPromise(() => NodeFSP.rm(dbPath, { force: true }));
        const recoveryDb = new NodeSqlite.DatabaseSync(dbPath);
        try {
          createStepsSchema(recoveryDb);
          recoveryDb.exec(`
            WITH RECURSIVE cnt(x) AS (
              SELECT 1
              UNION ALL
              SELECT x + 1 FROM cnt WHERE x < 256
            )
            INSERT INTO steps (idx, step_type, status, metadata, error_details)
            SELECT x, 23, 3, NULL, NULL FROM cnt;
          `);
        } finally {
          recoveryDb.close();
        }

        const recovered = yield* readAntigravityCompactions({
          profileDirectory: profileDir,
          sessionId: VALID_UUID_1,
          afterStepIndex: -1,
        });
        assert.equal(recovered.state, "ok");
        if (recovered.state === "ok") {
          assert.equal(recovered.compactions.length, 256);
          assert.equal(recovered.nextTerminalStepIndex, 256);
        }
      }).pipe(Effect.provide(NodeServices.layer), Effect.scoped),
  );

  it.live(
    "enforces hard 4-worker cap across 7 concurrent 250ms timeouts on stalled DBs, fails fast on saturation, and recovers cleanly to read 256 rows",
    () =>
      Effect.gen(function* () {
        // Wait for any terminating worker from prior tests to finish exiting so stats start clean.
        yield* waitForAntigravityCompactionWorkersDrained().pipe(Effect.timeoutOption(10_000));

        const fs = yield* FileSystem.FileSystem;
        const profileDir = yield* fs.makeTempDirectoryScoped({
          prefix: "t3-ag-compaction-cap-",
        });
        const convDir = NodePath.join(profileDir, "antigravity-acp", "conversations");
        yield* Effect.tryPromise(() => NodeFSP.mkdir(convDir, { recursive: true }));

        // Calibrate a stalled SQLite recursive CTE view to run >= 1,400 ms so all 4 workers
        // remain active simultaneously until their 250 ms timeout triggers SIGKILL.
        const probeDb = new NodeSqlite.DatabaseSync(":memory:");
        let targetIterations = 2_000_000;
        try {
          const probeIterations = 250_000;
          const probeStart = yield* Clock.currentTimeMillis;
          probeDb
            .prepare(
              `WITH RECURSIVE slow(n) AS (
                 SELECT 1
                 UNION ALL
                 SELECT n + 1 FROM slow WHERE n < ?
               )
               SELECT COUNT(*) AS cnt FROM slow`,
            )
            .get(probeIterations);
          const probeEnd = yield* Clock.currentTimeMillis;
          const probeMs = Math.max(1, probeEnd - probeStart);
          targetIterations = Math.max(
            probeIterations,
            Math.ceil((probeIterations / probeMs) * 1_600),
          );
        } finally {
          probeDb.close();
        }

        const sessionIds = Array.from(
          { length: 7 },
          (_, index) => `40000000-0000-4000-8000-00000000000${index + 1}`,
        );
        for (const sessionId of sessionIds) {
          const slowDb = new NodeSqlite.DatabaseSync(NodePath.join(convDir, `${sessionId}.db`));
          try {
            slowDb.exec(`
              CREATE VIEW steps AS
              WITH RECURSIVE slow(n) AS (
                SELECT 1
                UNION ALL
                SELECT n + 1 FROM slow WHERE n < ${targetIterations}
              )
              SELECT 1 AS idx, 23 AS step_type, 3 AS status, NULL AS metadata, NULL AS error_details
              FROM (SELECT COUNT(*) FROM slow);
            `);
          } finally {
            slowDb.close();
          }
        }

        let peakTotalWorkers = 0;
        let peakActiveOrTerminating = 0;

        // Fire 7 concurrent reads across 7 distinct stalled sessions: 4 occupy the bounded
        // child-process pool and hit the 250 ms timeout (triggering immediate SIGKILL), while
        // the extra 3 fail fast with `pool-saturated`.
        const results = yield* Effect.forEach(
          sessionIds,
          (sessionId) =>
            Effect.gen(function* () {
              const callStart = yield* Clock.currentTimeMillis;
              const outcome = yield* readAntigravityCompactions({
                profileDirectory: profileDir,
                sessionId,
                afterStepIndex: -1,
              }).pipe(Effect.timeoutOption(250));
              const callElapsedMs = (yield* Clock.currentTimeMillis) - callStart;
              const stats = getAntigravityCompactionWorkerPoolStats();
              peakTotalWorkers = Math.max(peakTotalWorkers, stats.totalWorkers);
              peakActiveOrTerminating = Math.max(
                peakActiveOrTerminating,
                stats.activeWorkers + stats.terminatingWorkers,
              );
              assert.isAtMost(stats.totalWorkers, stats.maxWorkers);
              assert.isBelow(callElapsedMs, 600);
              return { outcome, callElapsedMs };
            }),
          { concurrency: "unbounded" },
        );

        let timedOutCalls = 0;
        let poolSaturatedCalls = 0;
        for (const entry of results) {
          if (Option.isNone(entry.outcome)) {
            timedOutCalls += 1;
          } else if (
            entry.outcome.value.state === "unknown" &&
            entry.outcome.value.reason === "pool-saturated"
          ) {
            poolSaturatedCalls += 1;
            assert.isBelow(entry.callElapsedMs, 100);
          } else {
            assert.fail(
              `Expected 250ms timeout or pool-saturated on stalled DB, got ${JSON.stringify(entry.outcome.value)}`,
            );
          }
        }

        // Peak live + terminating workers MUST NEVER exceed MAX_WORKERS (4).
        assert.isAtMost(peakTotalWorkers, 4);
        assert.isAtMost(peakActiveOrTerminating, 4);
        assert.equal(timedOutCalls, 4);
        assert.equal(poolSaturatedCalls, 3);

        // SIGKILL tears down stalled SQLite children in milliseconds; pool drains immediately.
        const drainStart = yield* Clock.currentTimeMillis;
        const drained = yield* waitForAntigravityCompactionWorkersDrained().pipe(
          Effect.timeoutOption(5_000),
        );
        const drainElapsedMs = (yield* Clock.currentTimeMillis) - drainStart;
        assert.isTrue(Option.isSome(drained));
        assert.isBelow(drainElapsedMs, 500);
        assert.equal(getAntigravityCompactionWorkerPoolStats().terminatingWorkers, 0);

        // Replace with a normal 256-row multi-page DB and verify full recovery.
        const recoveryPath = NodePath.join(convDir, `${sessionIds[0]!}.db`);
        yield* Effect.tryPromise(() => NodeFSP.rm(recoveryPath, { force: true }));
        const recoveryDb = new NodeSqlite.DatabaseSync(recoveryPath);
        try {
          createStepsSchema(recoveryDb);
          recoveryDb.exec(`
            WITH RECURSIVE cnt(x) AS (
              SELECT 1
              UNION ALL
              SELECT x + 1 FROM cnt WHERE x < 256
            )
            INSERT INTO steps (idx, step_type, status, metadata, error_details)
            SELECT x, 23, 3, NULL, NULL FROM cnt;
          `);
        } finally {
          recoveryDb.close();
        }

        const recovered = yield* readAntigravityCompactions({
          profileDirectory: profileDir,
          sessionId: sessionIds[0]!,
          afterStepIndex: -1,
        });
        assert.equal(recovered.state, "ok");
        if (recovered.state === "ok") {
          assert.equal(recovered.compactions.length, 256);
          assert.equal(recovered.nextTerminalStepIndex, 256);
        }
      }).pipe(Effect.provide(NodeServices.layer), Effect.scoped),
  );

  it.live(
    "parent process exits naturally in < 300ms after a 250ms timeout on a >= 2500ms SQLite stall and leaves zero helper processes behind",
    () =>
      Effect.gen(function* () {
        const { profileDir, dbPath } = yield* makeProfileFixture(VALID_UUID_1);
        const healthyDbPath = NodePath.join(
          profileDir,
          "antigravity-acp",
          "conversations",
          `${VALID_UUID_2}.db`,
        );

        // Calibrate a stalled SQLite recursive CTE view to run >= 2,600 ms.
        const probeDb = new NodeSqlite.DatabaseSync(":memory:");
        let targetIterations = 4_000_000;
        try {
          const probeIterations = 250_000;
          const probeStart = yield* Clock.currentTimeMillis;
          probeDb
            .prepare(
              `WITH RECURSIVE slow(n) AS (
                 SELECT 1
                 UNION ALL
                 SELECT n + 1 FROM slow WHERE n < ?
               )
               SELECT COUNT(*) AS cnt FROM slow`,
            )
            .get(probeIterations);
          const probeEnd = yield* Clock.currentTimeMillis;
          const probeMs = Math.max(1, probeEnd - probeStart);
          targetIterations = Math.max(
            probeIterations,
            Math.ceil((probeIterations / probeMs) * 2_800),
          );
        } finally {
          probeDb.close();
        }

        const slowDb = new NodeSqlite.DatabaseSync(dbPath);
        try {
          slowDb.exec(`
            CREATE VIEW steps AS
            WITH RECURSIVE slow(n) AS (
              SELECT 1
              UNION ALL
              SELECT n + 1 FROM slow WHERE n < ${targetIterations}
            )
            SELECT 1 AS idx, 23 AS step_type, 3 AS status, NULL AS metadata, NULL AS error_details
            FROM (SELECT COUNT(*) FROM slow);
          `);
        } finally {
          slowDb.close();
        }

        const healthyDb = new NodeSqlite.DatabaseSync(healthyDbPath);
        try {
          createStepsSchema(healthyDb);
          healthyDb.exec(`
            INSERT INTO steps (idx, step_type, status, metadata, error_details)
            VALUES (7, 23, 3, NULL, NULL);
          `);
        } finally {
          healthyDb.close();
        }

        const clock = yield* Clock.Clock;
        const readerUrl = new URL("./AntigravityCompactionReader.ts", import.meta.url).href;
        const isPidAlive = (pid: number): boolean => {
          try {
            process.kill(pid, 0);
            return true;
          } catch (error) {
            return (error as NodeJS.ErrnoException)?.code !== "ESRCH";
          }
        };
        const waitForPidReaped = Effect.fnUntraced(function* (pid: number) {
          const deadline = (yield* Clock.currentTimeMillis) + 500;
          while (isPidAlive(pid)) {
            if ((yield* Clock.currentTimeMillis) >= deadline) {
              return false;
            }
            yield* Effect.callback<void>((resume) => {
              const handle = setImmediate(() => resume(Effect.void));
              return Effect.sync(() => clearImmediate(handle));
            });
          }
          return true;
        });

        const runChildExitProbe = (mode: "stalled" | "healthy") =>
          Effect.tryPromise(
            () =>
              new Promise<{
                readonly exitCode: number | null;
                readonly exitSignal: NodeJS.Signals | null;
                readonly postDoneExitMs: number;
                readonly workerPids: ReadonlyArray<number>;
                readonly markerPayload: Record<string, unknown>;
              }>((resolve, reject) => {
                const script =
                  mode === "stalled"
                    ? `
                      import * as Effect from "effect/Effect";
                      import * as Option from "effect/Option";
                      import {
                        getAntigravityCompactionWorkerPoolStats,
                        readAntigravityCompactions,
                      } from ${JSON.stringify(readerUrl)};

                      const observedPids = new Set();
                      const sampleTimer = setInterval(() => {
                        for (const pid of getAntigravityCompactionWorkerPoolStats().workerPids) {
                          observedPids.add(pid);
                        }
                      }, 25);
                      const outcome = await Effect.runPromise(
                        readAntigravityCompactions({
                          profileDirectory: process.argv[1],
                          sessionId: process.argv[2],
                          afterStepIndex: -1,
                        }).pipe(Effect.timeoutOption(250)),
                      );
                      clearInterval(sampleTimer);
                      for (const pid of getAntigravityCompactionWorkerPoolStats().workerPids) {
                        observedPids.add(pid);
                      }
                      process.stdout.write(
                        "PROBE_DONE " +
                          JSON.stringify({
                            timedOut: Option.isNone(outcome),
                            workerPids: Array.from(observedPids),
                          }) +
                          "\\n",
                      );
                      // Intentionally do NOT call process.exit(); let Node exit naturally.
                    `
                    : `
                      import * as Effect from "effect/Effect";
                      import {
                        getAntigravityCompactionWorkerPoolStats,
                        readAntigravityCompactions,
                      } from ${JSON.stringify(readerUrl)};

                      const result = await Effect.runPromise(
                        readAntigravityCompactions({
                          profileDirectory: process.argv[1],
                          sessionId: process.argv[2],
                          afterStepIndex: -1,
                        }),
                      );
                      const stats = getAntigravityCompactionWorkerPoolStats();
                      process.stdout.write(
                        "PROBE_DONE " +
                          JSON.stringify({
                            state: result.state,
                            idleWorkers: stats.idleWorkers,
                            workerPids: stats.workerPids,
                          }) +
                          "\\n",
                      );
                      // Intentionally do NOT call process.exit(); idle helper must NOT keep Node alive.
                    `;

                const childEnv: NodeJS.ProcessEnv = { ...process.env };
                delete childEnv.NODE_OPTIONS;
                const child = NodeChildProcess.spawn(
                  process.execPath,
                  [
                    "--input-type=module",
                    "-e",
                    script,
                    profileDir,
                    mode === "stalled" ? VALID_UUID_1 : VALID_UUID_2,
                  ],
                  {
                    cwd: NodePath.dirname(NodeURL.fileURLToPath(import.meta.url)),
                    stdio: ["ignore", "pipe", "pipe"],
                    env: childEnv,
                  },
                );

                let stdout = "";
                let stderr = "";
                let doneSeenAt: number | null = null;
                let markerPayload: Record<string, unknown> = {};

                child.stdout.setEncoding("utf8");
                child.stdout.on("data", (chunk: string) => {
                  stdout += chunk;
                  if (doneSeenAt === null) {
                    const match = stdout.match(/^PROBE_DONE (.+)$/m);
                    if (match) {
                      doneSeenAt = clock.currentTimeMillisUnsafe();
                      markerPayload = JSON.parse(match[1]!) as Record<string, unknown>;
                    }
                  }
                });
                child.stderr.setEncoding("utf8");
                child.stderr.on("data", (chunk: string) => {
                  stderr += chunk;
                });
                child.once("error", reject);
                child.once("exit", (exitCode, exitSignal) => {
                  if (doneSeenAt === null) {
                    reject(
                      new Error(
                        `Child probe (${mode}) exited before PROBE_DONE (code=${String(exitCode)}, signal=${String(exitSignal)}): ${stderr}`,
                      ),
                    );
                    return;
                  }
                  const postDoneExitMs = clock.currentTimeMillisUnsafe() - doneSeenAt;
                  const workerPids = Array.isArray(markerPayload.workerPids)
                    ? (markerPayload.workerPids as Array<number>)
                    : [];
                  resolve({
                    exitCode,
                    exitSignal,
                    postDoneExitMs,
                    workerPids,
                    markerPayload,
                  });
                });
              }),
          );

        // 1. Stalled >= 2,500 ms SQLite read under 250 ms timeout:
        //    Parent must exit naturally in < 300 ms (NOT 2.40-3.68 s) with zero helper leftovers.
        const stalledProbe = yield* runChildExitProbe("stalled");
        assert.equal(stalledProbe.exitCode, 0);
        assert.isNull(stalledProbe.exitSignal);
        assert.equal(stalledProbe.markerPayload.timedOut, true);
        assert.isAtLeast(stalledProbe.workerPids.length, 1);
        assert.isBelow(stalledProbe.postDoneExitMs, 300);

        for (const pid of stalledProbe.workerPids) {
          assert.isTrue(
            yield* waitForPidReaped(pid),
            `Helper PID ${pid} remained alive after stalled exit`,
          );
        }

        // 2. Healthy read leaving an idle warm helper in the pool:
        //    Idle helper must NOT hold the parent open, and process.once('exit') must kill it cleanly.
        const healthyProbe = yield* runChildExitProbe("healthy");
        assert.equal(healthyProbe.exitCode, 0);
        assert.isNull(healthyProbe.exitSignal);
        assert.equal(healthyProbe.markerPayload.state, "ok");
        assert.equal(healthyProbe.markerPayload.idleWorkers, 1);
        assert.isAtLeast(healthyProbe.workerPids.length, 1);
        assert.isBelow(healthyProbe.postDoneExitMs, 300);

        for (const pid of healthyProbe.workerPids) {
          assert.isTrue(
            yield* waitForPidReaped(pid),
            `Idle helper PID ${pid} remained alive after normal exit`,
          );
        }
      }).pipe(Effect.provide(NodeServices.layer), Effect.scoped),
  );
  it.effect(
    "creates zero -wal/-shm companion files across closed WAL, live WAL, uncheckpointed WAL without -shm, 0-byte -wal, and read-only dir in both source and worker paths",
    () =>
      Effect.gen(function* () {
        const metaA = makeStepMetadata({
          createdSec: 1_795_920_000,
          completedSec: 1_795_920_010,
          uncachedInput: 1_000,
          cachedInput: 140_000,
        });
        const metaB = makeStepMetadata({
          createdSec: 1_795_920_100,
          completedSec: 1_795_920_115,
          uncachedInput: 2_500,
          cachedInput: 250_000,
        });

        // 1. Cleanly closed WAL-mode DB (no -wal, no -shm): ZERO companion files created, .db mtime/size unchanged.
        const closedFixture = yield* makeProfileFixture(VALID_UUID_1);
        const closedDir = NodePath.dirname(closedFixture.dbPath);
        const closedWriter = new NodeSqlite.DatabaseSync(closedFixture.dbPath);
        try {
          closedWriter.exec("PRAGMA journal_mode = WAL;");
          createStepsSchema(closedWriter);
          closedWriter
            .prepare("INSERT INTO steps (idx, step_type, status, metadata) VALUES (11, 23, 3, ?)")
            .run(metaA);
        } finally {
          closedWriter.close();
        }
        // Confirm WAL-mode DB closed cleanly with zero companion files.
        const beforeClosedEntries = NodeFS.readdirSync(closedDir).sort();
        assert.deepEqual(beforeClosedEntries, [`${VALID_UUID_1}.db`]);
        const beforeClosedStat = NodeFS.statSync(closedFixture.dbPath);

        // 1a. Source child-process pool path
        const closedSourceRes = yield* readAntigravityCompactions({
          profileDirectory: closedFixture.profileDir,
          sessionId: VALID_UUID_1,
          afterStepIndex: -1,
        });
        assert.equal(closedSourceRes.state, "ok");
        if (closedSourceRes.state === "ok") {
          assert.deepEqual(
            closedSourceRes.compactions.map((c) => c.stepIndex),
            [11],
          );
        }
        assert.deepEqual(NodeFS.readdirSync(closedDir).sort(), beforeClosedEntries);
        assert.equal(NodeFS.statSync(closedFixture.dbPath).mtimeMs, beforeClosedStat.mtimeMs);
        assert.equal(NodeFS.statSync(closedFixture.dbPath).size, beforeClosedStat.size);

        // 1b. Direct worker path (exact code compiled into SEA T3_ANTIGRAVITY_COMPACTION_READER_WORKER=1)
        const closedWorkerRes = executeCompactionWorkerRequest({
          id: 1,
          dbPath: closedFixture.dbPath,
          afterStepIndex: -1,
        });
        assert.isTrue("rows" in closedWorkerRes);
        if ("rows" in closedWorkerRes) {
          assert.deepEqual(
            closedWorkerRes.rows.map((r) => r.idx),
            [11],
          );
        }
        assert.deepEqual(NodeFS.readdirSync(closedDir).sort(), beforeClosedEntries);
        assert.equal(NodeFS.statSync(closedFixture.dbPath).mtimeMs, beforeClosedStat.mtimeMs);
        assert.equal(NodeFS.statSync(closedFixture.dbPath).size, beforeClosedStat.size);

        // 1c. Read-only directory (0500) succeeds cleanly via immutable=1 without directory writes
        NodeFS.chmodSync(closedDir, 0o500);
        try {
          const roSourceRes = yield* readAntigravityCompactions({
            profileDirectory: closedFixture.profileDir,
            sessionId: VALID_UUID_1,
            afterStepIndex: -1,
          });
          assert.equal(roSourceRes.state, "ok");
          const roWorkerRes = executeCompactionWorkerRequest({
            id: 2,
            dbPath: closedFixture.dbPath,
            afterStepIndex: -1,
          });
          assert.isTrue("rows" in roWorkerRes);
        } finally {
          NodeFS.chmodSync(closedDir, 0o700);
        }

        // 1d. Empty 0-byte -wal without -shm: still treated under Case A (no -shm created!)
        const emptyWalPath = `${closedFixture.dbPath}-wal`;
        NodeFS.writeFileSync(emptyWalPath, Buffer.alloc(0));
        const beforeEmptyWalEntries = NodeFS.readdirSync(closedDir).sort();
        assert.deepEqual(beforeEmptyWalEntries, [`${VALID_UUID_1}.db`, `${VALID_UUID_1}.db-wal`]);
        const emptyWalSourceRes = yield* readAntigravityCompactions({
          profileDirectory: closedFixture.profileDir,
          sessionId: VALID_UUID_1,
          afterStepIndex: -1,
        });
        assert.equal(emptyWalSourceRes.state, "ok");
        const emptyWalWorkerRes = executeCompactionWorkerRequest({
          id: 3,
          dbPath: closedFixture.dbPath,
          afterStepIndex: -1,
        });
        assert.isTrue("rows" in emptyWalWorkerRes);
        assert.deepEqual(NodeFS.readdirSync(closedDir).sort(), beforeEmptyWalEntries);
        NodeFS.rmSync(emptyWalPath, { force: true });

        // 2. Live open WAL-mode DB with uncheckpointed WAL rows (-wal + -shm present):
        //    Sees ALL uncheckpointed rows immediately and leaves readdirSync unchanged.
        const liveFixture = yield* makeProfileFixture(VALID_UUID_2);
        const liveDir = NodePath.dirname(liveFixture.dbPath);
        const liveWriter = new NodeSqlite.DatabaseSync(liveFixture.dbPath);
        try {
          liveWriter.exec("PRAGMA journal_mode = WAL; PRAGMA wal_autocheckpoint = 0;");
          createStepsSchema(liveWriter);
          liveWriter
            .prepare("INSERT INTO steps (idx, step_type, status, metadata) VALUES (21, 23, 3, ?)")
            .run(metaA);
          liveWriter.exec("PRAGMA wal_checkpoint(FULL);");
          liveWriter
            .prepare("INSERT INTO steps (idx, step_type, status, metadata) VALUES (22, 23, 3, ?)")
            .run(metaB);

          const beforeLiveEntries = NodeFS.readdirSync(liveDir).sort();
          assert.deepEqual(beforeLiveEntries, [
            `${VALID_UUID_2}.db`,
            `${VALID_UUID_2}.db-shm`,
            `${VALID_UUID_2}.db-wal`,
          ]);

          const liveSourceRes = yield* readAntigravityCompactions({
            profileDirectory: liveFixture.profileDir,
            sessionId: VALID_UUID_2,
            afterStepIndex: -1,
          });
          assert.equal(liveSourceRes.state, "ok");
          if (liveSourceRes.state === "ok") {
            assert.deepEqual(
              liveSourceRes.compactions.map((c) => c.stepIndex),
              [21, 22],
            );
          }
          assert.deepEqual(NodeFS.readdirSync(liveDir).sort(), beforeLiveEntries);

          const liveWorkerRes = executeCompactionWorkerRequest({
            id: 4,
            dbPath: liveFixture.dbPath,
            afterStepIndex: -1,
          });
          assert.isTrue("rows" in liveWorkerRes);
          if ("rows" in liveWorkerRes) {
            assert.deepEqual(
              liveWorkerRes.rows.map((r) => r.idx),
              [21, 22],
            );
          }
          assert.deepEqual(NodeFS.readdirSync(liveDir).sort(), beforeLiveEntries);

          // 3. Uncheckpointed WAL-mode DB with non-empty -wal and NO -shm:
          //    Copy live .db and -wal into a separate fixture directory (no -shm).
          const noShmUuid = "bbbbbbbb-cccc-4ddd-8eee-ffffffffffff";
          const noShmFixture = yield* makeProfileFixture(noShmUuid);
          const noShmDir = NodePath.dirname(noShmFixture.dbPath);
          NodeFS.copyFileSync(liveFixture.dbPath, noShmFixture.dbPath);
          NodeFS.copyFileSync(`${liveFixture.dbPath}-wal`, `${noShmFixture.dbPath}-wal`);

          const beforeNoShmEntries = NodeFS.readdirSync(noShmDir).sort();
          assert.deepEqual(beforeNoShmEntries, [`${noShmUuid}.db`, `${noShmUuid}.db-wal`]);
          const beforeNoShmDbStat = NodeFS.statSync(noShmFixture.dbPath);
          const beforeNoShmWalStat = NodeFS.statSync(`${noShmFixture.dbPath}-wal`);
          assert.isAbove(beforeNoShmWalStat.size, 0);

          // 3a. Source child-process pool path sees ALL uncheckpointed WAL rows and creates ZERO -shm!
          const noShmSourceRes = yield* readAntigravityCompactions({
            profileDirectory: noShmFixture.profileDir,
            sessionId: noShmUuid,
            afterStepIndex: -1,
          });
          assert.equal(noShmSourceRes.state, "ok");
          if (noShmSourceRes.state === "ok") {
            assert.deepEqual(
              noShmSourceRes.compactions.map((c) => c.stepIndex),
              [21, 22],
            );
          }
          assert.deepEqual(NodeFS.readdirSync(noShmDir).sort(), beforeNoShmEntries);
          assert.equal(NodeFS.statSync(noShmFixture.dbPath).mtimeMs, beforeNoShmDbStat.mtimeMs);
          assert.equal(NodeFS.statSync(noShmFixture.dbPath).size, beforeNoShmDbStat.size);
          assert.equal(
            NodeFS.statSync(`${noShmFixture.dbPath}-wal`).mtimeMs,
            beforeNoShmWalStat.mtimeMs,
          );
          assert.equal(NodeFS.statSync(`${noShmFixture.dbPath}-wal`).size, beforeNoShmWalStat.size);

          // 3b. Direct worker path sees ALL uncheckpointed WAL rows and creates ZERO -shm!
          const noShmWorkerRes = executeCompactionWorkerRequest({
            id: 5,
            dbPath: noShmFixture.dbPath,
            afterStepIndex: -1,
          });
          assert.isTrue("rows" in noShmWorkerRes);
          if ("rows" in noShmWorkerRes) {
            assert.deepEqual(
              noShmWorkerRes.rows.map((r) => r.idx),
              [21, 22],
            );
          }
          assert.deepEqual(NodeFS.readdirSync(noShmDir).sort(), beforeNoShmEntries);
          assert.equal(NodeFS.statSync(noShmFixture.dbPath).mtimeMs, beforeNoShmDbStat.mtimeMs);
          assert.equal(NodeFS.statSync(noShmFixture.dbPath).size, beforeNoShmDbStat.size);
          assert.equal(
            NodeFS.statSync(`${noShmFixture.dbPath}-wal`).mtimeMs,
            beforeNoShmWalStat.mtimeMs,
          );
          assert.equal(NodeFS.statSync(`${noShmFixture.dbPath}-wal`).size, beforeNoShmWalStat.size);
        } finally {
          liveWriter.close();
        }
      }).pipe(Effect.provide(NodeServices.layer), Effect.scoped),
  );

  it.effect(
    "handles mid-read writer-close TOCTOU without recreating -wal or -shm in worker hooks and source pool",
    () =>
      Effect.gen(function* () {
        const metaA = makeStepMetadata({
          createdSec: 1_700_200_100,
          uncachedInput: 100_000,
          cachedInput: 5_000,
        });
        const metaB = makeStepMetadata({
          createdSec: 1_700_200_200,
          uncachedInput: 120_000,
          cachedInput: 6_000,
        });

        // 1. Direct worker paused right after header/WAL detection (before snapshot copy):
        //    Closing the last writer removes -wal/-shm; resuming must return all rows and recreate ZERO companions.
        const hookBeforeFixture = yield* makeProfileFixture(VALID_UUID_1);
        const hookBeforeDir = NodePath.dirname(hookBeforeFixture.dbPath);
        const writer1 = new NodeSqlite.DatabaseSync(hookBeforeFixture.dbPath);
        let writer1Closed = false;
        const closeWriter1 = () => {
          if (!writer1Closed) {
            writer1Closed = true;
            writer1.close();
          }
        };
        try {
          writer1.exec("PRAGMA journal_mode = WAL; PRAGMA wal_autocheckpoint = 0;");
          createStepsSchema(writer1);
          writer1
            .prepare("INSERT INTO steps (idx, step_type, status, metadata) VALUES (21, 23, 3, ?)")
            .run(metaA);
          writer1.exec("PRAGMA wal_checkpoint(FULL);");
          writer1
            .prepare("INSERT INTO steps (idx, step_type, status, metadata) VALUES (22, 23, 3, ?)")
            .run(metaB);
          assert.deepEqual(NodeFS.readdirSync(hookBeforeDir).sort(), [
            `${VALID_UUID_1}.db`,
            `${VALID_UUID_1}.db-shm`,
            `${VALID_UUID_1}.db-wal`,
          ]);

          const assignedSnap1 = NodePath.join(
            NodeOS.tmpdir(),
            `t3-ag-test-toctou-1-${process.pid}-${NodeCrypto.randomBytes(6).toString("hex")}`,
          );
          let hooked = false;
          const res1 = executeCompactionWorkerRequest(
            {
              id: 101,
              dbPath: hookBeforeFixture.dbPath,
              afterStepIndex: -1,
              snapshotDir: assignedSnap1,
            },
            {
              onBeforeWalSnapshot: () => {
                if (!hooked) {
                  hooked = true;
                  closeWriter1();
                  assert.deepEqual(NodeFS.readdirSync(hookBeforeDir).sort(), [
                    `${VALID_UUID_1}.db`,
                  ]);
                }
              },
            },
          );
          assert.isTrue(hooked, "expected onBeforeWalSnapshot hook to fire");
          assert.isTrue("rows" in res1);
          if ("rows" in res1) {
            assert.deepEqual(
              res1.rows.map((r) => r.idx),
              [21, 22],
            );
          }
          assert.deepEqual(NodeFS.readdirSync(hookBeforeDir).sort(), [`${VALID_UUID_1}.db`]);
          assert.isFalse(NodeFS.existsSync(assignedSnap1));
        } finally {
          closeWriter1();
        }

        // 2. Direct worker paused right between copying .db and copying -wal:
        //    Closing the last writer causes ENOENT on -wal copy; worker cleans snapshotDir,
        //    retries via ?immutable=1, returns all rows, and recreates ZERO companions.
        const hookMidFixture = yield* makeProfileFixture(VALID_UUID_2);
        const hookMidDir = NodePath.dirname(hookMidFixture.dbPath);
        const writer2 = new NodeSqlite.DatabaseSync(hookMidFixture.dbPath);
        let writer2Closed = false;
        const closeWriter2 = () => {
          if (!writer2Closed) {
            writer2Closed = true;
            writer2.close();
          }
        };
        try {
          writer2.exec("PRAGMA journal_mode = WAL; PRAGMA wal_autocheckpoint = 0;");
          createStepsSchema(writer2);
          writer2
            .prepare("INSERT INTO steps (idx, step_type, status, metadata) VALUES (31, 23, 3, ?)")
            .run(metaA);
          writer2.exec("PRAGMA wal_checkpoint(FULL);");
          writer2
            .prepare("INSERT INTO steps (idx, step_type, status, metadata) VALUES (32, 23, 3, ?)")
            .run(metaB);

          const assignedSnap2 = NodePath.join(
            NodeOS.tmpdir(),
            `t3-ag-test-toctou-2-${process.pid}-${NodeCrypto.randomBytes(6).toString("hex")}`,
          );
          let midHooked = false;
          const res2 = executeCompactionWorkerRequest(
            {
              id: 102,
              dbPath: hookMidFixture.dbPath,
              afterStepIndex: -1,
              snapshotDir: assignedSnap2,
            },
            {
              onBetweenDbAndWalCopy: () => {
                if (!midHooked) {
                  midHooked = true;
                  closeWriter2();
                  assert.deepEqual(NodeFS.readdirSync(hookMidDir).sort(), [`${VALID_UUID_2}.db`]);
                }
              },
            },
          );
          assert.isTrue(midHooked, "expected onBetweenDbAndWalCopy hook to fire");
          assert.isTrue("rows" in res2);
          if ("rows" in res2) {
            assert.deepEqual(
              res2.rows.map((r) => r.idx),
              [31, 32],
            );
          }
          assert.deepEqual(NodeFS.readdirSync(hookMidDir).sort(), [`${VALID_UUID_2}.db`]);
          assert.isFalse(NodeFS.existsSync(assignedSnap2));
        } finally {
          closeWriter2();
        }

        // 3. Source child-process pool with live WAL writer closed while worker is paused via SIGSTOP:
        //    Resuming via SIGCONT returns accurate rows and leaves ONLY .db in the directory.
        const poolUuid = "cccccccc-dddd-4eee-8fff-111111111111";
        const poolFixture = yield* makeProfileFixture(poolUuid);
        const poolDir = NodePath.dirname(poolFixture.dbPath);
        const warmFixture = yield* makeProfileFixture("dddddddd-eeee-4fff-8aaa-222222222222");
        const warmDb = new NodeSqlite.DatabaseSync(warmFixture.dbPath);
        try {
          createStepsSchema(warmDb);
        } finally {
          warmDb.close();
        }
        yield* readAntigravityCompactions({
          profileDirectory: warmFixture.profileDir,
          sessionId: "dddddddd-eeee-4fff-8aaa-222222222222",
          afterStepIndex: -1,
        });

        const writer3 = new NodeSqlite.DatabaseSync(poolFixture.dbPath);
        let writer3Closed = false;
        const closeWriter3 = () => {
          if (!writer3Closed) {
            writer3Closed = true;
            writer3.close();
          }
        };
        const trySignalPid = (pid: number, signal: NodeJS.Signals): boolean => {
          try {
            process.kill(pid, signal);
            return true;
          } catch {
            return false;
          }
        };
        const pausedPids: Array<number> = [];
        try {
          writer3.exec("PRAGMA journal_mode = WAL; PRAGMA wal_autocheckpoint = 0;");
          createStepsSchema(writer3);
          writer3.exec("CREATE TABLE pad (id INTEGER PRIMARY KEY, blob BLOB);");
          const padBlob = Buffer.alloc(64 * 1024, 0x41);
          const padStmt = writer3.prepare("INSERT INTO pad (id, blob) VALUES (?, ?)");
          for (let i = 0; i < 64; i += 1) {
            padStmt.run(i, padBlob);
          }
          writer3
            .prepare("INSERT INTO steps (idx, step_type, status, metadata) VALUES (41, 23, 3, ?)")
            .run(metaA);
          writer3.exec("PRAGMA wal_checkpoint(FULL);");
          writer3
            .prepare("INSERT INTO steps (idx, step_type, status, metadata) VALUES (42, 23, 3, ?)")
            .run(metaB);
          assert.deepEqual(NodeFS.readdirSync(poolDir).sort(), [
            `${poolUuid}.db`,
            `${poolUuid}.db-shm`,
            `${poolUuid}.db-wal`,
          ]);

          const fiber = yield* Effect.forkChild(
            readAntigravityCompactions({
              profileDirectory: poolFixture.profileDir,
              sessionId: poolUuid,
              afterStepIndex: -1,
            }),
          );
          for (const pid of getAntigravityCompactionWorkerPoolStats().workerPids) {
            if (trySignalPid(pid, "SIGSTOP")) {
              pausedPids.push(pid);
            }
          }
          closeWriter3();
          assert.deepEqual(NodeFS.readdirSync(poolDir).sort(), [`${poolUuid}.db`]);
          for (const pid of pausedPids.splice(0)) {
            trySignalPid(pid, "SIGCONT");
          }
          const poolRes = yield* Fiber.join(fiber);
          assert.equal(poolRes.state, "ok");
          if (poolRes.state === "ok") {
            assert.deepEqual(
              poolRes.compactions.map((c) => c.stepIndex),
              [41, 42],
            );
          }
          assert.deepEqual(NodeFS.readdirSync(poolDir).sort(), [`${poolUuid}.db`]);
        } finally {
          for (const pid of pausedPids) {
            trySignalPid(pid, "SIGCONT");
          }
          closeWriter3();
        }
      }).pipe(Effect.provide(NodeServices.layer), Effect.scoped),
  );

  it.effect(
    "keeps live WAL -shm, -wal, and .db bytes 100% immutable across source pool and worker reads",
    () =>
      Effect.gen(function* () {
        const sha256File = (filePath: string): string =>
          NodeCrypto.createHash("sha256").update(NodeFS.readFileSync(filePath)).digest("hex");

        const metaA = makeStepMetadata({
          createdSec: 1_700_300_100,
          uncachedInput: 91_000,
          cachedInput: 3_000,
        });
        const metaB = makeStepMetadata({
          createdSec: 1_700_300_200,
          uncachedInput: 92_000,
          cachedInput: 4_000,
        });

        const liveFixture = yield* makeProfileFixture(VALID_UUID_1);
        const liveDir = NodePath.dirname(liveFixture.dbPath);
        const walPath = `${liveFixture.dbPath}-wal`;
        const shmPath = `${liveFixture.dbPath}-shm`;
        const liveWriter = new NodeSqlite.DatabaseSync(liveFixture.dbPath);
        try {
          liveWriter.exec("PRAGMA journal_mode = WAL; PRAGMA wal_autocheckpoint = 0;");
          createStepsSchema(liveWriter);
          liveWriter
            .prepare("INSERT INTO steps (idx, step_type, status, metadata) VALUES (51, 23, 3, ?)")
            .run(metaA);
          liveWriter.exec("PRAGMA wal_checkpoint(FULL);");
          liveWriter
            .prepare("INSERT INTO steps (idx, step_type, status, metadata) VALUES (52, 23, 3, ?)")
            .run(metaB);

          // 1. Live WAL with non-empty -wal + -shm present
          const beforeEntries = NodeFS.readdirSync(liveDir).sort();
          assert.deepEqual(beforeEntries, [
            `${VALID_UUID_1}.db`,
            `${VALID_UUID_1}.db-shm`,
            `${VALID_UUID_1}.db-wal`,
          ]);
          const beforeDbHash = sha256File(liveFixture.dbPath);
          const beforeWalHash = sha256File(walPath);
          const beforeShmHash = sha256File(shmPath);
          assert.isAbove(NodeFS.statSync(walPath).size, 0);

          const sourceRes = yield* readAntigravityCompactions({
            profileDirectory: liveFixture.profileDir,
            sessionId: VALID_UUID_1,
            afterStepIndex: -1,
          });
          assert.equal(sourceRes.state, "ok");
          if (sourceRes.state === "ok") {
            assert.deepEqual(
              sourceRes.compactions.map((c) => c.stepIndex),
              [51, 52],
            );
          }
          assert.deepEqual(NodeFS.readdirSync(liveDir).sort(), beforeEntries);
          assert.equal(sha256File(liveFixture.dbPath), beforeDbHash);
          assert.equal(sha256File(walPath), beforeWalHash);
          assert.equal(sha256File(shmPath), beforeShmHash);

          const assignedSnap = NodePath.join(
            NodeOS.tmpdir(),
            `t3-ag-test-shm-immut-${process.pid}-${NodeCrypto.randomBytes(6).toString("hex")}`,
          );
          const workerResWithSnap = executeCompactionWorkerRequest({
            id: 201,
            dbPath: liveFixture.dbPath,
            afterStepIndex: -1,
            snapshotDir: assignedSnap,
          });
          assert.isTrue("rows" in workerResWithSnap);
          if ("rows" in workerResWithSnap) {
            assert.deepEqual(
              workerResWithSnap.rows.map((r) => r.idx),
              [51, 52],
            );
          }
          assert.isFalse(NodeFS.existsSync(assignedSnap));
          assert.deepEqual(NodeFS.readdirSync(liveDir).sort(), beforeEntries);
          assert.equal(sha256File(liveFixture.dbPath), beforeDbHash);
          assert.equal(sha256File(walPath), beforeWalHash);
          assert.equal(sha256File(shmPath), beforeShmHash);

          // Standalone worker invocation (snapshotDir omitted -> fallback mkdtemp cleaned up)
          const workerResFallback = executeCompactionWorkerRequest({
            id: 202,
            dbPath: liveFixture.dbPath,
            afterStepIndex: -1,
          });
          assert.isTrue("rows" in workerResFallback);
          if ("rows" in workerResFallback) {
            assert.deepEqual(
              workerResFallback.rows.map((r) => r.idx),
              [51, 52],
            );
          }
          assert.deepEqual(NodeFS.readdirSync(liveDir).sort(), beforeEntries);
          assert.equal(sha256File(liveFixture.dbPath), beforeDbHash);
          assert.equal(sha256File(walPath), beforeWalHash);
          assert.equal(sha256File(shmPath), beforeShmHash);

          // 2. Live WAL with 0-byte -wal (after TRUNCATE checkpoint) + -shm still present
          liveWriter.exec("PRAGMA wal_checkpoint(TRUNCATE);");
          assert.equal(NodeFS.statSync(walPath).size, 0);
          const truncDbHash = sha256File(liveFixture.dbPath);
          const truncWalHash = sha256File(walPath);
          const truncShmHash = sha256File(shmPath);

          const truncSourceRes = yield* readAntigravityCompactions({
            profileDirectory: liveFixture.profileDir,
            sessionId: VALID_UUID_1,
            afterStepIndex: -1,
          });
          assert.equal(truncSourceRes.state, "ok");
          if (truncSourceRes.state === "ok") {
            assert.deepEqual(
              truncSourceRes.compactions.map((c) => c.stepIndex),
              [51, 52],
            );
          }
          assert.equal(sha256File(liveFixture.dbPath), truncDbHash);
          assert.equal(sha256File(walPath), truncWalHash);
          assert.equal(sha256File(shmPath), truncShmHash);

          const truncWorkerRes = executeCompactionWorkerRequest({
            id: 203,
            dbPath: liveFixture.dbPath,
            afterStepIndex: -1,
          });
          assert.isTrue("rows" in truncWorkerRes);
          if ("rows" in truncWorkerRes) {
            assert.deepEqual(
              truncWorkerRes.rows.map((r) => r.idx),
              [51, 52],
            );
          }
          assert.equal(sha256File(liveFixture.dbPath), truncDbHash);
          assert.equal(sha256File(walPath), truncWalHash);
          assert.equal(sha256File(shmPath), truncShmHash);
        } finally {
          liveWriter.close();
        }
      }).pipe(Effect.provide(NodeServices.layer), Effect.scoped),
  );

  it.live(
    "cleans up parent-owned WAL snapshot directories after SIGKILL timeout with < 100ms parent exit and zero leftover temp files",
    () =>
      Effect.gen(function* () {
        const sha256File = (filePath: string): string =>
          NodeCrypto.createHash("sha256").update(NodeFS.readFileSync(filePath)).digest("hex");

        // Calibrate a stalled SQLite recursive CTE view to run >= 2,600 ms.
        const probeDb = new NodeSqlite.DatabaseSync(":memory:");
        let targetIterations = 4_000_000;
        try {
          const probeIterations = 250_000;
          const probeStart = yield* Clock.currentTimeMillis;
          probeDb
            .prepare(
              `WITH RECURSIVE slow(n) AS (
                 SELECT 1
                 UNION ALL
                 SELECT n + 1 FROM slow WHERE n < ?
               )
               SELECT COUNT(*) AS cnt FROM slow`,
            )
            .get(probeIterations);
          const probeEnd = yield* Clock.currentTimeMillis;
          const probeMs = Math.max(1, probeEnd - probeStart);
          targetIterations = Math.max(
            probeIterations,
            Math.ceil((probeIterations / probeMs) * 2_800),
          );
        } finally {
          probeDb.close();
        }

        // Create a live WAL DB with a stalled steps view and uncheckpointed rows in -wal (+ -shm).
        const liveWalFixture = yield* makeProfileFixture(VALID_UUID_1);
        const liveWalDir = NodePath.dirname(liveWalFixture.dbPath);
        const warmDbPath = NodePath.join(liveWalDir, `${VALID_UUID_2}.db`);
        const warmDb = new NodeSqlite.DatabaseSync(warmDbPath);
        try {
          createStepsSchema(warmDb);
          warmDb.exec("INSERT INTO steps (idx, step_type, status) VALUES (1, 23, 3);");
        } finally {
          warmDb.close();
        }

        const liveWalWriter = new NodeSqlite.DatabaseSync(liveWalFixture.dbPath);
        try {
          liveWalWriter.exec("PRAGMA journal_mode = WAL; PRAGMA wal_autocheckpoint = 0;");
          liveWalWriter.exec("CREATE TABLE marker (id INTEGER PRIMARY KEY, val TEXT);");
          liveWalWriter.exec(`
            CREATE VIEW steps AS
            WITH RECURSIVE slow(n) AS (
              SELECT 1
              UNION ALL
              SELECT n + 1 FROM slow WHERE n < ${targetIterations}
            )
            SELECT 1 AS idx, 23 AS step_type, 3 AS status, NULL AS metadata, NULL AS error_details
            FROM (SELECT COUNT(*) FROM slow);
          `);
          liveWalWriter.exec("PRAGMA wal_checkpoint(FULL);");
          // Write committed uncheckpointed WAL frames so -wal size > 0.
          liveWalWriter.exec("INSERT INTO marker (id, val) VALUES (1, 'uncheckpointed-wal-row');");
          assert.isAbove(NodeFS.statSync(`${liveWalFixture.dbPath}-wal`).size, 0);

          // Copy .db and -wal into a separate WAL-only fixture directory (NO -shm).
          const walOnlyUuid = "eeeeeeee-ffff-4000-8111-222222222222";
          const walOnlyFixture = yield* makeProfileFixture(walOnlyUuid);
          const walOnlyDir = NodePath.dirname(walOnlyFixture.dbPath);
          const walOnlyWarmDbPath = NodePath.join(walOnlyDir, `${VALID_UUID_2}.db`);
          NodeFS.copyFileSync(warmDbPath, walOnlyWarmDbPath);
          NodeFS.copyFileSync(liveWalFixture.dbPath, walOnlyFixture.dbPath);
          NodeFS.copyFileSync(`${liveWalFixture.dbPath}-wal`, `${walOnlyFixture.dbPath}-wal`);

          const clock = yield* Clock.Clock;
          const readerUrl = new URL("./AntigravityCompactionReader.ts", import.meta.url).href;
          const isPidAlive = (pid: number): boolean => {
            try {
              process.kill(pid, 0);
              return true;
            } catch (error) {
              return (error as NodeJS.ErrnoException)?.code !== "ESRCH";
            }
          };
          const waitForPidReaped = Effect.fnUntraced(function* (pid: number) {
            const deadline = (yield* Clock.currentTimeMillis) + 2_000;
            while (isPidAlive(pid)) {
              if ((yield* Clock.currentTimeMillis) >= deadline) {
                return false;
              }
              yield* Effect.callback<void>((resume) => {
                const handle = setImmediate(() => resume(Effect.void));
                return Effect.sync(() => clearImmediate(handle));
              });
            }
            return true;
          });

          const runStalledWalSnapshotParentProbe = (profileDir: string, sessionId: string) =>
            Effect.promise(
              () =>
                new Promise<{
                  readonly exitCode: number | null;
                  readonly exitSignal: NodeJS.Signals | null;
                  readonly postDoneExitMs: number;
                  readonly parentPid: number;
                  readonly workerPids: ReadonlyArray<number>;
                  readonly snapshotRoot: string | null;
                  readonly timedOut: boolean;
                }>((resolve, reject) => {
                  const script = `
                    import * as Effect from "effect/Effect";
                    import * as Option from "effect/Option";
                    import {
                      getAntigravityCompactionWorkerPoolStats,
                      readAntigravityCompactions,
                    } from ${JSON.stringify(readerUrl)};

                    // Pre-warm the worker pool on a tiny healthy DB so the 250ms timeout hits mid-snapshot-query.
                    await Effect.runPromise(
                      readAntigravityCompactions({
                        profileDirectory: process.argv[1],
                        sessionId: ${JSON.stringify(VALID_UUID_2)},
                        afterStepIndex: -1,
                      }),
                    );

                    const observedPids = new Set();
                    let observedSnapshotRoot = getAntigravityCompactionWorkerPoolStats().snapshotRoot;
                    const sampleTimer = setInterval(() => {
                      const stats = getAntigravityCompactionWorkerPoolStats();
                      if (stats.snapshotRoot) observedSnapshotRoot = stats.snapshotRoot;
                      for (const pid of stats.workerPids) observedPids.add(pid);
                    }, 15);

                    const outcome = await Effect.runPromise(
                      readAntigravityCompactions({
                        profileDirectory: process.argv[1],
                        sessionId: process.argv[2],
                        afterStepIndex: -1,
                      }).pipe(Effect.timeoutOption(250)),
                    );
                    clearInterval(sampleTimer);
                    const finalStats = getAntigravityCompactionWorkerPoolStats();
                    if (finalStats.snapshotRoot) observedSnapshotRoot = finalStats.snapshotRoot;
                    for (const pid of finalStats.workerPids) observedPids.add(pid);

                    process.stdout.write(
                      "PROBE_DONE " +
                        JSON.stringify({
                          parentPid: process.pid,
                          timedOut: Option.isNone(outcome),
                          workerPids: Array.from(observedPids),
                          snapshotRoot: observedSnapshotRoot,
                        }) +
                        "\\n",
                    );
                    // Intentionally do NOT call process.exit(); let Node exit naturally after SIGKILL reap.
                  `;

                  const childEnv: NodeJS.ProcessEnv = { ...process.env };
                  delete childEnv.NODE_OPTIONS;
                  const child = NodeChildProcess.spawn(
                    process.execPath,
                    ["--input-type=module", "-e", script, profileDir, sessionId],
                    {
                      cwd: NodePath.dirname(NodeURL.fileURLToPath(import.meta.url)),
                      stdio: ["ignore", "pipe", "pipe"],
                      env: childEnv,
                    },
                  );

                  let stdout = "";
                  let stderr = "";
                  let doneSeenAt: number | null = null;
                  let payload: {
                    readonly parentPid: number;
                    readonly timedOut: boolean;
                    readonly workerPids: ReadonlyArray<number>;
                    readonly snapshotRoot: string | null;
                  } | null = null;

                  child.stdout.setEncoding("utf8");
                  child.stdout.on("data", (chunk: string) => {
                    stdout += chunk;
                    if (doneSeenAt === null) {
                      const match = stdout.match(/^PROBE_DONE (.+)$/m);
                      if (match) {
                        doneSeenAt = clock.currentTimeMillisUnsafe();
                        payload = JSON.parse(match[1]!) as {
                          readonly parentPid: number;
                          readonly timedOut: boolean;
                          readonly workerPids: ReadonlyArray<number>;
                          readonly snapshotRoot: string | null;
                        };
                      }
                    }
                  });
                  child.stderr.setEncoding("utf8");
                  child.stderr.on("data", (chunk: string) => {
                    stderr += chunk;
                  });
                  child.once("error", reject);
                  child.once("exit", (exitCode, exitSignal) => {
                    if (doneSeenAt === null || payload === null) {
                      reject(
                        new Error(
                          `WAL snapshot probe exited before PROBE_DONE (code=${String(exitCode)}, signal=${String(exitSignal)}): ${stderr}`,
                        ),
                      );
                      return;
                    }
                    resolve({
                      exitCode,
                      exitSignal,
                      postDoneExitMs: clock.currentTimeMillisUnsafe() - doneSeenAt,
                      parentPid: payload.parentPid,
                      workerPids: payload.workerPids,
                      snapshotRoot: payload.snapshotRoot,
                      timedOut: payload.timedOut,
                    });
                  });
                }),
            );

          // Case 1: Stalled WAL snapshot read WITH -shm present
          const liveBeforeEntries = NodeFS.readdirSync(liveWalDir).sort();
          const liveBeforeShmHash = sha256File(`${liveWalFixture.dbPath}-shm`);
          const liveBeforeWalHash = sha256File(`${liveWalFixture.dbPath}-wal`);
          const liveBeforeDbHash = sha256File(liveWalFixture.dbPath);

          const liveProbe = yield* runStalledWalSnapshotParentProbe(
            liveWalFixture.profileDir,
            VALID_UUID_1,
          );
          assert.equal(liveProbe.exitCode, 0);
          assert.isNull(liveProbe.exitSignal);
          assert.isTrue(liveProbe.timedOut);
          assert.isAtLeast(liveProbe.workerPids.length, 1);
          assert.isBelow(liveProbe.postDoneExitMs, 100);
          assert.isString(liveProbe.snapshotRoot);
          assert.isFalse(
            NodeFS.existsSync(liveProbe.snapshotRoot!),
            `Expected snapshot root ${liveProbe.snapshotRoot} to be removed before parent exit`,
          );
          const leftoverLive = NodeFS.readdirSync(NodeOS.tmpdir()).filter((name) =>
            name.startsWith(`t3-ag-wal-pool-${liveProbe.parentPid}-`),
          );
          assert.deepEqual(leftoverLive, []);
          for (const pid of liveProbe.workerPids) {
            assert.isTrue(yield* waitForPidReaped(pid), `Helper PID ${pid} remained alive`);
          }
          assert.deepEqual(NodeFS.readdirSync(liveWalDir).sort(), liveBeforeEntries);
          assert.equal(sha256File(liveWalFixture.dbPath), liveBeforeDbHash);
          assert.equal(sha256File(`${liveWalFixture.dbPath}-wal`), liveBeforeWalHash);
          assert.equal(sha256File(`${liveWalFixture.dbPath}-shm`), liveBeforeShmHash);

          // Case 2: Stalled WAL snapshot read WITHOUT -shm present (non-empty -wal only)
          const walOnlyBeforeEntries = NodeFS.readdirSync(walOnlyDir).sort();
          const walOnlyBeforeDbStat = NodeFS.statSync(walOnlyFixture.dbPath);
          const walOnlyBeforeWalStat = NodeFS.statSync(`${walOnlyFixture.dbPath}-wal`);

          const walOnlyProbe = yield* runStalledWalSnapshotParentProbe(
            walOnlyFixture.profileDir,
            walOnlyUuid,
          );
          assert.equal(walOnlyProbe.exitCode, 0);
          assert.isNull(walOnlyProbe.exitSignal);
          assert.isTrue(walOnlyProbe.timedOut);
          assert.isAtLeast(walOnlyProbe.workerPids.length, 1);
          assert.isBelow(walOnlyProbe.postDoneExitMs, 100);
          assert.isString(walOnlyProbe.snapshotRoot);
          assert.isFalse(
            NodeFS.existsSync(walOnlyProbe.snapshotRoot!),
            `Expected snapshot root ${walOnlyProbe.snapshotRoot} to be removed before parent exit`,
          );
          const leftoverWalOnly = NodeFS.readdirSync(NodeOS.tmpdir()).filter((name) =>
            name.startsWith(`t3-ag-wal-pool-${walOnlyProbe.parentPid}-`),
          );
          assert.deepEqual(leftoverWalOnly, []);
          for (const pid of walOnlyProbe.workerPids) {
            assert.isTrue(yield* waitForPidReaped(pid), `Helper PID ${pid} remained alive`);
          }
          assert.deepEqual(NodeFS.readdirSync(walOnlyDir).sort(), walOnlyBeforeEntries);
          assert.equal(NodeFS.statSync(walOnlyFixture.dbPath).mtimeMs, walOnlyBeforeDbStat.mtimeMs);
          assert.equal(NodeFS.statSync(walOnlyFixture.dbPath).size, walOnlyBeforeDbStat.size);
          assert.equal(
            NodeFS.statSync(`${walOnlyFixture.dbPath}-wal`).mtimeMs,
            walOnlyBeforeWalStat.mtimeMs,
          );
          assert.equal(
            NodeFS.statSync(`${walOnlyFixture.dbPath}-wal`).size,
            walOnlyBeforeWalStat.size,
          );

          // Case 3: In-process stalled WAL-only read + drain + explicit pool shutdown removes all snapshots
          const inProcOutcome = yield* readAntigravityCompactions({
            profileDirectory: walOnlyFixture.profileDir,
            sessionId: walOnlyUuid,
            afterStepIndex: -1,
          }).pipe(Effect.timeoutOption(250));
          assert.isTrue(Option.isNone(inProcOutcome));
          yield* waitForAntigravityCompactionWorkersDrained().pipe(Effect.timeoutOption(5_000));
          const statsAfterDrain = getAntigravityCompactionWorkerPoolStats();
          assert.equal(statsAfterDrain.activeSnapshotDirs, 0);
          if (statsAfterDrain.snapshotRoot !== null) {
            assert.isFalse(NodeFS.existsSync(statsAfterDrain.snapshotRoot));
          }
          shutdownAntigravityCompactionReaderPool();
          const statsAfterShutdown = getAntigravityCompactionWorkerPoolStats();
          assert.equal(statsAfterShutdown.totalWorkers, 0);
          assert.equal(statsAfterShutdown.activeSnapshotDirs, 0);
          assert.isNull(statsAfterShutdown.snapshotRoot);
        } finally {
          liveWalWriter.close();
        }
      }).pipe(Effect.provide(NodeServices.layer), Effect.scoped),
  );

  it.effect(
    "eliminates rollback-to-WAL mid-read companion creation and detects BEGIN EXCLUSIVE via /proc/locks without live mode=ro opens",
    () =>
      Effect.gen(function* () {
        const meta10 = makeStepMetadata({
          createdSec: 1_700_700_010,
          uncachedInput: 1000,
        });
        const meta20 = makeStepMetadata({
          createdSec: 1_700_700_020,
          uncachedInput: 2000,
        });
        const meta30 = makeStepMetadata({
          createdSec: 1_700_700_030,
          uncachedInput: 3000,
        });
        const meta40 = makeStepMetadata({
          createdSec: 1_700_700_040,
          uncachedInput: 4000,
        });

        const sha256File = (filePath: string): string =>
          NodeCrypto.createHash("sha256").update(NodeFS.readFileSync(filePath)).digest("hex");

        const seedRollbackDb = (dbPath: string): void => {
          const db = new NodeSqlite.DatabaseSync(dbPath);
          try {
            createStepsSchema(db);
            db.exec("PRAGMA journal_mode = DELETE;");
            const insert = db.prepare(
              "INSERT INTO steps (idx, step_type, status, metadata) VALUES (?, 23, 3, ?)",
            );
            insert.run(10, meta10);
            insert.run(20, meta20);
            insert.run(30, meta30);
          } finally {
            db.close();
          }
          const header = NodeFS.readFileSync(dbPath).subarray(0, 20);
          assert.equal(header[18], 1);
          assert.equal(header[19], 1);
        };

        // 1. Direct worker paused right before SQLite opens rollback-journal DB:
        //    Switch DB to WAL, commit row 40, close writer (only .db on disk).
        //    Worker returns [10, 20, 30, 40] and creates ZERO -wal/-shm companion files.
        const closedSwitchFixture = yield* makeProfileFixture(VALID_UUID_1);
        const closedSwitchDir = NodePath.dirname(closedSwitchFixture.dbPath);
        seedRollbackDb(closedSwitchFixture.dbPath);
        assert.deepEqual(NodeFS.readdirSync(closedSwitchDir).sort(), [`${VALID_UUID_1}.db`]);

        const snapDir1 = NodePath.join(
          NodeOS.tmpdir(),
          `t3-ag-test-r2w-closed-${process.pid}-${NodeCrypto.randomBytes(6).toString("hex")}`,
        );
        let switchedClosed = false;
        const closedSwitchReply = executeCompactionWorkerRequest(
          {
            id: 201,
            dbPath: closedSwitchFixture.dbPath,
            afterStepIndex: -1,
            snapshotDir: snapDir1,
          },
          {
            onBeforeImmutableOpen: () => {
              if (!switchedClosed) {
                switchedClosed = true;
                const writer = new NodeSqlite.DatabaseSync(closedSwitchFixture.dbPath);
                try {
                  writer.exec("PRAGMA journal_mode = WAL;");
                  writer
                    .prepare(
                      "INSERT INTO steps (idx, step_type, status, metadata) VALUES (40, 23, 3, ?)",
                    )
                    .run(meta40);
                } finally {
                  writer.close();
                }
                const header = NodeFS.readFileSync(closedSwitchFixture.dbPath).subarray(0, 20);
                assert.equal(header[18], 2);
                assert.equal(header[19], 2);
                assert.deepEqual(NodeFS.readdirSync(closedSwitchDir).sort(), [
                  `${VALID_UUID_1}.db`,
                ]);
              }
            },
          },
        );
        assert.isTrue(switchedClosed, "expected onBeforeImmutableOpen hook to fire");
        assert.isTrue("rows" in closedSwitchReply);
        if ("rows" in closedSwitchReply) {
          assert.deepEqual(
            closedSwitchReply.rows.map((r) => r.idx),
            [10, 20, 30, 40],
          );
        }
        assert.deepEqual(NodeFS.readdirSync(closedSwitchDir).sort(), [`${VALID_UUID_1}.db`]);
        assert.isFalse(NodeFS.existsSync(snapDir1));

        // 2. Direct worker paused right before SQLite opens rollback-journal DB:
        //    Switch DB to WAL, commit row 40, keep writer OPEN (-wal non-empty, -shm present).
        //    Post-read validation detects -wal appeared, retries via snapshotDir, returns [10,20,30,40],
        //    leaves .db/-wal/-shm bytes 100% immutable, and cleans up snapshotDir.
        const liveSwitchFixture = yield* makeProfileFixture(VALID_UUID_2);
        const liveSwitchDir = NodePath.dirname(liveSwitchFixture.dbPath);
        seedRollbackDb(liveSwitchFixture.dbPath);

        const snapDir2 = NodePath.join(
          NodeOS.tmpdir(),
          `t3-ag-test-r2w-live-${process.pid}-${NodeCrypto.randomBytes(6).toString("hex")}`,
        );
        const liveWriterRef: { current: NodeSqlite.DatabaseSync | null } = { current: null };
        let preReadDbHash = "";
        let preReadWalHash = "";
        let preReadShmHash = "";
        try {
          let switchedLive = false;
          const liveSwitchReply = executeCompactionWorkerRequest(
            {
              id: 202,
              dbPath: liveSwitchFixture.dbPath,
              afterStepIndex: -1,
              snapshotDir: snapDir2,
            },
            {
              onBeforeImmutableOpen: () => {
                if (!switchedLive) {
                  switchedLive = true;
                  const writer = new NodeSqlite.DatabaseSync(liveSwitchFixture.dbPath);
                  liveWriterRef.current = writer;
                  writer.exec("PRAGMA journal_mode = WAL; PRAGMA wal_autocheckpoint = 0;");
                  writer
                    .prepare(
                      "INSERT INTO steps (idx, step_type, status, metadata) VALUES (40, 23, 3, ?)",
                    )
                    .run(meta40);
                  assert.isAbove(NodeFS.statSync(`${liveSwitchFixture.dbPath}-wal`).size, 0);
                  preReadDbHash = sha256File(liveSwitchFixture.dbPath);
                  preReadWalHash = sha256File(`${liveSwitchFixture.dbPath}-wal`);
                  preReadShmHash = sha256File(`${liveSwitchFixture.dbPath}-shm`);
                }
              },
            },
          );
          assert.isTrue(switchedLive);
          assert.isTrue("rows" in liveSwitchReply);
          if ("rows" in liveSwitchReply) {
            assert.deepEqual(
              liveSwitchReply.rows.map((r) => r.idx),
              [10, 20, 30, 40],
            );
          }
          assert.equal(sha256File(liveSwitchFixture.dbPath), preReadDbHash);
          assert.equal(sha256File(`${liveSwitchFixture.dbPath}-wal`), preReadWalHash);
          assert.equal(sha256File(`${liveSwitchFixture.dbPath}-shm`), preReadShmHash);
          assert.deepEqual(NodeFS.readdirSync(liveSwitchDir).sort(), [
            `${VALID_UUID_2}.db`,
            `${VALID_UUID_2}.db-shm`,
            `${VALID_UUID_2}.db-wal`,
          ]);
          assert.isFalse(NodeFS.existsSync(snapDir2));
        } finally {
          liveWriterRef.current?.close();
        }

        // 3. Source child-process pool paused via SIGSTOP during rollback-to-WAL transition:
        //    Resuming returns [10, 20, 30, 40] and leaves ONLY <uuid>.db in the directory.
        const poolSwitchUuid = "eeeeeeee-ffff-4aaa-8bbb-333333333333";
        const poolSwitchFixture = yield* makeProfileFixture(poolSwitchUuid);
        const poolSwitchDir = NodePath.dirname(poolSwitchFixture.dbPath);
        seedRollbackDb(poolSwitchFixture.dbPath);

        // Warm one worker so we have a live PID to pause deterministically.
        const warmUuid = "ffffffff-aaaa-4bbb-8ccc-444444444444";
        const warmFixture = yield* makeProfileFixture(warmUuid);
        seedRollbackDb(warmFixture.dbPath);
        yield* readAntigravityCompactions({
          profileDirectory: warmFixture.profileDir,
          sessionId: warmUuid,
          afterStepIndex: -1,
        });

        const trySignalPid = (pid: number, signal: NodeJS.Signals): boolean => {
          try {
            process.kill(pid, signal);
            return true;
          } catch {
            return false;
          }
        };
        const tryRollbackAndClose = (db: NodeSqlite.DatabaseSync): void => {
          try {
            db.exec("ROLLBACK;");
          } catch {
            // already rolled back
          }
          db.close();
        };

        const pausedPids: Array<number> = [];
        try {
          const fiber = yield* Effect.forkChild(
            readAntigravityCompactions({
              profileDirectory: poolSwitchFixture.profileDir,
              sessionId: poolSwitchUuid,
              afterStepIndex: -1,
            }),
          );
          for (const pid of getAntigravityCompactionWorkerPoolStats().workerPids) {
            if (trySignalPid(pid, "SIGSTOP")) {
              pausedPids.push(pid);
            }
          }
          const switcher = new NodeSqlite.DatabaseSync(poolSwitchFixture.dbPath);
          try {
            switcher.exec("PRAGMA journal_mode = WAL;");
            switcher
              .prepare("INSERT INTO steps (idx, step_type, status, metadata) VALUES (40, 23, 3, ?)")
              .run(meta40);
          } finally {
            switcher.close();
          }
          assert.deepEqual(NodeFS.readdirSync(poolSwitchDir).sort(), [`${poolSwitchUuid}.db`]);
          for (const pid of pausedPids.splice(0)) {
            trySignalPid(pid, "SIGCONT");
          }
          const poolRes = yield* Fiber.join(fiber);
          assert.equal(poolRes.state, "ok");
          if (poolRes.state === "ok") {
            assert.deepEqual(
              poolRes.compactions.map((c) => c.stepIndex),
              [10, 20, 30, 40],
            );
          }
          assert.deepEqual(NodeFS.readdirSync(poolSwitchDir).sort(), [`${poolSwitchUuid}.db`]);
        } finally {
          for (const pid of pausedPids) {
            trySignalPid(pid, "SIGCONT");
          }
        }

        // 4. BEGIN EXCLUSIVE on rollback-journal DB WITHOUT any write (so NO -journal file exists!)
        //    proves Linux /proc/locks detection returns sqlite-busy with ZERO companion files.
        const lockUuid = "12121212-3434-4565-8787-909090909090";
        const lockFixture = yield* makeProfileFixture(lockUuid);
        const lockDir = NodePath.dirname(lockFixture.dbPath);
        seedRollbackDb(lockFixture.dbPath);

        const locker = new NodeSqlite.DatabaseSync(lockFixture.dbPath);
        try {
          locker.exec("BEGIN EXCLUSIVE;");
          // No INSERT yet -> NO -journal file on disk; only POSIX WRITE lock in /proc/locks.
          assert.deepEqual(NodeFS.readdirSync(lockDir).sort(), [`${lockUuid}.db`]);

          const poolLocked = yield* readAntigravityCompactions({
            profileDirectory: lockFixture.profileDir,
            sessionId: lockUuid,
            afterStepIndex: -1,
          });
          assert.deepEqual(poolLocked, { state: "unknown", reason: "sqlite-busy" });

          const workerLocked = executeCompactionWorkerRequest({
            id: 203,
            dbPath: lockFixture.dbPath,
            afterStepIndex: -1,
          });
          assert.isTrue("error" in workerLocked);
          if ("error" in workerLocked) {
            assert.equal(workerLocked.error.errcode, 5);
          }
          assert.deepEqual(NodeFS.readdirSync(lockDir).sort(), [`${lockUuid}.db`]);

          locker.exec("ROLLBACK;");
          const unlocked = yield* readAntigravityCompactions({
            profileDirectory: lockFixture.profileDir,
            sessionId: lockUuid,
            afterStepIndex: -1,
          });
          assert.equal(unlocked.state, "ok");
          if (unlocked.state === "ok") {
            assert.deepEqual(
              unlocked.compactions.map((c) => c.stepIndex),
              [10, 20, 30],
            );
          }
          assert.deepEqual(NodeFS.readdirSync(lockDir).sort(), [`${lockUuid}.db`]);
        } finally {
          tryRollbackAndClose(locker);
        }
      }).pipe(Effect.provide(NodeServices.layer), Effect.scoped),
  );

  it.effect(
    "reads idle PRAGMA journal_mode=PERSIST and TRUNCATE DBs while failing closed on active PERSIST writes and crashed hot journals",
    () =>
      Effect.gen(function* () {
        const meta = (createdSec: number) =>
          makeStepMetadata({
            createdSec,
            completedSec: createdSec + 5,
            uncachedInput: 1_000,
            cachedInput: 50_000,
          });
        const meta10 = meta(1_795_930_000);
        const meta20 = meta(1_795_930_100);
        const meta30 = meta(1_795_930_200);
        const meta40 = meta(1_795_930_300);
        const meta50 = meta(1_795_930_400);
        const meta60 = meta(1_795_930_500);

        const sha256File = (filePath: string): string =>
          NodeCrypto.createHash("sha256").update(NodeFS.readFileSync(filePath)).digest("hex");

        const seedBaseRows = (db: NodeSqlite.DatabaseSync): void => {
          createStepsSchema(db);
          const insert = db.prepare(
            "INSERT INTO steps (idx, step_type, status, metadata) VALUES (?, 23, 3, ?)",
          );
          insert.run(10, meta10);
          insert.run(20, meta20);
          insert.run(30, meta30);
        };

        const tryRollbackAndClose = (db: NodeSqlite.DatabaseSync): void => {
          try {
            db.exec("ROLLBACK;");
          } catch {
            // already rolled back
          }
          db.close();
        };

        // 1. PRAGMA journal_mode=PERSIST: idle open/closed reads succeed with 0 mutations,
        //    while active uncommitted transactions return sqlite-busy until COMMIT/ROLLBACK.
        const persistUuid = "21212121-3232-4343-8484-565656565656";
        const persistFixture = yield* makeProfileFixture(persistUuid);
        const persistDir = NodePath.dirname(persistFixture.dbPath);
        const persistJournalPath = `${persistFixture.dbPath}-journal`;

        const persistWriter = new NodeSqlite.DatabaseSync(persistFixture.dbPath);
        try {
          seedBaseRows(persistWriter);
          persistWriter.exec("PRAGMA journal_mode = PERSIST;");
          persistWriter.exec("BEGIN EXCLUSIVE;");
          persistWriter
            .prepare("INSERT INTO steps (idx, step_type, status, metadata) VALUES (40, 23, 3, ?)")
            .run(meta40);
          persistWriter.exec("COMMIT;");

          // PERSIST leaves a non-empty zeroed-header -journal file on disk after COMMIT.
          const openJournalStatBefore = NodeFS.statSync(persistJournalPath, { bigint: true });
          const openDbStatBefore = NodeFS.statSync(persistFixture.dbPath, { bigint: true });
          assert.isAbove(Number(openJournalStatBefore.size), 0);
          const openJournalHeader = NodeFS.readFileSync(persistJournalPath).subarray(0, 28);
          assert.isTrue(openJournalHeader.every((b) => b === 0));
          const openDbSha = sha256File(persistFixture.dbPath);
          const openJournalSha = sha256File(persistJournalPath);

          // Writer open idle: BOTH source pool and worker must read [10, 20, 30, 40].
          const openPoolRes = yield* readAntigravityCompactions({
            profileDirectory: persistFixture.profileDir,
            sessionId: persistUuid,
            afterStepIndex: -1,
          });
          assert.equal(openPoolRes.state, "ok");
          if (openPoolRes.state === "ok") {
            assert.deepEqual(
              openPoolRes.compactions.map((c) => c.stepIndex),
              [10, 20, 30, 40],
            );
          }
          const openWorkerRes = executeCompactionWorkerRequest({
            id: 301,
            dbPath: persistFixture.dbPath,
            afterStepIndex: -1,
          });
          assert.isTrue("rows" in openWorkerRes);
          if ("rows" in openWorkerRes) {
            assert.deepEqual(
              openWorkerRes.rows.map((r) => r.idx),
              [10, 20, 30, 40],
            );
          }
          assert.equal(sha256File(persistFixture.dbPath), openDbSha);
          assert.equal(sha256File(persistJournalPath), openJournalSha);
          assert.equal(
            NodeFS.statSync(persistFixture.dbPath, { bigint: true }).mtimeNs,
            openDbStatBefore.mtimeNs,
          );
          assert.equal(
            NodeFS.statSync(persistJournalPath, { bigint: true }).mtimeNs,
            openJournalStatBefore.mtimeNs,
          );

          // Active uncommitted PERSIST transaction -> BOTH readers fail closed with sqlite-busy / errcode 5.
          persistWriter.exec("BEGIN EXCLUSIVE;");
          persistWriter
            .prepare("INSERT INTO steps (idx, step_type, status, metadata) VALUES (50, 23, 3, ?)")
            .run(meta50);
          const activeHeader = NodeFS.readFileSync(persistJournalPath).subarray(0, 28);
          assert.isTrue(activeHeader.some((b) => b !== 0));

          const activePoolRes = yield* readAntigravityCompactions({
            profileDirectory: persistFixture.profileDir,
            sessionId: persistUuid,
            afterStepIndex: -1,
          });
          assert.deepEqual(activePoolRes, { state: "unknown", reason: "sqlite-busy" });

          const activeWorkerRes = executeCompactionWorkerRequest({
            id: 302,
            dbPath: persistFixture.dbPath,
            afterStepIndex: -1,
          });
          assert.isTrue("error" in activeWorkerRes);
          if ("error" in activeWorkerRes) {
            assert.equal(activeWorkerRes.error.errcode, 5);
          }

          // After COMMIT -> BOTH return [10, 20, 30, 40, 50].
          persistWriter.exec("COMMIT;");
          const committedPoolRes = yield* readAntigravityCompactions({
            profileDirectory: persistFixture.profileDir,
            sessionId: persistUuid,
            afterStepIndex: -1,
          });
          assert.equal(committedPoolRes.state, "ok");
          if (committedPoolRes.state === "ok") {
            assert.deepEqual(
              committedPoolRes.compactions.map((c) => c.stepIndex),
              [10, 20, 30, 40, 50],
            );
          }
          const committedWorkerRes = executeCompactionWorkerRequest({
            id: 303,
            dbPath: persistFixture.dbPath,
            afterStepIndex: -1,
          });
          assert.isTrue("rows" in committedWorkerRes);
          if ("rows" in committedWorkerRes) {
            assert.deepEqual(
              committedWorkerRes.rows.map((r) => r.idx),
              [10, 20, 30, 40, 50],
            );
          }

          // Active uncommitted PERSIST transaction -> busy -> after ROLLBACK -> [10, 20, 30, 40, 50].
          persistWriter.exec("BEGIN EXCLUSIVE;");
          persistWriter
            .prepare("INSERT INTO steps (idx, step_type, status, metadata) VALUES (60, 23, 3, ?)")
            .run(meta60);
          assert.deepEqual(
            yield* readAntigravityCompactions({
              profileDirectory: persistFixture.profileDir,
              sessionId: persistUuid,
              afterStepIndex: -1,
            }),
            { state: "unknown", reason: "sqlite-busy" },
          );
          const rbBusyWorker = executeCompactionWorkerRequest({
            id: 304,
            dbPath: persistFixture.dbPath,
            afterStepIndex: -1,
          });
          assert.isTrue("error" in rbBusyWorker);
          if ("error" in rbBusyWorker) {
            assert.equal(rbBusyWorker.error.errcode, 5);
          }
          persistWriter.exec("ROLLBACK;");

          const afterRollbackPool = yield* readAntigravityCompactions({
            profileDirectory: persistFixture.profileDir,
            sessionId: persistUuid,
            afterStepIndex: -1,
          });
          assert.equal(afterRollbackPool.state, "ok");
          if (afterRollbackPool.state === "ok") {
            assert.deepEqual(
              afterRollbackPool.compactions.map((c) => c.stepIndex),
              [10, 20, 30, 40, 50],
            );
          }
          const afterRollbackWorker = executeCompactionWorkerRequest({
            id: 305,
            dbPath: persistFixture.dbPath,
            afterStepIndex: -1,
          });
          assert.isTrue("rows" in afterRollbackWorker);
          if ("rows" in afterRollbackWorker) {
            assert.deepEqual(
              afterRollbackWorker.rows.map((r) => r.idx),
              [10, 20, 30, 40, 50],
            );
          }

          // Mid-read PERSIST commit triggers clean retry via journalStat/dbStat post-read check.
          let midReadCommitted = false;
          const midReadWorkerRes = executeCompactionWorkerRequest(
            {
              id: 306,
              dbPath: persistFixture.dbPath,
              afterStepIndex: -1,
            },
            {
              onBeforeImmutableOpen: () => {
                if (!midReadCommitted) {
                  midReadCommitted = true;
                  persistWriter.exec("BEGIN EXCLUSIVE;");
                  persistWriter
                    .prepare(
                      "INSERT INTO steps (idx, step_type, status, metadata) VALUES (60, 23, 3, ?)",
                    )
                    .run(meta60);
                  persistWriter.exec("COMMIT;");
                }
              },
            },
          );
          assert.isTrue(midReadCommitted);
          assert.isTrue("rows" in midReadWorkerRes);
          if ("rows" in midReadWorkerRes) {
            assert.deepEqual(
              midReadWorkerRes.rows.map((r) => r.idx),
              [10, 20, 30, 40, 50, 60],
            );
          }
        } finally {
          tryRollbackAndClose(persistWriter);
        }

        // After writer closes cleanly in PERSIST mode, zeroed -journal stays on disk; BOTH readers
        // must still succeed with 0 byte/mtime mutations.
        assert.deepEqual(NodeFS.readdirSync(persistDir).sort(), [
          `${persistUuid}.db`,
          `${persistUuid}.db-journal`,
        ]);
        const closedJournalStat = NodeFS.statSync(persistJournalPath, { bigint: true });
        const closedDbStat = NodeFS.statSync(persistFixture.dbPath, { bigint: true });
        assert.isAbove(Number(closedJournalStat.size), 0);
        const closedDbSha = sha256File(persistFixture.dbPath);
        const closedJournalSha = sha256File(persistJournalPath);

        const closedPoolRes = yield* readAntigravityCompactions({
          profileDirectory: persistFixture.profileDir,
          sessionId: persistUuid,
          afterStepIndex: -1,
        });
        assert.equal(closedPoolRes.state, "ok");
        if (closedPoolRes.state === "ok") {
          assert.deepEqual(
            closedPoolRes.compactions.map((c) => c.stepIndex),
            [10, 20, 30, 40, 50, 60],
          );
        }
        const closedWorkerRes = executeCompactionWorkerRequest({
          id: 307,
          dbPath: persistFixture.dbPath,
          afterStepIndex: -1,
        });
        assert.isTrue("rows" in closedWorkerRes);
        if ("rows" in closedWorkerRes) {
          assert.deepEqual(
            closedWorkerRes.rows.map((r) => r.idx),
            [10, 20, 30, 40, 50, 60],
          );
        }
        assert.equal(sha256File(persistFixture.dbPath), closedDbSha);
        assert.equal(sha256File(persistJournalPath), closedJournalSha);
        assert.equal(
          NodeFS.statSync(persistFixture.dbPath, { bigint: true }).mtimeNs,
          closedDbStat.mtimeNs,
        );
        assert.equal(
          NodeFS.statSync(persistJournalPath, { bigint: true }).mtimeNs,
          closedJournalStat.mtimeNs,
        );

        // 2. Crashed hot journal (no writer open, no lock held, -journal has SQLite hot-journal
        //    magic d9 d5 05 f9 20 a1 63 d7): BOTH readers MUST fail closed with sqlite-busy / errcode 5
        //    without modifying or recovering the live DB or -journal.
        const hotUuid = "32323232-4343-4545-8686-676767676767";
        const hotFixture = yield* makeProfileFixture(hotUuid);
        const hotJournalPath = `${hotFixture.dbPath}-journal`;
        const hotSetup = new NodeSqlite.DatabaseSync(hotFixture.dbPath);
        try {
          seedBaseRows(hotSetup);
          hotSetup.exec("PRAGMA journal_mode = DELETE;");
        } finally {
          hotSetup.close();
        }
        const hotJournalBytes = Buffer.alloc(512, 0);
        Buffer.from([0xd9, 0xd5, 0x05, 0xf9, 0x20, 0xa1, 0x63, 0xd7]).copy(hotJournalBytes, 0);
        NodeFS.writeFileSync(hotJournalPath, hotJournalBytes);
        const hotDbSha = sha256File(hotFixture.dbPath);
        const hotJournalSha = sha256File(hotJournalPath);
        const hotDbMtime = NodeFS.statSync(hotFixture.dbPath, { bigint: true }).mtimeNs;
        const hotJournalMtime = NodeFS.statSync(hotJournalPath, { bigint: true }).mtimeNs;

        const hotPoolRes = yield* readAntigravityCompactions({
          profileDirectory: hotFixture.profileDir,
          sessionId: hotUuid,
          afterStepIndex: -1,
        });
        assert.deepEqual(hotPoolRes, { state: "unknown", reason: "sqlite-busy" });

        const hotWorkerRes = executeCompactionWorkerRequest({
          id: 308,
          dbPath: hotFixture.dbPath,
          afterStepIndex: -1,
        });
        assert.isTrue("error" in hotWorkerRes);
        if ("error" in hotWorkerRes) {
          assert.equal(hotWorkerRes.error.errcode, 5);
        }
        assert.equal(sha256File(hotFixture.dbPath), hotDbSha);
        assert.equal(sha256File(hotJournalPath), hotJournalSha);
        assert.equal(NodeFS.statSync(hotFixture.dbPath, { bigint: true }).mtimeNs, hotDbMtime);
        assert.equal(NodeFS.statSync(hotJournalPath, { bigint: true }).mtimeNs, hotJournalMtime);

        // 3. PRAGMA journal_mode=TRUNCATE idle after COMMIT (0-byte -journal remains on disk):
        //    BOTH readers return [10, 20, 30, 40] with 0 byte/mtime mutations.
        const truncUuid = "43434343-5454-4656-8787-787878787878";
        const truncFixture = yield* makeProfileFixture(truncUuid);
        const truncJournalPath = `${truncFixture.dbPath}-journal`;
        const truncWriter = new NodeSqlite.DatabaseSync(truncFixture.dbPath);
        try {
          seedBaseRows(truncWriter);
          truncWriter.exec("PRAGMA journal_mode = TRUNCATE;");
          truncWriter.exec("BEGIN EXCLUSIVE;");
          truncWriter
            .prepare("INSERT INTO steps (idx, step_type, status, metadata) VALUES (40, 23, 3, ?)")
            .run(meta40);
          truncWriter.exec("COMMIT;");
        } finally {
          truncWriter.close();
        }
        assert.equal(NodeFS.statSync(truncJournalPath, { bigint: true }).size, 0n);
        const truncDbSha = sha256File(truncFixture.dbPath);
        const truncJournalMtime = NodeFS.statSync(truncJournalPath, { bigint: true }).mtimeNs;

        const truncPoolRes = yield* readAntigravityCompactions({
          profileDirectory: truncFixture.profileDir,
          sessionId: truncUuid,
          afterStepIndex: -1,
        });
        assert.equal(truncPoolRes.state, "ok");
        if (truncPoolRes.state === "ok") {
          assert.deepEqual(
            truncPoolRes.compactions.map((c) => c.stepIndex),
            [10, 20, 30, 40],
          );
        }
        const truncWorkerRes = executeCompactionWorkerRequest({
          id: 309,
          dbPath: truncFixture.dbPath,
          afterStepIndex: -1,
        });
        assert.isTrue("rows" in truncWorkerRes);
        if ("rows" in truncWorkerRes) {
          assert.deepEqual(
            truncWorkerRes.rows.map((r) => r.idx),
            [10, 20, 30, 40],
          );
        }
        assert.equal(sha256File(truncFixture.dbPath), truncDbSha);
        assert.equal(NodeFS.statSync(truncJournalPath, { bigint: true }).size, 0n);
        assert.equal(
          NodeFS.statSync(truncJournalPath, { bigint: true }).mtimeNs,
          truncJournalMtime,
        );
      }).pipe(Effect.provide(NodeServices.layer), Effect.scoped),
  );

  it.live(
    "returns busy instead of reading an unstable final copy when WAL snapshot copy retries are exhausted in BOTH worker implementations",
    () =>
      Effect.gen(function* () {
        const meta = (createdSec: number) =>
          makeStepMetadata({
            createdSec,
            completedSec: createdSec + 5,
            uncachedInput: 1_000,
            cachedInput: 50_000,
          });

        // 1. Compiled SEA worker (antigravityCompactionReaderWorker.ts):
        //    Mutate -wal between .db and -wal copy on EVERY attempt; verify retries exhaust
        //    at 3 attempts, DatabaseSync is NEVER opened on the unstable copy, and reply is { id, busy: true }.
        const workerUuid = "31313131-4242-4343-8484-575757575757";
        const workerFixture = yield* makeProfileFixture(workerUuid);
        const workerWalPath = `${workerFixture.dbPath}-wal`;
        const workerWriter = new NodeSqlite.DatabaseSync(workerFixture.dbPath);
        try {
          workerWriter.exec("PRAGMA journal_mode = WAL; PRAGMA wal_autocheckpoint = 0;");
          createStepsSchema(workerWriter);
          workerWriter
            .prepare("INSERT INTO steps (idx, step_type, status, metadata) VALUES (10, 23, 3, ?)")
            .run(meta(1_796_000_000));
          assert.isAbove(Number(NodeFS.statSync(workerWalPath, { bigint: true }).size), 0);

          let copyAttempts = 0;
          let snapshotOpenCalled = false;
          const workerReply = executeCompactionWorkerRequest(
            {
              id: 401,
              dbPath: workerFixture.dbPath,
              afterStepIndex: -1,
            },
            {
              onBetweenDbAndWalCopy: () => {
                copyAttempts += 1;
                workerWriter
                  .prepare(
                    "INSERT INTO steps (idx, step_type, status, metadata) VALUES (?, 23, 3, ?)",
                  )
                  .run(10 + copyAttempts, meta(1_796_000_000 + copyAttempts * 10));
              },
              onBeforeSnapshotOpen: () => {
                snapshotOpenCalled = true;
              },
            },
          );
          assert.equal(copyAttempts, 3);
          assert.isFalse(snapshotOpenCalled);
          assert.deepEqual(workerReply, { id: 401, busy: true });
        } finally {
          workerWriter.close();
        }

        // 2. Inline child-process worker (AntigravityCompactionReader.ts):
        //    Pad a real WAL DB (~4 MiB) and continuously advance -wal mtime in a worker thread
        //    so every snapshot copy attempt sees walChanged=true and returns { state: "unknown", reason: "busy" }
        //    instead of reading the unstable final copy.
        const poolUuid = "41414141-5252-4343-8484-585858585858";
        const poolFixture = yield* makeProfileFixture(poolUuid);
        const poolWalPath = `${poolFixture.dbPath}-wal`;
        const poolWriter = new NodeSqlite.DatabaseSync(poolFixture.dbPath);
        try {
          poolWriter.exec("PRAGMA journal_mode = WAL; PRAGMA wal_autocheckpoint = 0;");
          createStepsSchema(poolWriter);
          poolWriter.exec("CREATE TABLE pad (blob BLOB NOT NULL);");
          poolWriter.prepare("INSERT INTO pad (blob) VALUES (zeroblob(4 * 1024 * 1024))").run();
          poolWriter
            .prepare("INSERT INTO steps (idx, step_type, status, metadata) VALUES (10, 23, 3, ?)")
            .run(meta(1_796_000_100));
          assert.isAbove(Number(NodeFS.statSync(poolWalPath, { bigint: true }).size), 0);

          const stopBuffer = new SharedArrayBuffer(4);
          const stopView = new Int32Array(stopBuffer);
          const mutator = new NodeWorkerThreads.Worker(
            `
            const fs = require("node:fs");
            const { parentPort, workerData } = require("node:worker_threads");
            const stopView = new Int32Array(workerData.stopBuffer);
            let tick = 1_750_000_000;
            parentPort.postMessage("ready");
            while (Atomics.load(stopView, 0) === 0) {
              tick += 1;
              try {
                fs.utimesSync(workerData.walPath, tick, tick);
              } catch {
                // ignore transient stat race
              }
            }
            `,
            { eval: true, workerData: { walPath: poolWalPath, stopBuffer } },
          );
          try {
            yield* Effect.tryPromise(
              () =>
                new Promise<void>((resolve, reject) => {
                  mutator.once("message", () => resolve());
                  mutator.once("error", reject);
                }),
            );

            const poolRes = yield* readAntigravityCompactions({
              profileDirectory: poolFixture.profileDir,
              sessionId: poolUuid,
              afterStepIndex: -1,
            });
            assert.deepEqual(poolRes, { state: "unknown", reason: "busy" });
          } finally {
            Atomics.store(stopView, 0, 1);
            yield* Effect.tryPromise(() => mutator.terminate()).pipe(Effect.ignore);
          }

          // Once the mutator stops, the same WAL DB reads cleanly as state: "ok".
          const stableRes = yield* readAntigravityCompactions({
            profileDirectory: poolFixture.profileDir,
            sessionId: poolUuid,
            afterStepIndex: -1,
          });
          assert.equal(stableRes.state, "ok");
          if (stableRes.state === "ok") {
            assert.deepEqual(
              stableRes.compactions.map((c) => c.stepIndex),
              [10],
            );
          }
          assert.equal(getAntigravityCompactionWorkerPoolStats().activeSnapshotDirs, 0);
        } finally {
          poolWriter.close();
        }
      }).pipe(Effect.provide(NodeServices.layer), Effect.scoped),
  );

  it.live(
    "sweeps stale dead-PID /tmp/t3-ag-wal-pool-<pid>-* directories without removing live-PID dirs, EPERM PIDs, regular files, or following/removing symlinks",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const baseDir = yield* fs.makeTempDirectoryScoped({
          prefix: "t3-ag-stale-sweep-test-",
        });

        // Produce a guaranteed dead PID whose process.kill(deadPid, 0) throws ESRCH.
        const deadChild = NodeChildProcess.spawnSync(process.execPath, ["-e", ""]);
        const deadPid = deadChild.pid;
        assert.isNumber(deadPid);
        assert.isAbove(deadPid, 0);
        const probePidKillCode = (pid: number): unknown => {
          try {
            process.kill(pid, 0);
            return null;
          } catch (error) {
            return (error as { readonly code?: unknown }).code;
          }
        };
        assert.equal(probePidKillCode(deadPid), "ESRCH");

        // Spawn a real live child PID to verify live-PID dirs remain untouched.
        const liveChild = NodeChildProcess.spawn(
          process.execPath,
          ["-e", "setTimeout(() => {}, 30_000)"],
          { stdio: "ignore" },
        );
        const livePid = liveChild.pid;
        assert.isDefined(livePid);

        try {
          const staleDeadDir = NodePath.join(baseDir, `t3-ag-wal-pool-${deadPid}-stale001`);
          NodeFS.mkdirSync(NodePath.join(staleDeadDir, "req-1"), { recursive: true, mode: 0o700 });
          NodeFS.writeFileSync(NodePath.join(staleDeadDir, "req-1", "session.db"), "stale");
          NodeFS.writeFileSync(NodePath.join(staleDeadDir, "req-1", "session.db-wal"), "stale-wal");
          NodeFS.writeFileSync(NodePath.join(staleDeadDir, "req-1", "session.db-shm"), "stale-shm");

          // Symlink named t3-ag-wal-pool-<deadPid>-* pointing to an external real directory:
          // MUST NOT be followed or removed!
          const symlinkTargetDir = NodePath.join(baseDir, "protected-target-dir");
          NodeFS.mkdirSync(symlinkTargetDir, { recursive: true });
          const symlinkTargetSentinel = NodePath.join(symlinkTargetDir, "keep.txt");
          NodeFS.writeFileSync(symlinkTargetSentinel, "do-not-delete");
          const deadPidSymlink = NodePath.join(baseDir, `t3-ag-wal-pool-${deadPid}-symlink`);
          NodeFS.symlinkSync(symlinkTargetDir, deadPidSymlink, "dir");

          // Regular file matching the naming pattern: MUST NOT be removed.
          const deadPidFile = NodePath.join(baseDir, `t3-ag-wal-pool-${deadPid}-plainfile`);
          NodeFS.writeFileSync(deadPidFile, "keep-file");

          // Live child PID directory: MUST NOT be removed.
          const liveChildDir = NodePath.join(baseDir, `t3-ag-wal-pool-${livePid!}-live001`);
          NodeFS.mkdirSync(liveChildDir, { mode: 0o700 });

          // Current process PID directory: MUST NOT be removed.
          const selfPidDir = NodePath.join(baseDir, `t3-ag-wal-pool-${process.pid}-self001`);
          NodeFS.mkdirSync(selfPidDir, { mode: 0o700 });

          // PID 1 (typically EPERM for non-root, or live if root): MUST NOT be removed.
          const pidOneDir = NodePath.join(baseDir, "t3-ag-wal-pool-1-initpid");
          NodeFS.mkdirSync(pidOneDir, { mode: 0o700 });

          // Malformed names matching prefix but invalid PID: MUST NOT be removed.
          const malformedZeroPidDir = NodePath.join(baseDir, "t3-ag-wal-pool-0-zero");
          const malformedAlphaPidDir = NodePath.join(baseDir, "t3-ag-wal-pool-abc-nonnum");
          NodeFS.mkdirSync(malformedZeroPidDir, { mode: 0o700 });
          NodeFS.mkdirSync(malformedAlphaPidDir, { mode: 0o700 });

          // Unrelated directory: MUST NOT be removed.
          const unrelatedDir = NodePath.join(baseDir, `other-dir-${deadPid}-keep`);
          NodeFS.mkdirSync(unrelatedDir, { mode: 0o700 });

          const removed = yield* Effect.promise(() =>
            sweepStaleAntigravityCompactionSnapshotDirs(baseDir),
          );
          assert.deepEqual(removed, [staleDeadDir]);

          assert.isFalse(NodeFS.existsSync(staleDeadDir));
          assert.isTrue(NodeFS.lstatSync(deadPidSymlink).isSymbolicLink());
          assert.equal(NodeFS.readFileSync(symlinkTargetSentinel, "utf8"), "do-not-delete");
          assert.equal(NodeFS.readFileSync(deadPidFile, "utf8"), "keep-file");
          assert.isTrue(NodeFS.existsSync(liveChildDir));
          assert.isTrue(NodeFS.existsSync(selfPidDir));
          assert.isTrue(NodeFS.existsSync(pidOneDir));
          assert.isTrue(NodeFS.existsSync(malformedZeroPidDir));
          assert.isTrue(NodeFS.existsSync(malformedAlphaPidDir));
          assert.isTrue(NodeFS.existsSync(unrelatedDir));

          // Verify explicit EPERM handling via process.kill: EPERM must NEVER remove the directory,
          // while ESRCH removes only real directories.
          const epermPid = 999_991;
          const epermDir = NodePath.join(baseDir, `t3-ag-wal-pool-${epermPid}-eperm001`);
          NodeFS.mkdirSync(epermDir, { mode: 0o700 });
          const originalKill = process.kill.bind(process);
          const killSpy = (pid: number, signal?: string | number): true => {
            if (pid === epermPid && signal === 0) {
              throw Object.assign(new Error("operation not permitted"), { code: "EPERM" });
            }
            return originalKill(pid, signal);
          };
          process.kill = killSpy as typeof process.kill;
          try {
            const epermRemoved = yield* Effect.promise(() =>
              sweepStaleAntigravityCompactionSnapshotDirs(baseDir),
            );
            assert.deepEqual(epermRemoved, []);
            assert.isTrue(NodeFS.existsSync(epermDir));
          } finally {
            process.kill = originalKill;
          }
        } finally {
          liveChild.kill("SIGKILL");
        }
      }).pipe(Effect.provide(NodeServices.layer), Effect.scoped),
  );

  it.live(
    "refuses TOCTOU replacement symlinks and regular files at final fd-pinned rmdir and preserves nested symlinks",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const baseDir = yield* fs.makeTempDirectoryScoped({
          prefix: "t3-ag-stale-sweep-toctou-",
        });
        const deadPid = 999_992;
        const alwaysDead = (pid: number) => pid === deadPid;

        // 1. Race case A: real stale directory is replaced by a symlink (pointing to an empty
        // protected directory) immediately before the final rmdirSync. Kernel rmdir(2) MUST reject
        // it with ENOTDIR and NEVER unlink the replacement symlink or its target.
        const protectedEmptyTarget = NodePath.join(baseDir, "protected-empty-target");
        NodeFS.mkdirSync(protectedEmptyTarget, { mode: 0o700 });
        const raceSymlinkPath = NodePath.join(baseDir, `t3-ag-wal-pool-${deadPid}-race-symlink`);
        NodeFS.mkdirSync(NodePath.join(raceSymlinkPath, "req-1"), { recursive: true, mode: 0o700 });
        NodeFS.writeFileSync(NodePath.join(raceSymlinkPath, "req-1", "session.db"), "db");
        NodeFS.writeFileSync(NodePath.join(raceSymlinkPath, "req-1", "session.db-wal"), "wal");
        NodeFS.writeFileSync(NodePath.join(raceSymlinkPath, "req-1", "session.db-shm"), "shm");

        // 2. Race case B: real stale directory is replaced by a regular file immediately before
        // final rmdirSync. Kernel rmdir(2) MUST reject it with ENOTDIR and preserve the file.
        const raceFilePath = NodePath.join(baseDir, `t3-ag-wal-pool-${deadPid}-race-file`);
        NodeFS.mkdirSync(NodePath.join(raceFilePath, "req-1"), { recursive: true, mode: 0o700 });
        NodeFS.writeFileSync(NodePath.join(raceFilePath, "req-1", "session.db"), "db");

        // 3. Nested symlink inside a stale directory: MUST NOT be followed or unlinked, and the
        // non-empty parent directory MUST remain intact.
        const nestedTargetDir = NodePath.join(baseDir, "nested-symlink-target");
        NodeFS.mkdirSync(nestedTargetDir, { mode: 0o700 });
        const nestedSentinel = NodePath.join(nestedTargetDir, "keep-nested.txt");
        NodeFS.writeFileSync(nestedSentinel, "intact");
        const dirWithNestedSymlink = NodePath.join(
          baseDir,
          `t3-ag-wal-pool-${deadPid}-nested-symlink`,
        );
        NodeFS.mkdirSync(NodePath.join(dirWithNestedSymlink, "req-1"), {
          recursive: true,
          mode: 0o700,
        });
        const nestedSymlinkPath = NodePath.join(dirWithNestedSymlink, "req-1", "escape");
        NodeFS.symlinkSync(nestedTargetDir, nestedSymlinkPath, "dir");

        // 4. Clean stale directory alongside the race fixtures: MUST still be completely removed.
        const cleanStaleDir = NodePath.join(baseDir, `t3-ag-wal-pool-${deadPid}-clean-ok`);
        NodeFS.mkdirSync(NodePath.join(cleanStaleDir, "req-1"), { recursive: true, mode: 0o700 });
        NodeFS.writeFileSync(NodePath.join(cleanStaleDir, "req-1", "session.db"), "db");
        NodeFS.writeFileSync(NodePath.join(cleanStaleDir, "req-1", "session.db-wal"), "wal");
        NodeFS.writeFileSync(NodePath.join(cleanStaleDir, "req-1", "session.db-shm"), "shm");

        const hookVisited = new Set<string>();
        const removed = yield* Effect.promise(() =>
          sweepStaleAntigravityCompactionSnapshotDirs(baseDir, alwaysDead, {
            beforeFinalRmdir: (dirPath) => {
              hookVisited.add(dirPath);
              if (dirPath === raceSymlinkPath) {
                NodeFS.rmdirSync(dirPath);
                NodeFS.symlinkSync(protectedEmptyTarget, dirPath, "dir");
              } else if (dirPath === raceFilePath) {
                NodeFS.rmdirSync(dirPath);
                NodeFS.writeFileSync(dirPath, "replacement-regular-file");
              }
            },
          }),
        );

        assert.isTrue(hookVisited.has(raceSymlinkPath));
        assert.isTrue(hookVisited.has(raceFilePath));
        assert.isTrue(hookVisited.has(cleanStaleDir));
        assert.deepEqual(removed, [cleanStaleDir]);

        // Clean stale dir and all nested files are completely gone (0 leftovers).
        assert.isFalse(NodeFS.existsSync(cleanStaleDir));

        // Replacement symlink and its empty target directory were NEVER removed.
        assert.isTrue(NodeFS.lstatSync(raceSymlinkPath).isSymbolicLink());
        assert.isTrue(NodeFS.lstatSync(protectedEmptyTarget).isDirectory());

        // Replacement regular file was NEVER removed and retains its exact content.
        assert.isTrue(NodeFS.lstatSync(raceFilePath).isFile());
        assert.equal(NodeFS.readFileSync(raceFilePath, "utf8"), "replacement-regular-file");

        // Nested symlink and its target remain completely intact.
        assert.isTrue(NodeFS.lstatSync(nestedSymlinkPath).isSymbolicLink());
        assert.equal(NodeFS.readFileSync(nestedSentinel, "utf8"), "intact");
      }).pipe(Effect.provide(NodeServices.layer), Effect.scoped),
  );

  it.live(
    "fails closed with zero path-based fallback when /proc/self/fd pinning is unavailable",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const baseDir = yield* fs.makeTempDirectoryScoped({
          prefix: "t3-ag-stale-sweep-failclosed-",
        });
        const deadPid = 999_993;
        const alwaysDead = (pid: number) => pid === deadPid;

        const staleDir = NodePath.join(baseDir, `t3-ag-wal-pool-${deadPid}-failclosed01`);
        const nestedFile = NodePath.join(staleDir, "req-1", "session.db");
        NodeFS.mkdirSync(NodePath.dirname(nestedFile), { recursive: true, mode: 0o700 });
        NodeFS.writeFileSync(nestedFile, "must-remain-intact");

        // 1. /proc/self/fd unavailable on tmpDir itself -> return immediately, zero deletions.
        const removedOnBaseFailure = yield* Effect.promise(() =>
          sweepStaleAntigravityCompactionSnapshotDirs(baseDir, alwaysDead, {
            canUseProcSelfFd: () => false,
          }),
        );
        assert.deepEqual(removedOnBaseFailure, []);
        assert.isTrue(NodeFS.existsSync(staleDir));
        assert.equal(NodeFS.readFileSync(nestedFile, "utf8"), "must-remain-intact");

        // 2. /proc/self/fd succeeds on baseDir but fails on the candidate pool dir -> skip cleanly,
        //    zero fallback to path-based traversal or deletion.
        let procCheckCalls = 0;
        const removedOnDirFailure = yield* Effect.promise(() =>
          sweepStaleAntigravityCompactionSnapshotDirs(baseDir, alwaysDead, {
            canUseProcSelfFd: () => {
              procCheckCalls += 1;
              return procCheckCalls === 1;
            },
          }),
        );
        assert.isAtLeast(procCheckCalls, 2);
        assert.deepEqual(removedOnDirFailure, []);
        assert.isTrue(NodeFS.existsSync(staleDir));
        assert.equal(NodeFS.readFileSync(nestedFile, "utf8"), "must-remain-intact");
      }).pipe(Effect.provide(NodeServices.layer), Effect.scoped),
  );

  it.live(
    "refuses group-writable (0o770) and world-writable (0o777) pool dirs and child subdirs",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const baseDir = yield* fs.makeTempDirectoryScoped({
          prefix: "t3-ag-stale-sweep-mode-",
        });
        const deadPid = 999_994;
        const alwaysDead = (pid: number) => pid === deadPid;

        const worldWritablePool = NodePath.join(baseDir, `t3-ag-wal-pool-${deadPid}-mode777`);
        const worldWritableFile = NodePath.join(worldWritablePool, "session.db");
        NodeFS.mkdirSync(worldWritablePool, { mode: 0o700 });
        NodeFS.writeFileSync(worldWritableFile, "keep-777");
        NodeFS.chmodSync(worldWritablePool, 0o777);
        assert.notEqual(NodeFS.statSync(worldWritablePool).mode & 0o022, 0);

        const groupWritablePool = NodePath.join(baseDir, `t3-ag-wal-pool-${deadPid}-mode770`);
        const groupWritableFile = NodePath.join(groupWritablePool, "session.db");
        NodeFS.mkdirSync(groupWritablePool, { mode: 0o700 });
        NodeFS.writeFileSync(groupWritableFile, "keep-770");
        NodeFS.chmodSync(groupWritablePool, 0o770);
        assert.notEqual(NodeFS.statSync(groupWritablePool).mode & 0o022, 0);

        const badChildPool = NodePath.join(baseDir, `t3-ag-wal-pool-${deadPid}-child777`);
        const badChildSubdir = NodePath.join(badChildPool, "req-1");
        const badChildFile = NodePath.join(badChildSubdir, "session.db");
        NodeFS.mkdirSync(badChildSubdir, { recursive: true, mode: 0o700 });
        NodeFS.writeFileSync(badChildFile, "keep-child-777");
        NodeFS.chmodSync(badChildSubdir, 0o777);
        assert.notEqual(NodeFS.statSync(badChildSubdir).mode & 0o022, 0);

        const cleanPrivatePool = NodePath.join(baseDir, `t3-ag-wal-pool-${deadPid}-mode700`);
        NodeFS.mkdirSync(NodePath.join(cleanPrivatePool, "req-1"), {
          recursive: true,
          mode: 0o700,
        });
        NodeFS.writeFileSync(NodePath.join(cleanPrivatePool, "req-1", "session.db"), "remove-me");

        try {
          const removed = yield* Effect.promise(() =>
            sweepStaleAntigravityCompactionSnapshotDirs(baseDir, alwaysDead),
          );
          assert.deepEqual(removed, [cleanPrivatePool]);
          assert.isFalse(NodeFS.existsSync(cleanPrivatePool));

          assert.isTrue(NodeFS.existsSync(worldWritablePool));
          assert.equal(NodeFS.readFileSync(worldWritableFile, "utf8"), "keep-777");

          assert.isTrue(NodeFS.existsSync(groupWritablePool));
          assert.equal(NodeFS.readFileSync(groupWritableFile, "utf8"), "keep-770");

          assert.isTrue(NodeFS.existsSync(badChildPool));
          assert.isTrue(NodeFS.existsSync(badChildSubdir));
          assert.equal(NodeFS.readFileSync(badChildFile, "utf8"), "keep-child-777");
        } finally {
          for (const dir of [worldWritablePool, groupWritablePool, badChildSubdir]) {
            if (NodeFS.existsSync(dir)) {
              NodeFS.chmodSync(dir, 0o700);
            }
          }
        }
      }).pipe(Effect.provide(NodeServices.layer), Effect.scoped),
  );

  it.live(
    "aborts the entire sweep with zero deletions when any nested or pool /proc/self/fd identity check fails",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const baseDir = yield* fs.makeTempDirectoryScoped({
          prefix: "t3-ag-stale-sweep-nested-abort-",
        });
        const deadPid = 999_996;
        const alwaysDead = (pid: number) => pid === deadPid;

        // Pool A: regular sibling file + nested subdir whose canUseProcSelfFd returns false.
        const poolA = NodePath.join(baseDir, `t3-ag-wal-pool-${deadPid}-poolA`);
        const poolASibling = NodePath.join(poolA, "sibling.txt");
        const poolANestedDir = NodePath.join(poolA, "req-1");
        const poolANestedFile = NodePath.join(poolANestedDir, "session.db");
        NodeFS.mkdirSync(poolANestedDir, { recursive: true, mode: 0o700 });
        NodeFS.writeFileSync(poolASibling, "keep-sibling");
        NodeFS.writeFileSync(poolANestedFile, "keep-nested");

        // Pool B: completely separate clean stale pool.
        const poolB = NodePath.join(baseDir, `t3-ag-wal-pool-${deadPid}-poolB`);
        const poolBNestedDir = NodePath.join(poolB, "req-1");
        const poolBNestedFile = NodePath.join(poolBNestedDir, "session.db");
        NodeFS.mkdirSync(poolBNestedDir, { recursive: true, mode: 0o700 });
        NodeFS.writeFileSync(poolBNestedFile, "keep-poolB");

        const nestedStat = NodeFS.statSync(poolANestedDir);
        const removedOnNestedFailure = yield* Effect.promise(() =>
          sweepStaleAntigravityCompactionSnapshotDirs(baseDir, alwaysDead, {
            canUseProcSelfFd: (_fd, fdStat) =>
              !(fdStat.dev === nestedStat.dev && fdStat.ino === nestedStat.ino),
          }),
        );

        assert.deepEqual(removedOnNestedFailure, []);
        assert.isTrue(NodeFS.existsSync(poolA));
        assert.equal(NodeFS.readFileSync(poolASibling, "utf8"), "keep-sibling");
        assert.isTrue(NodeFS.existsSync(poolANestedDir));
        assert.equal(NodeFS.readFileSync(poolANestedFile, "utf8"), "keep-nested");
        assert.isTrue(NodeFS.existsSync(poolB));
        assert.equal(NodeFS.readFileSync(poolBNestedFile, "utf8"), "keep-poolB");

        // Also verify pool-level /proc/self/fd failure aborts the entire sweep (Pool B stays intact).
        const poolAStat = NodeFS.statSync(poolA);
        const removedOnPoolFailure = yield* Effect.promise(() =>
          sweepStaleAntigravityCompactionSnapshotDirs(baseDir, alwaysDead, {
            canUseProcSelfFd: (_fd, fdStat) =>
              !(fdStat.dev === poolAStat.dev && fdStat.ino === poolAStat.ino),
          }),
        );

        assert.deepEqual(removedOnPoolFailure, []);
        assert.equal(NodeFS.readFileSync(poolASibling, "utf8"), "keep-sibling");
        assert.equal(NodeFS.readFileSync(poolANestedFile, "utf8"), "keep-nested");
        assert.equal(NodeFS.readFileSync(poolBNestedFile, "utf8"), "keep-poolB");
      }).pipe(Effect.provide(NodeServices.layer), Effect.scoped),
  );

  it.live(
    "enforces cooperative maxDirs, maxRootEntries, maxEntries, and budgetMs sweep caps cleanly without throwing",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const deadPid = 999_995;
        const alwaysDead = (pid: number) => pid === deadPid;

        // 1. maxDirs cap: 5 empty stale pool dirs with maxDirs=2 removes exactly 2 and leaves 3.
        const maxDirsBase = yield* fs.makeTempDirectoryScoped({
          prefix: "t3-ag-stale-sweep-maxdirs-",
        });
        const maxDirsPools = Array.from({ length: 5 }, (_, idx) => {
          const dir = NodePath.join(maxDirsBase, `t3-ag-wal-pool-${deadPid}-dir${idx}`);
          NodeFS.mkdirSync(dir, { mode: 0o700 });
          return dir;
        });
        const removedMaxDirs = yield* Effect.promise(() =>
          sweepStaleAntigravityCompactionSnapshotDirs(maxDirsBase, alwaysDead, {
            maxDirs: 2,
          }),
        );
        assert.equal(removedMaxDirs.length, 2);
        const remainingMaxDirs = maxDirsPools.filter((dir) => NodeFS.existsSync(dir));
        assert.equal(remainingMaxDirs.length, 3);

        // 2. maxEntries cap on nested files: 1 stale pool dir containing 6 files with maxEntries=3
        //    aborts pre-verification cleanly with zero deletions (all 6 files and pool remain intact).
        const maxEntriesBase = yield* fs.makeTempDirectoryScoped({
          prefix: "t3-ag-stale-sweep-maxentries-",
        });
        const heavyPool = NodePath.join(maxEntriesBase, `t3-ag-wal-pool-${deadPid}-heavy`);
        NodeFS.mkdirSync(heavyPool, { mode: 0o700 });
        const heavyFiles = Array.from({ length: 6 }, (_, idx) => {
          const filePath = NodePath.join(heavyPool, `file-${idx}.db`);
          NodeFS.writeFileSync(filePath, `payload-${idx}`);
          return filePath;
        });
        const removedMaxEntries = yield* Effect.promise(() =>
          sweepStaleAntigravityCompactionSnapshotDirs(maxEntriesBase, alwaysDead, {
            maxEntries: 3,
          }),
        );
        assert.deepEqual(removedMaxEntries, []);
        assert.isTrue(NodeFS.existsSync(heavyPool));
        const remainingHeavyFiles = heavyFiles.filter((filePath) => NodeFS.existsSync(filePath));
        assert.equal(remainingHeavyFiles.length, 6);

        // 3. maxEntries cap on live-PID matching pool dirs:
        //    a) Default maxEntries (512) with 513 live-PID matching pool dirs performs at most 512 PID checks.
        const live513Base = yield* fs.makeTempDirectoryScoped({
          prefix: "t3-ag-stale-sweep-live513-",
        });
        for (let idx = 0; idx < 513; idx += 1) {
          NodeFS.mkdirSync(NodePath.join(live513Base, `t3-ag-wal-pool-${500_000 + idx}-live`), {
            mode: 0o700,
          });
        }
        let defaultLivePidChecks = 0;
        const removedLive513 = yield* Effect.promise(() =>
          sweepStaleAntigravityCompactionSnapshotDirs(
            live513Base,
            () => {
              defaultLivePidChecks += 1;
              return false;
            },
            { budgetMs: 5_000 },
          ),
        );
        assert.deepEqual(removedLive513, []);
        assert.equal(defaultLivePidChecks, 512);

        //    b) Configured maxEntries=5 with 10 live-PID matching pool dirs performs at most 5 PID checks.
        const live10Base = yield* fs.makeTempDirectoryScoped({
          prefix: "t3-ag-stale-sweep-live10-",
        });
        for (let idx = 0; idx < 10; idx += 1) {
          NodeFS.mkdirSync(NodePath.join(live10Base, `t3-ag-wal-pool-${600_000 + idx}-live`), {
            mode: 0o700,
          });
        }
        let smallLivePidChecks = 0;
        const removedLive10 = yield* Effect.promise(() =>
          sweepStaleAntigravityCompactionSnapshotDirs(
            live10Base,
            () => {
              smallLivePidChecks += 1;
              return false;
            },
            { maxEntries: 5, budgetMs: 5_000 },
          ),
        );
        assert.deepEqual(removedLive10, []);
        assert.equal(smallLivePidChecks, 5);

        // 4. maxRootEntries cap: stops top-level streaming opendir scan cleanly after at most maxRootEntries.
        const maxRootBase = yield* fs.makeTempDirectoryScoped({
          prefix: "t3-ag-stale-sweep-maxroot-",
        });
        for (let idx = 0; idx < 12; idx += 1) {
          NodeFS.writeFileSync(NodePath.join(maxRootBase, `unrelated-${idx}.tmp`), "x");
        }
        const rootCapPools = Array.from({ length: 12 }, (_, idx) => {
          const dir = NodePath.join(maxRootBase, `t3-ag-wal-pool-${deadPid}-root${idx}`);
          NodeFS.mkdirSync(dir, { mode: 0o700 });
          return dir;
        });
        let rootCapPidChecks = 0;
        const removedRootCap = yield* Effect.promise(() =>
          sweepStaleAntigravityCompactionSnapshotDirs(
            maxRootBase,
            (pid) => {
              rootCapPidChecks += 1;
              return pid === deadPid;
            },
            { maxRootEntries: 4, budgetMs: 5_000 },
          ),
        );
        assert.isAtMost(rootCapPidChecks, 4);
        assert.isAtMost(removedRootCap.length, 4);
        const remainingRootCapPools = rootCapPools.filter((dir) => NodeFS.existsSync(dir));
        assert.isAtLeast(remainingRootCapPools.length, 8);

        // 5. budgetMs cap:
        //    a) budgetMs=0 exits immediately with zero removals.
        const budgetBase = yield* fs.makeTempDirectoryScoped({
          prefix: "t3-ag-stale-sweep-budget-",
        });
        const budgetPools = Array.from({ length: 3 }, (_, idx) => {
          const dir = NodePath.join(budgetBase, `t3-ag-wal-pool-${deadPid}-budget${idx}`);
          NodeFS.mkdirSync(NodePath.join(dir, "req-1"), { recursive: true, mode: 0o700 });
          NodeFS.writeFileSync(NodePath.join(dir, "sibling.txt"), `keep-sib-${idx}`);
          NodeFS.writeFileSync(NodePath.join(dir, "req-1", "session.db"), `keep-db-${idx}`);
          return dir;
        });
        const removedZeroBudget = yield* Effect.promise(() =>
          sweepStaleAntigravityCompactionSnapshotDirs(budgetBase, alwaysDead, {
            budgetMs: 0,
          }),
        );
        assert.deepEqual(removedZeroBudget, []);
        assert.equal(budgetPools.filter((dir) => NodeFS.existsSync(dir)).length, 3);

        //    b) Deterministic clock crossing budgetMs during /proc/self/fd identity verification
        //       issues ZERO unlinks and ZERO rmdirs (all files and dirs stay intact).
        let verifyClockMs = 0;
        let verifyCalls = 0;
        const removedDuringVerifyBudget = yield* Effect.promise(() =>
          sweepStaleAntigravityCompactionSnapshotDirs(budgetBase, alwaysDead, {
            budgetMs: 100,
            nowMs: () => verifyClockMs,
            canUseProcSelfFd: () => {
              verifyCalls += 1;
              if (verifyCalls >= 2) {
                verifyClockMs = 150;
              }
              return true;
            },
          }),
        );
        assert.deepEqual(removedDuringVerifyBudget, []);
        for (const [idx, dir] of budgetPools.entries()) {
          assert.isTrue(NodeFS.existsSync(dir));
          assert.equal(
            NodeFS.readFileSync(NodePath.join(dir, "sibling.txt"), "utf8"),
            `keep-sib-${idx}`,
          );
          assert.equal(
            NodeFS.readFileSync(NodePath.join(dir, "req-1", "session.db"), "utf8"),
            `keep-db-${idx}`,
          );
        }

        //    c) Deterministic clock crossing budgetMs right before final rmdir issues ZERO rmdirs.
        const rmdirBudgetBase = yield* fs.makeTempDirectoryScoped({
          prefix: "t3-ag-stale-sweep-budget-rmdir-",
        });
        const emptyBudgetPools = Array.from({ length: 3 }, (_, idx) => {
          const dir = NodePath.join(rmdirBudgetBase, `t3-ag-wal-pool-${deadPid}-empty${idx}`);
          NodeFS.mkdirSync(dir, { mode: 0o700 });
          return dir;
        });
        let rmdirClockMs = 0;
        const removedAtFinalRmdirBudget = yield* Effect.promise(() =>
          sweepStaleAntigravityCompactionSnapshotDirs(rmdirBudgetBase, alwaysDead, {
            budgetMs: 10,
            nowMs: () => rmdirClockMs,
            beforeFinalRmdir: () => {
              rmdirClockMs = 25;
            },
          }),
        );
        assert.deepEqual(removedAtFinalRmdirBudget, []);
        assert.equal(emptyBudgetPools.filter((dir) => NodeFS.existsSync(dir)).length, 3);
      }).pipe(Effect.provide(NodeServices.layer), Effect.scoped),
  );

  it.live(
    "completes Phase 1 across all pools before deleting anything so a Pool 2 identity failure after clean Pool 1 issues zero deletions",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const baseDir = yield* fs.makeTempDirectoryScoped({
          prefix: "t3-ag-stale-sweep-2pool-phase1-",
        });
        const deadPid = 999_994;
        const alwaysDead = (pid: number) => pid === deadPid;

        const poolAlpha = NodePath.join(baseDir, `t3-ag-wal-pool-${deadPid}-alpha`);
        const poolAlphaSibling = NodePath.join(poolAlpha, "sibling.txt");
        const poolAlphaNestedDir = NodePath.join(poolAlpha, "req-1");
        const poolAlphaNestedFile = NodePath.join(poolAlphaNestedDir, "session.db");
        NodeFS.mkdirSync(poolAlphaNestedDir, { recursive: true, mode: 0o700 });
        NodeFS.writeFileSync(poolAlphaSibling, "keep-alpha-sibling");
        NodeFS.writeFileSync(poolAlphaNestedFile, "keep-alpha-nested");

        const poolBeta = NodePath.join(baseDir, `t3-ag-wal-pool-${deadPid}-beta`);
        const poolBetaSibling = NodePath.join(poolBeta, "sibling.txt");
        const poolBetaNestedDir = NodePath.join(poolBeta, "req-1");
        const poolBetaNestedFile = NodePath.join(poolBetaNestedDir, "session.db");
        NodeFS.mkdirSync(poolBetaNestedDir, { recursive: true, mode: 0o700 });
        NodeFS.writeFileSync(poolBetaSibling, "keep-beta-sibling");
        NodeFS.writeFileSync(poolBetaNestedFile, "keep-beta-nested");

        const statKey = (st: NodeFS.Stats): string => `${st.dev}:${st.ino}`;
        const baseKey = statKey(NodeFS.statSync(baseDir));
        const poolKeys = new Set([
          statKey(NodeFS.statSync(poolAlpha)),
          statKey(NodeFS.statSync(poolBeta)),
        ]);
        const nestedKeys = new Set([
          statKey(NodeFS.statSync(poolAlphaNestedDir)),
          statKey(NodeFS.statSync(poolBetaNestedDir)),
        ]);

        const unlinkSpy = vi.spyOn(NodeFS.promises, "unlink");
        const rmdirSpy = vi.spyOn(NodeFS.promises, "rmdir");
        try {
          // Case A: Pool 1 (whichever pool opendir visits first) passes Phase 1 completely
          //         (pool + nested subdir), then Pool 2 fails Phase 1 at pool level -> ZERO deletions.
          let firstPoolKey: string | null = null;
          let firstPoolNestedVerified = false;
          let secondPoolFailed = false;
          const removedPool2Fail = yield* Effect.promise(() =>
            sweepStaleAntigravityCompactionSnapshotDirs(baseDir, alwaysDead, {
              canUseProcSelfFd: (_fd, fdStat) => {
                const key = statKey(fdStat);
                if (key === baseKey) {
                  return true;
                }
                if (poolKeys.has(key)) {
                  if (firstPoolKey === null) {
                    firstPoolKey = key;
                    return true;
                  }
                  if (key === firstPoolKey) {
                    return true;
                  }
                  secondPoolFailed = true;
                  return false;
                }
                if (nestedKeys.has(key)) {
                  firstPoolNestedVerified = true;
                  return true;
                }
                return true;
              },
            }),
          );
          assert.isNotNull(firstPoolKey);
          assert.isTrue(firstPoolNestedVerified);
          assert.isTrue(secondPoolFailed);
          assert.deepEqual(removedPool2Fail, []);
          assert.equal(unlinkSpy.mock.calls.length, 0);
          assert.equal(rmdirSpy.mock.calls.length, 0);
          assert.equal(NodeFS.readFileSync(poolAlphaSibling, "utf8"), "keep-alpha-sibling");
          assert.equal(NodeFS.readFileSync(poolAlphaNestedFile, "utf8"), "keep-alpha-nested");
          assert.equal(NodeFS.readFileSync(poolBetaSibling, "utf8"), "keep-beta-sibling");
          assert.equal(NodeFS.readFileSync(poolBetaNestedFile, "utf8"), "keep-beta-nested");

          // Case B: Pool 1 passes Phase 1 completely, Pool 2 passes at pool level, then Pool 2's
          //         nested subdir fails Phase 1 -> ZERO deletions across both pools.
          let firstNestedKey: string | null = null;
          let secondNestedFailed = false;
          const removedPool2NestedFail = yield* Effect.promise(() =>
            sweepStaleAntigravityCompactionSnapshotDirs(baseDir, alwaysDead, {
              canUseProcSelfFd: (_fd, fdStat) => {
                const key = statKey(fdStat);
                if (nestedKeys.has(key)) {
                  if (firstNestedKey === null) {
                    firstNestedKey = key;
                    return true;
                  }
                  if (key === firstNestedKey) {
                    return true;
                  }
                  secondNestedFailed = true;
                  return false;
                }
                return true;
              },
            }),
          );
          assert.isNotNull(firstNestedKey);
          assert.isTrue(secondNestedFailed);
          assert.deepEqual(removedPool2NestedFail, []);
          assert.equal(unlinkSpy.mock.calls.length, 0);
          assert.equal(rmdirSpy.mock.calls.length, 0);
          assert.equal(NodeFS.readFileSync(poolAlphaSibling, "utf8"), "keep-alpha-sibling");
          assert.equal(NodeFS.readFileSync(poolAlphaNestedFile, "utf8"), "keep-alpha-nested");
          assert.equal(NodeFS.readFileSync(poolBetaSibling, "utf8"), "keep-beta-sibling");
          assert.equal(NodeFS.readFileSync(poolBetaNestedFile, "utf8"), "keep-beta-nested");
        } finally {
          unlinkSpy.mockRestore();
          rmdirSpy.mockRestore();
        }
      }).pipe(Effect.provide(NodeServices.layer), Effect.scoped),
  );

  it.live(
    "checks deadline synchronously after verifyProcSelfFdDir resolves so zero unlink or rmdir calls are issued at or past budgetMs",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const deadPid = 999_993;
        const alwaysDead = (pid: number) => pid === deadPid;

        // Case 1: Clock reaches budgetMs (100ms) right as verifyProcSelfFdDir resolves before unlink.
        const unlinkBase = yield* fs.makeTempDirectoryScoped({
          prefix: "t3-ag-stale-sweep-sync-budget-unlink-",
        });
        const unlinkPool = NodePath.join(unlinkBase, `t3-ag-wal-pool-${deadPid}-unlink`);
        const unlinkFile = NodePath.join(unlinkPool, "session.db");
        NodeFS.mkdirSync(unlinkPool, { mode: 0o700 });
        NodeFS.writeFileSync(unlinkFile, "keep-at-deadline");

        const unlinkSpy = vi.spyOn(NodeFS.promises, "unlink");
        const rmdirSpy = vi.spyOn(NodeFS.promises, "rmdir");
        try {
          let unlinkClockMs = 0;
          let unlinkVerifyCalls = 0;
          let armUnlinkPostHelperBoundary = false;
          let unlinkHelperReturnedAt99 = false;
          const removedUnlinkCase = yield* Effect.promise(() =>
            sweepStaleAntigravityCompactionSnapshotDirs(unlinkBase, alwaysDead, {
              budgetMs: 100,
              nowMs: () => {
                if (armUnlinkPostHelperBoundary) {
                  armUnlinkPostHelperBoundary = false;
                  unlinkHelperReturnedAt99 = true;
                  unlinkClockMs = 100;
                  return 99;
                }
                return unlinkClockMs;
              },
              canUseProcSelfFd: () => {
                unlinkVerifyCalls += 1;
                // Call 1: tmpDir (Phase 1)
                // Call 2: unlinkPool (Phase 1 pre-verify)
                // Call 3: unlinkPool (Phase 2 open)
                // Call 4: unlinkPool (Phase 2 right before unlink)
                if (unlinkVerifyCalls === 4) {
                  armUnlinkPostHelperBoundary = true;
                }
                return true;
              },
            }),
          );
          assert.equal(unlinkVerifyCalls, 4);
          assert.isTrue(unlinkHelperReturnedAt99);
          assert.deepEqual(removedUnlinkCase, []);
          assert.equal(unlinkSpy.mock.calls.length, 0);
          assert.equal(rmdirSpy.mock.calls.length, 0);
          assert.isTrue(NodeFS.existsSync(unlinkPool));
          assert.equal(NodeFS.readFileSync(unlinkFile, "utf8"), "keep-at-deadline");

          // Case 2: Separate fixture where clock reaches budgetMs (100ms) right as
          //         verifyProcSelfFdDir resolves before rmdir.
          const rmdirBase = yield* fs.makeTempDirectoryScoped({
            prefix: "t3-ag-stale-sweep-sync-budget-rmdir-",
          });
          const rmdirPool = NodePath.join(rmdirBase, `t3-ag-wal-pool-${deadPid}-rmdir`);
          NodeFS.mkdirSync(rmdirPool, { mode: 0o700 });

          let rmdirClockMs = 0;
          let rmdirVerifyCalls = 0;
          let armRmdirPostHelperBoundary = false;
          let rmdirHelperReturnedAt99 = false;
          const removedRmdirCase = yield* Effect.promise(() =>
            sweepStaleAntigravityCompactionSnapshotDirs(rmdirBase, alwaysDead, {
              budgetMs: 100,
              nowMs: () => {
                if (armRmdirPostHelperBoundary) {
                  armRmdirPostHelperBoundary = false;
                  rmdirHelperReturnedAt99 = true;
                  rmdirClockMs = 100;
                  return 99;
                }
                return rmdirClockMs;
              },
              canUseProcSelfFd: () => {
                rmdirVerifyCalls += 1;
                // Call 1: tmpDir (Phase 1)
                // Call 2: rmdirPool (Phase 1 pre-verify)
                // Call 3: rmdirPool (Phase 2 open)
                // Call 4: tmpDir (Phase 2 right before rmdir)
                if (rmdirVerifyCalls === 4) {
                  armRmdirPostHelperBoundary = true;
                }
                return true;
              },
            }),
          );
          assert.equal(rmdirVerifyCalls, 4);
          assert.isTrue(rmdirHelperReturnedAt99);
          assert.deepEqual(removedRmdirCase, []);
          assert.equal(unlinkSpy.mock.calls.length, 0);
          assert.equal(rmdirSpy.mock.calls.length, 0);
          assert.isTrue(NodeFS.existsSync(rmdirPool));
        } finally {
          unlinkSpy.mockRestore();
          rmdirSpy.mockRestore();
        }
      }).pipe(Effect.provide(NodeServices.layer), Effect.scoped),
  );

  it.live(
    "checks nested maxEntries cap before dir.read() so maxEntries=3 reads at most 2 children (3 entries total) and skips the incomplete pool",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const baseDir = yield* fs.makeTempDirectoryScoped({
          prefix: "t3-ag-stale-sweep-nested-maxentries-exact-",
        });
        const deadPid = 999_992;
        const alwaysDead = (pid: number) => pid === deadPid;

        const poolDir = NodePath.join(baseDir, `t3-ag-wal-pool-${deadPid}-threechildren`);
        NodeFS.mkdirSync(poolDir, { mode: 0o700 });
        const children = ["child-0.db", "child-1.db", "child-2.db"].map((name) => {
          const full = NodePath.join(poolDir, name);
          NodeFS.writeFileSync(full, `payload-${name}`);
          return full;
        });

        const realOpendir = NodeFS.promises.opendir.bind(NodeFS.promises);
        let opendirCalls = 0;
        let closedStreams = 0;
        let nestedDirReadCalls = 0;
        let nestedNonNullReads = 0;

        const opendirSpy = vi
          .spyOn(NodeFS.promises, "opendir")
          .mockImplementation(async (...args) => {
            opendirCalls += 1;
            const callIndex = opendirCalls;
            const dir = await realOpendir(...args);
            const origRead = dir.read.bind(dir);
            const origClose = dir.close.bind(dir);
            if (callIndex >= 2) {
              dir.read = (async () => {
                nestedDirReadCalls += 1;
                const entry = await origRead();
                if (entry !== null) {
                  nestedNonNullReads += 1;
                }
                return entry;
              }) as typeof dir.read;
            }
            dir.close = (async () => {
              closedStreams += 1;
              await origClose();
            }) as typeof dir.close;
            return dir;
          });

        try {
          const removed = yield* Effect.promise(() =>
            sweepStaleAntigravityCompactionSnapshotDirs(baseDir, alwaysDead, {
              maxEntries: 3,
            }),
          );
          assert.deepEqual(removed, []);
          assert.equal(opendirCalls, 2);
          assert.equal(closedStreams, 2);
          // 1 matched pool dir + 2 nested children = 3 entries total; 3rd child must never be read.
          assert.equal(nestedDirReadCalls, 2);
          assert.equal(nestedNonNullReads, 2);
          assert.isTrue(NodeFS.existsSync(poolDir));
          for (const childPath of children) {
            assert.isTrue(NodeFS.existsSync(childPath));
          }
        } finally {
          opendirSpy.mockRestore();
        }
      }).pipe(Effect.provide(NodeServices.layer), Effect.scoped),
  );

  it.live(
    "aborts the entire sweep with zero deletions when Phase 1 opendir on a verified /proc/self/fd/<fd> directory fails",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const baseDir = yield* fs.makeTempDirectoryScoped({
          prefix: "t3-ag-stale-sweep-phase1-opendir-abort-",
        });
        const deadPid = 999_991;
        const alwaysDead = (pid: number) => pid === deadPid;

        const poolAlpha = NodePath.join(baseDir, `t3-ag-wal-pool-${deadPid}-alpha`);
        const poolAlphaSibling = NodePath.join(poolAlpha, "sibling.txt");
        const poolAlphaNested = NodePath.join(poolAlpha, "req-1");
        const poolAlphaNestedFile = NodePath.join(poolAlphaNested, "session.db");
        NodeFS.mkdirSync(poolAlphaNested, { recursive: true, mode: 0o700 });
        NodeFS.writeFileSync(poolAlphaSibling, "keep-alpha-sibling");
        NodeFS.writeFileSync(poolAlphaNestedFile, "keep-alpha-nested");

        const poolBeta = NodePath.join(baseDir, `t3-ag-wal-pool-${deadPid}-beta`);
        const poolBetaSibling = NodePath.join(poolBeta, "sibling.txt");
        const poolBetaNested = NodePath.join(poolBeta, "req-1");
        const poolBetaNestedFile = NodePath.join(poolBetaNested, "session.db");
        NodeFS.mkdirSync(poolBetaNested, { recursive: true, mode: 0o700 });
        NodeFS.writeFileSync(poolBetaSibling, "keep-beta-sibling");
        NodeFS.writeFileSync(poolBetaNestedFile, "keep-beta-nested");

        const realOpendir = NodeFS.promises.opendir.bind(NodeFS.promises);
        const unlinkSpy = vi.spyOn(NodeFS.promises, "unlink");
        const rmdirSpy = vi.spyOn(NodeFS.promises, "rmdir");

        try {
          // Case A: Pool 1 scans completely (baseDir + pool1 + pool1/req-1), then opendir on
          //         Pool 2's verified /proc/self/fd/<fd> throws ENOENT -> 0 unlinks, 0 rmdirs.
          let opendirCallsA = 0;
          let openedStreamsA = 0;
          let closedStreamsA = 0;
          let injectedPool2OpendirError = false;
          const opendirSpyA = vi
            .spyOn(NodeFS.promises, "opendir")
            .mockImplementation(async (dirPath, ...rest) => {
              opendirCallsA += 1;
              if (opendirCallsA === 4) {
                injectedPool2OpendirError = true;
                throw Object.assign(
                  new Error(`ENOENT: no such file or directory, scandir '${String(dirPath)}'`),
                  {
                    code: "ENOENT",
                  },
                );
              }
              const dir = await realOpendir(dirPath, ...rest);
              openedStreamsA += 1;
              const origClose = dir.close.bind(dir);
              dir.close = (async () => {
                closedStreamsA += 1;
                await origClose();
              }) as typeof dir.close;
              return dir;
            });

          try {
            const removedA = yield* Effect.promise(() =>
              sweepStaleAntigravityCompactionSnapshotDirs(baseDir, alwaysDead),
            );
            assert.isTrue(injectedPool2OpendirError);
            assert.equal(opendirCallsA, 4);
            assert.equal(openedStreamsA, 3);
            assert.equal(closedStreamsA, 3);
            assert.deepEqual(removedA, []);
            assert.equal(unlinkSpy.mock.calls.length, 0);
            assert.equal(rmdirSpy.mock.calls.length, 0);
            assert.equal(NodeFS.readFileSync(poolAlphaSibling, "utf8"), "keep-alpha-sibling");
            assert.equal(NodeFS.readFileSync(poolAlphaNestedFile, "utf8"), "keep-alpha-nested");
            assert.equal(NodeFS.readFileSync(poolBetaSibling, "utf8"), "keep-beta-sibling");
            assert.equal(NodeFS.readFileSync(poolBetaNestedFile, "utf8"), "keep-beta-nested");
          } finally {
            opendirSpyA.mockRestore();
          }

          // Case B: Pool 1 scans completely, Pool 2 opens cleanly, then opendir on Pool 2's
          //         verified nested subdir /proc/self/fd/<fd> throws EACCES -> 0 unlinks, 0 rmdirs.
          let opendirCallsB = 0;
          let openedStreamsB = 0;
          let closedStreamsB = 0;
          let injectedNestedOpendirError = false;
          const opendirSpyB = vi
            .spyOn(NodeFS.promises, "opendir")
            .mockImplementation(async (dirPath, ...rest) => {
              opendirCallsB += 1;
              if (opendirCallsB === 5) {
                injectedNestedOpendirError = true;
                throw Object.assign(
                  new Error(`EACCES: permission denied, scandir '${String(dirPath)}'`),
                  {
                    code: "EACCES",
                  },
                );
              }
              const dir = await realOpendir(dirPath, ...rest);
              openedStreamsB += 1;
              const origClose = dir.close.bind(dir);
              dir.close = (async () => {
                closedStreamsB += 1;
                await origClose();
              }) as typeof dir.close;
              return dir;
            });

          try {
            const removedB = yield* Effect.promise(() =>
              sweepStaleAntigravityCompactionSnapshotDirs(baseDir, alwaysDead),
            );
            assert.isTrue(injectedNestedOpendirError);
            assert.equal(opendirCallsB, 5);
            assert.equal(openedStreamsB, 4);
            assert.equal(closedStreamsB, 4);
            assert.deepEqual(removedB, []);
            assert.equal(unlinkSpy.mock.calls.length, 0);
            assert.equal(rmdirSpy.mock.calls.length, 0);
            assert.equal(NodeFS.readFileSync(poolAlphaSibling, "utf8"), "keep-alpha-sibling");
            assert.equal(NodeFS.readFileSync(poolAlphaNestedFile, "utf8"), "keep-alpha-nested");
            assert.equal(NodeFS.readFileSync(poolBetaSibling, "utf8"), "keep-beta-sibling");
            assert.equal(NodeFS.readFileSync(poolBetaNestedFile, "utf8"), "keep-beta-nested");
          } finally {
            opendirSpyB.mockRestore();
          }
        } finally {
          unlinkSpy.mockRestore();
          rmdirSpy.mockRestore();
        }
      }).pipe(Effect.provide(NodeServices.layer), Effect.scoped),
  );

  it.live(
    "pins Phase 1 (dev, ino) directory identity into Phase 2 and stops all further deletions on pool or nested-subdir replacement",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const deadPid = 999_990;
        const alwaysDead = (pid: number) => pid === deadPid;

        const unlinkSpy = vi.spyOn(NodeFS.promises, "unlink");
        const rmdirSpy = vi.spyOn(NodeFS.promises, "rmdir");

        try {
          // Case A: Replace the first Phase 1 verified pool with a fresh same-user directory
          //         (different inode) between Phase 1 and Phase 2 -> 0 unlink/rmdir on the
          //         replacement AND subsequent Pool 2 stays untouched.
          const baseDirA = yield* fs.makeTempDirectoryScoped({
            prefix: "t3-ag-stale-sweep-phase2-ino-pool-",
          });
          const backupDirA = yield* fs.makeTempDirectoryScoped({
            prefix: "t3-ag-stale-sweep-phase2-ino-backupA-",
          });
          const poolAlphaA = NodePath.join(baseDirA, `t3-ag-wal-pool-${deadPid}-alpha`);
          const poolBetaA = NodePath.join(baseDirA, `t3-ag-wal-pool-${deadPid}-beta`);
          for (const pool of [poolAlphaA, poolBetaA]) {
            NodeFS.mkdirSync(NodePath.join(pool, "req-1"), { recursive: true, mode: 0o700 });
            NodeFS.writeFileSync(NodePath.join(pool, "sibling.txt"), "original-sibling");
            NodeFS.writeFileSync(NodePath.join(pool, "req-1", "session.db"), "original-nested");
          }

          const alphaStatA = NodeFS.statSync(poolAlphaA);
          const betaStatA = NodeFS.statSync(poolBetaA);
          const statKey = (stat: NodeFS.Stats) => `${stat.dev}:${stat.ino}`;
          const poolByKeyA = new Map<string, string>([
            [statKey(alphaStatA), poolAlphaA],
            [statKey(betaStatA), poolBetaA],
          ]);

          let firstPoolPathA: string | null = null;
          let replacedPoolA = false;
          const removedA = yield* Effect.promise(() =>
            sweepStaleAntigravityCompactionSnapshotDirs(baseDirA, alwaysDead, {
              canUseProcSelfFd: (_fd, fdStat) => {
                const matched = poolByKeyA.get(statKey(fdStat));
                if (matched !== undefined && firstPoolPathA === null) {
                  firstPoolPathA = matched;
                }
                return true;
              },
              beforePhase2: () => {
                assert.isNotNull(firstPoolPathA);
                const oldStat = NodeFS.statSync(firstPoolPathA, { bigint: true });
                // Rename aside instead of deleting so the kernel keeps the old inode allocated.
                NodeFS.renameSync(firstPoolPathA, NodePath.join(backupDirA, "original-pool"));
                NodeFS.mkdirSync(NodePath.join(firstPoolPathA, "req-1"), {
                  recursive: true,
                  mode: 0o700,
                });
                NodeFS.writeFileSync(
                  NodePath.join(firstPoolPathA, "sibling.txt"),
                  "replacement-pool-sibling",
                );
                NodeFS.writeFileSync(
                  NodePath.join(firstPoolPathA, "req-1", "session.db"),
                  "replacement-pool-nested",
                );
                const newStat = NodeFS.statSync(firstPoolPathA, { bigint: true });
                assert.notEqual(newStat.ino, oldStat.ino);
                replacedPoolA = true;
              },
            }),
          );

          assert.isTrue(replacedPoolA);
          assert.isNotNull(firstPoolPathA);
          const secondPoolPathA = firstPoolPathA === poolAlphaA ? poolBetaA : poolAlphaA;
          assert.deepEqual(removedA, []);
          assert.equal(unlinkSpy.mock.calls.length, 0);
          assert.equal(rmdirSpy.mock.calls.length, 0);
          assert.equal(
            NodeFS.readFileSync(NodePath.join(firstPoolPathA, "sibling.txt"), "utf8"),
            "replacement-pool-sibling",
          );
          assert.equal(
            NodeFS.readFileSync(NodePath.join(firstPoolPathA, "req-1", "session.db"), "utf8"),
            "replacement-pool-nested",
          );
          assert.equal(
            NodeFS.readFileSync(NodePath.join(secondPoolPathA, "sibling.txt"), "utf8"),
            "original-sibling",
          );
          assert.equal(
            NodeFS.readFileSync(NodePath.join(secondPoolPathA, "req-1", "session.db"), "utf8"),
            "original-nested",
          );

          // Case B: Replace the first Phase 1 verified pool's nested subdir with a fresh same-user
          //         directory (different inode) between Phase 1 and Phase 2 -> 0 unlink/rmdir on
          //         the replacement subdir, first pool sibling, AND subsequent Pool 2.
          const baseDirB = yield* fs.makeTempDirectoryScoped({
            prefix: "t3-ag-stale-sweep-phase2-ino-nested-",
          });
          const backupDirB = yield* fs.makeTempDirectoryScoped({
            prefix: "t3-ag-stale-sweep-phase2-ino-backupB-",
          });
          const poolAlphaB = NodePath.join(baseDirB, `t3-ag-wal-pool-${deadPid}-alpha`);
          const poolBetaB = NodePath.join(baseDirB, `t3-ag-wal-pool-${deadPid}-beta`);
          for (const pool of [poolAlphaB, poolBetaB]) {
            NodeFS.mkdirSync(NodePath.join(pool, "req-1"), { recursive: true, mode: 0o700 });
            NodeFS.writeFileSync(NodePath.join(pool, "sibling.txt"), "original-sibling");
            NodeFS.writeFileSync(NodePath.join(pool, "req-1", "session.db"), "original-nested");
          }

          const alphaStatB = NodeFS.statSync(poolAlphaB);
          const betaStatB = NodeFS.statSync(poolBetaB);
          const poolByKeyB = new Map<string, string>([
            [statKey(alphaStatB), poolAlphaB],
            [statKey(betaStatB), poolBetaB],
          ]);

          let firstPoolPathB: string | null = null;
          let replacedNestedB = false;
          const removedB = yield* Effect.promise(() =>
            sweepStaleAntigravityCompactionSnapshotDirs(baseDirB, alwaysDead, {
              canUseProcSelfFd: (_fd, fdStat) => {
                const matched = poolByKeyB.get(statKey(fdStat));
                if (matched !== undefined && firstPoolPathB === null) {
                  firstPoolPathB = matched;
                }
                return true;
              },
              beforePhase2: () => {
                assert.isNotNull(firstPoolPathB);
                const nestedDir = NodePath.join(firstPoolPathB, "req-1");
                const oldNestedStat = NodeFS.statSync(nestedDir, { bigint: true });
                NodeFS.renameSync(nestedDir, NodePath.join(backupDirB, "original-nested"));
                NodeFS.mkdirSync(nestedDir, { mode: 0o700 });
                NodeFS.writeFileSync(
                  NodePath.join(nestedDir, "session.db"),
                  "replacement-nested-subdir-file",
                );
                const newNestedStat = NodeFS.statSync(nestedDir, { bigint: true });
                assert.notEqual(newNestedStat.ino, oldNestedStat.ino);
                replacedNestedB = true;
              },
            }),
          );

          assert.isTrue(replacedNestedB);
          assert.isNotNull(firstPoolPathB);
          const secondPoolPathB = firstPoolPathB === poolAlphaB ? poolBetaB : poolAlphaB;
          assert.deepEqual(removedB, []);
          assert.equal(unlinkSpy.mock.calls.length, 0);
          assert.equal(rmdirSpy.mock.calls.length, 0);
          assert.equal(
            NodeFS.readFileSync(NodePath.join(firstPoolPathB, "req-1", "session.db"), "utf8"),
            "replacement-nested-subdir-file",
          );
          assert.equal(
            NodeFS.readFileSync(NodePath.join(firstPoolPathB, "sibling.txt"), "utf8"),
            "original-sibling",
          );
          assert.equal(
            NodeFS.readFileSync(NodePath.join(secondPoolPathB, "sibling.txt"), "utf8"),
            "original-sibling",
          );
          assert.equal(
            NodeFS.readFileSync(NodePath.join(secondPoolPathB, "req-1", "session.db"), "utf8"),
            "original-nested",
          );
        } finally {
          unlinkSpy.mockRestore();
          rmdirSpy.mockRestore();
        }
      }).pipe(Effect.provide(NodeServices.layer), Effect.scoped),
  );

  it.effect(
    "stops all further Phase 2 deletions across later pools on non-ENOENT reopen/stat errors or mode changes while allowing benign ENOENT",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const deadPid = 999_989;
        const alwaysDead = (pid: number) => pid === deadPid;
        const statKey = (stat: NodeFS.Stats) => `${stat.dev}:${stat.ino}`;

        const createTwoPoolFixture = (prefix: string) =>
          Effect.gen(function* () {
            const baseDir = yield* fs.makeTempDirectoryScoped({ prefix });
            const poolAlpha = NodePath.join(baseDir, `t3-ag-wal-pool-${deadPid}-alpha`);
            const poolBeta = NodePath.join(baseDir, `t3-ag-wal-pool-${deadPid}-beta`);
            for (const pool of [poolAlpha, poolBeta]) {
              NodeFS.mkdirSync(NodePath.join(pool, "req-1"), { recursive: true, mode: 0o700 });
              NodeFS.writeFileSync(NodePath.join(pool, "sibling.txt"), "original-sibling");
              NodeFS.writeFileSync(NodePath.join(pool, "req-1", "session.db"), "original-nested");
            }
            const poolByKey = new Map<string, string>([
              [statKey(NodeFS.statSync(poolAlpha)), poolAlpha],
              [statKey(NodeFS.statSync(poolBeta)), poolBeta],
            ]);
            return { baseDir, poolAlpha, poolBeta, poolByKey };
          });

        const assertBothPoolsIntact = (poolAlpha: string, poolBeta: string) => {
          for (const pool of [poolAlpha, poolBeta]) {
            assert.equal(
              NodeFS.readFileSync(NodePath.join(pool, "sibling.txt"), "utf8"),
              "original-sibling",
            );
            assert.equal(
              NodeFS.readFileSync(NodePath.join(pool, "req-1", "session.db"), "utf8"),
              "original-nested",
            );
          }
        };

        const origOpen = NodeFS.promises.open.bind(NodeFS.promises);
        const openSpy = vi.spyOn(NodeFS.promises, "open");
        const unlinkSpy = vi.spyOn(NodeFS.promises, "unlink");
        const rmdirSpy = vi.spyOn(NodeFS.promises, "rmdir");

        try {
          // Case A & B: EACCES and EPERM on the first Phase 2 reopen MUST abort the sweep with
          //             0 unlink and 0 rmdir across BOTH Pool 1 and Pool 2.
          for (const errorCode of ["EACCES", "EPERM"] as const) {
            unlinkSpy.mockClear();
            rmdirSpy.mockClear();
            const { baseDir, poolAlpha, poolBeta } = yield* createTwoPoolFixture(
              `t3-ag-stale-sweep-phase2-${errorCode.toLowerCase()}-`,
            );

            let inPhase2 = false;
            let injected = false;
            openSpy.mockImplementation(((pathArg, flags, mode) => {
              if (inPhase2 && !injected && String(pathArg).startsWith("/proc/self/fd/")) {
                injected = true;
                return Promise.reject(
                  Object.assign(
                    new Error(
                      `${errorCode}: injected Phase 2 reopen error for '${String(pathArg)}'`,
                    ),
                    { code: errorCode },
                  ),
                );
              }
              return origOpen(pathArg, flags, mode);
            }) as typeof NodeFS.promises.open);

            const removed = yield* Effect.promise(() =>
              sweepStaleAntigravityCompactionSnapshotDirs(baseDir, alwaysDead, {
                beforePhase2: () => {
                  inPhase2 = true;
                },
              }),
            );

            assert.isTrue(injected, `expected ${errorCode} injection on first Phase 2 reopen`);
            assert.deepEqual(removed, []);
            assert.equal(unlinkSpy.mock.calls.length, 0);
            assert.equal(rmdirSpy.mock.calls.length, 0);
            assertBothPoolsIntact(poolAlpha, poolBeta);
          }

          // Case B2: Nested subdirectory EACCES on Phase 2 reopen MUST abort the sweep with 0
          //          unlink and 0 rmdir on Pool 1's sibling files AND subsequent Pool 2.
          unlinkSpy.mockClear();
          rmdirSpy.mockClear();
          const fixtureB2 = yield* createTwoPoolFixture("t3-ag-stale-sweep-phase2-nested-eacces-");
          let inPhase2B2 = false;
          let injectedNestedEacces = false;
          openSpy.mockImplementation(((pathArg, flags, mode) => {
            if (inPhase2B2 && !injectedNestedEacces && String(pathArg).endsWith("/req-1")) {
              injectedNestedEacces = true;
              return Promise.reject(
                Object.assign(
                  new Error(
                    `EACCES: injected nested Phase 2 reopen error for '${String(pathArg)}'`,
                  ),
                  { code: "EACCES" },
                ),
              );
            }
            return origOpen(pathArg, flags, mode);
          }) as typeof NodeFS.promises.open);

          const removedB2 = yield* Effect.promise(() =>
            sweepStaleAntigravityCompactionSnapshotDirs(fixtureB2.baseDir, alwaysDead, {
              beforePhase2: () => {
                inPhase2B2 = true;
              },
            }),
          );
          assert.isTrue(injectedNestedEacces);
          assert.deepEqual(removedB2, []);
          assert.equal(unlinkSpy.mock.calls.length, 0);
          assert.equal(rmdirSpy.mock.calls.length, 0);
          assertBothPoolsIntact(fixtureB2.poolAlpha, fixtureB2.poolBeta);

          // Case C: dirHandle.stat({ bigint: true }) throwing on Phase 2 reopen MUST close the
          //         handle in finally and abort all further deletions across Pool 1 and Pool 2.
          unlinkSpy.mockClear();
          rmdirSpy.mockClear();
          const fixtureC = yield* createTwoPoolFixture("t3-ag-stale-sweep-phase2-stat-err-");
          let inPhase2C = false;
          let injectedStatErr = false;
          let handleClosedC = false;
          openSpy.mockImplementation((async (pathArg, flags, mode) => {
            const handle = await origOpen(pathArg, flags, mode);
            if (inPhase2C && !injectedStatErr && String(pathArg).startsWith("/proc/self/fd/")) {
              injectedStatErr = true;
              const origClose = handle.close.bind(handle);
              handle.close = async () => {
                handleClosedC = true;
                return origClose();
              };
              handle.stat = (() =>
                Promise.reject(
                  Object.assign(new Error("EIO: injected Phase 2 stat error"), { code: "EIO" }),
                )) as typeof handle.stat;
            }
            return handle;
          }) as typeof NodeFS.promises.open);

          const removedC = yield* Effect.promise(() =>
            sweepStaleAntigravityCompactionSnapshotDirs(fixtureC.baseDir, alwaysDead, {
              beforePhase2: () => {
                inPhase2C = true;
              },
            }),
          );
          assert.isTrue(injectedStatErr);
          assert.isTrue(handleClosedC);
          assert.deepEqual(removedC, []);
          assert.equal(unlinkSpy.mock.calls.length, 0);
          assert.equal(rmdirSpy.mock.calls.length, 0);
          assertBothPoolsIntact(fixtureC.poolAlpha, fixtureC.poolBeta);

          // Case C2: Owner UID mismatch on Phase 2 reopen MUST close the handle in finally and
          //          abort all further deletions across Pool 1 and Pool 2.
          unlinkSpy.mockClear();
          rmdirSpy.mockClear();
          const fixtureC2 = yield* createTwoPoolFixture("t3-ag-stale-sweep-phase2-uid-mismatch-");
          let inPhase2C2 = false;
          let injectedUidMismatch = false;
          let handleClosedC2 = false;
          openSpy.mockImplementation((async (pathArg, flags, mode) => {
            const handle = await origOpen(pathArg, flags, mode);
            if (
              inPhase2C2 &&
              !injectedUidMismatch &&
              String(pathArg).startsWith("/proc/self/fd/")
            ) {
              injectedUidMismatch = true;
              const origClose = handle.close.bind(handle);
              const origStat = handle.stat.bind(handle);
              handle.close = async () => {
                handleClosedC2 = true;
                return origClose();
              };
              handle.stat = (async (opts?: NodeFS.StatOptions) => {
                const realStat = await origStat(opts as { bigint: true });
                return new Proxy(realStat, {
                  get(target, prop, receiver) {
                    if (prop === "uid") {
                      return typeof target.uid === "bigint" ? target.uid + 1n : target.uid + 1;
                    }
                    const value = Reflect.get(target, prop, receiver);
                    return typeof value === "function" ? value.bind(target) : value;
                  },
                });
              }) as typeof handle.stat;
            }
            return handle;
          }) as typeof NodeFS.promises.open);

          const removedC2 = yield* Effect.promise(() =>
            sweepStaleAntigravityCompactionSnapshotDirs(fixtureC2.baseDir, alwaysDead, {
              beforePhase2: () => {
                inPhase2C2 = true;
              },
            }),
          );
          assert.isTrue(injectedUidMismatch);
          assert.isTrue(handleClosedC2);
          assert.deepEqual(removedC2, []);
          assert.equal(unlinkSpy.mock.calls.length, 0);
          assert.equal(rmdirSpy.mock.calls.length, 0);
          assertBothPoolsIntact(fixtureC2.poolAlpha, fixtureC2.poolBeta);

          // Restore openSpy for real kernel tests below.
          openSpy.mockImplementation(((pathArg, flags, mode) =>
            origOpen(pathArg, flags, mode)) as typeof NodeFS.promises.open);

          // Case D: Mode change (chmod 0o777) on Pool 1 between Phase 1 and Phase 2 MUST abort
          //         all further deletions across BOTH Pool 1 and Pool 2.
          unlinkSpy.mockClear();
          rmdirSpy.mockClear();
          const fixtureD = yield* createTwoPoolFixture("t3-ag-stale-sweep-phase2-chmod-");
          let firstPoolPathD: string | null = null;
          let chmodAppliedD = false;
          try {
            const removedD = yield* Effect.promise(() =>
              sweepStaleAntigravityCompactionSnapshotDirs(fixtureD.baseDir, alwaysDead, {
                canUseProcSelfFd: (_fd, fdStat) => {
                  const matched = fixtureD.poolByKey.get(statKey(fdStat));
                  if (matched !== undefined && firstPoolPathD === null) {
                    firstPoolPathD = matched;
                  }
                  return true;
                },
                beforePhase2: () => {
                  assert.isNotNull(firstPoolPathD);
                  NodeFS.chmodSync(firstPoolPathD, 0o777);
                  assert.notEqual(NodeFS.statSync(firstPoolPathD).mode & 0o022, 0);
                  chmodAppliedD = true;
                },
              }),
            );
            assert.isTrue(chmodAppliedD);
            assert.deepEqual(removedD, []);
            assert.equal(unlinkSpy.mock.calls.length, 0);
            assert.equal(rmdirSpy.mock.calls.length, 0);
            assertBothPoolsIntact(fixtureD.poolAlpha, fixtureD.poolBeta);
          } finally {
            if (firstPoolPathD !== null && NodeFS.existsSync(firstPoolPathD)) {
              NodeFS.chmodSync(firstPoolPathD, 0o700);
            }
          }

          // Case E: Benign ENOENT on Pool 1 Phase 2 reopen (Pool 1 already vanished) skips only
          //         Pool 1 and still cleans verified Pool 2.
          unlinkSpy.mockClear();
          rmdirSpy.mockClear();
          const fixtureE = yield* createTwoPoolFixture("t3-ag-stale-sweep-phase2-enoent-");
          let firstPoolPathE: string | null = null;
          let removedFirstPoolE = false;
          const removedE = yield* Effect.promise(() =>
            sweepStaleAntigravityCompactionSnapshotDirs(fixtureE.baseDir, alwaysDead, {
              canUseProcSelfFd: (_fd, fdStat) => {
                const matched = fixtureE.poolByKey.get(statKey(fdStat));
                if (matched !== undefined && firstPoolPathE === null) {
                  firstPoolPathE = matched;
                }
                return true;
              },
              beforePhase2: () => {
                assert.isNotNull(firstPoolPathE);
                NodeFS.rmSync(firstPoolPathE, { recursive: true, force: true });
                removedFirstPoolE = true;
              },
            }),
          );
          assert.isTrue(removedFirstPoolE);
          assert.isNotNull(firstPoolPathE);
          const secondPoolPathE =
            firstPoolPathE === fixtureE.poolAlpha ? fixtureE.poolBeta : fixtureE.poolAlpha;
          assert.deepEqual(removedE, [secondPoolPathE]);
          assert.isFalse(NodeFS.existsSync(firstPoolPathE));
          assert.isFalse(NodeFS.existsSync(secondPoolPathE));
          assert.equal(unlinkSpy.mock.calls.length, 2);
          assert.equal(rmdirSpy.mock.calls.length, 2);
        } finally {
          openSpy.mockRestore();
          unlinkSpy.mockRestore();
          rmdirSpy.mockRestore();
        }
      }).pipe(Effect.provide(NodeServices.layer), Effect.scoped),
  );
});
