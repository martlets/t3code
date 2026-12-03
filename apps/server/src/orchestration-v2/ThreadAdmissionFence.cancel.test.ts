import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, describe, it } from "@effect/vitest";
import {
  EventId,
  ProjectId,
  ProviderInstanceId,
  ThreadId,
  type OrchestrationV2DomainEvent,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as SqlClient from "effect/sql/SqlClient";

import * as SqlitePersistence from "../persistence/Sqlite.ts";
import {
  guardThreadAdmissionFences,
  readThreadAdmissionFence,
  setThreadAdmissionFence,
  ThreadAdmissionFencedError,
  ThreadAdmissionFenceRefusedError,
} from "./ThreadAdmissionFence.ts";

const PROJECT_ID = ProjectId.make("project:thread-fence-cancel");
const PROVIDER_ID = ProviderInstanceId.make("codex");
const ENGINEER = ThreadId.make("engineer:fence-cancel-epoch15");
const SUCCESSOR = ThreadId.make("engineer:fence-cancel-epoch16");

// The runner's uncertain attempt: its set may still be in flight when it gives up and clears.
const LATE = {
  threadId: ENGINEER,
  seat: "System Engineer",
  generation: 15,
  fenceId: "engineer-fence:epoch15:late",
} as const;
// A later attempt by the same seat that did reach T3.
const CURRENT = { ...LATE, fenceId: "engineer-fence:epoch15:current" } as const;

const seedThread = (sql: SqlClient.SqlClient, threadId: ThreadId) =>
  sql`
    INSERT INTO orchestration_v2_projection_threads (
      thread_id, project_id, title, default_provider, runtime_mode, interaction_mode,
      active_provider_thread_id, created_at, updated_at, archived_at, deleted_at, payload_json
    )
    VALUES (
      ${threadId}, ${PROJECT_ID}, 'seat', ${PROVIDER_ID}, 'full-access', 'default',
      NULL, '2026-12-03T00:00:00.000Z', '2026-12-03T00:00:00.000Z', NULL, NULL, '{}'
    )
  `;

const refusal = <A, E, R>(effect: Effect.Effect<A, E, R>) =>
  effect.pipe(
    Effect.flip,
    Effect.map((error) => {
      assert.instanceOf(error, ThreadAdmissionFenceRefusedError);
      return (error as ThreadAdmissionFenceRefusedError).reason;
    }),
  );

// Each call opens the database file, runs `use` and closes it, as a T3 restart would.
const withDatabase = <A, E>(dbPath: string, use: Effect.Effect<A, E, SqlClient.SqlClient>) =>
  use.pipe(Effect.provide(SqlitePersistence.layerFromPath(dbPath)));

const selectionEvent = (
  threadId: ThreadId,
  type: "thread.model-selection-updated" | "thread.provider-switched",
) =>
  ({
    id: EventId.make(`evt:${type}:${threadId}`),
    threadId,
    type,
    payload: {},
  }) as unknown as OrchestrationV2DomainEvent;

describe("ThreadAdmissionFence cancellation", () => {
  it.effect("records an exact cancellation before its set arrives, across a restart", () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const dbPath = path.join(yield* fs.makeTempDirectoryScoped({ prefix: "t3-fence-" }), "t3.db");

      const cleared = yield* withDatabase(
        dbPath,
        Effect.gen(function* () {
          const sql = yield* SqlClient.SqlClient;
          yield* seedThread(sql, ENGINEER);
          return yield* sql.withTransaction(
            setThreadAdmissionFence(sql, { ...LATE, state: "cleared" }),
          );
        }),
      );
      assert.isNull(cleared.fence);
      assert.strictEqual(cleared.clearedFenceId, LATE.fenceId);

      // T3 restarts, then the delayed set finally lands.
      yield* withDatabase(
        dbPath,
        Effect.gen(function* () {
          const sql = yield* SqlClient.SqlClient;
          for (const state of ["drain_only", "retired"] as const) {
            assert.strictEqual(
              yield* refusal(sql.withTransaction(setThreadAdmissionFence(sql, { ...LATE, state }))),
              "cleared",
            );
          }
          assert.isNull((yield* readThreadAdmissionFence(sql, ENGINEER)).fence);
          // A repeated clear is a no-op that still proves the cancellation.
          const again = yield* sql.withTransaction(
            setThreadAdmissionFence(sql, { ...LATE, state: "cleared" }),
          );
          assert.strictEqual(again.clearedFenceId, LATE.fenceId);
          // The seat's next fence id is unaffected.
          const next = yield* sql.withTransaction(
            setThreadAdmissionFence(sql, { ...CURRENT, state: "drain_only" }),
          );
          assert.strictEqual(next.fence?.fenceId, CURRENT.fenceId);
        }),
      );
    }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
  );

  it.effect("cancels an exact id while another fence owns the thread, and keeps that fence", () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const dbPath = path.join(yield* fs.makeTempDirectoryScoped({ prefix: "t3-fence-" }), "t3.db");

      yield* withDatabase(
        dbPath,
        Effect.gen(function* () {
          const sql = yield* SqlClient.SqlClient;
          yield* seedThread(sql, ENGINEER);
          yield* sql.withTransaction(
            setThreadAdmissionFence(sql, { ...CURRENT, state: "drain_only" }),
          );
          const proof = yield* sql.withTransaction(
            setThreadAdmissionFence(sql, { ...LATE, state: "cleared" }),
          );
          assert.strictEqual(proof.clearedFenceId, LATE.fenceId);
          // The other owner's fence is reported and left in place.
          assert.strictEqual(proof.fence?.fenceId, CURRENT.fenceId);
          assert.strictEqual(proof.fence?.state, "drain_only");
          // A different owner with the same id is also a different tuple; its clear never lifts
          // CURRENT either.
          const otherSeat = yield* sql.withTransaction(
            setThreadAdmissionFence(sql, { ...CURRENT, seat: "Bookkeeper", state: "cleared" }),
          );
          assert.strictEqual(otherSeat.fence?.fenceId, CURRENT.fenceId);
          assert.strictEqual(otherSeat.fence?.seat, CURRENT.seat);
          // CURRENT clears normally; that is the only way it lifts.
          const lifted = yield* sql.withTransaction(
            setThreadAdmissionFence(sql, { ...CURRENT, state: "cleared" }),
          );
          assert.isNull(lifted.fence);
          assert.strictEqual(lifted.clearedFenceId, CURRENT.fenceId);
        }),
      );

      yield* withDatabase(
        dbPath,
        Effect.gen(function* () {
          const sql = yield* SqlClient.SqlClient;
          assert.strictEqual(
            yield* refusal(
              sql.withTransaction(setThreadAdmissionFence(sql, { ...LATE, state: "drain_only" })),
            ),
            "cleared",
          );
          assert.isNull((yield* readThreadAdmissionFence(sql, ENGINEER)).fence);
        }),
      );
    }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
  );

  it.effect("records the cancellation even before the thread is projected", () =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      const proof = yield* setThreadAdmissionFence(sql, { ...LATE, state: "cleared" });
      assert.strictEqual(proof.clearedFenceId, LATE.fenceId);
      yield* seedThread(sql, ENGINEER);
      assert.strictEqual(
        yield* refusal(setThreadAdmissionFence(sql, { ...LATE, state: "drain_only" })),
        "cleared",
      );
    }).pipe(Effect.provide(SqlitePersistence.layerMemory)),
  );

  it.effect("returns no proof when the exact fence is retired and cannot be cancelled", () =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      yield* seedThread(sql, ENGINEER);
      yield* setThreadAdmissionFence(sql, { ...CURRENT, state: "drain_only" });
      yield* setThreadAdmissionFence(sql, { ...CURRENT, state: "retired" });
      assert.strictEqual(
        yield* refusal(setThreadAdmissionFence(sql, { ...CURRENT, state: "cleared" })),
        "retired",
      );
      assert.strictEqual((yield* readThreadAdmissionFence(sql, ENGINEER)).fence?.state, "retired");
    }).pipe(Effect.provide(SqlitePersistence.layerMemory)),
  );
});

describe("ThreadAdmissionFence model selection pin", () => {
  it.effect("pins the fenced root's selection in the writer lane and reports it", () =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      yield* seedThread(sql, ENGINEER);
      yield* seedThread(sql, SUCCESSOR);
      assert.isUndefined((yield* readThreadAdmissionFence(sql, ENGINEER)).modelSelectionPinned);

      const set = yield* setThreadAdmissionFence(sql, { ...CURRENT, state: "drain_only" });
      assert.strictEqual(set.modelSelectionPinned, true);
      assert.strictEqual(
        (yield* readThreadAdmissionFence(sql, ENGINEER)).modelSelectionPinned,
        true,
      );

      for (const type of ["thread.model-selection-updated", "thread.provider-switched"] as const) {
        const refused = yield* guardThreadAdmissionFences(
          sql,
          [selectionEvent(ENGINEER, type)],
          [],
        ).pipe(Effect.flip);
        assert.instanceOf(refused, ThreadAdmissionFencedError);
        // The successor and other threads still change models.
        yield* guardThreadAdmissionFences(sql, [selectionEvent(SUCCESSOR, type)], []);
      }

      const cleared = yield* setThreadAdmissionFence(sql, { ...CURRENT, state: "cleared" });
      assert.isUndefined(cleared.modelSelectionPinned);
      yield* guardThreadAdmissionFences(
        sql,
        [selectionEvent(ENGINEER, "thread.model-selection-updated")],
        [],
      );
    }).pipe(Effect.provide(SqlitePersistence.layerMemory)),
  );
});
