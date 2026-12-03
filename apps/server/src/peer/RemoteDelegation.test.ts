import * as DocumentText from "../provider/DocumentText.ts";
import { NodeHttpServer } from "@effect/platform-node";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import {
  CommandId,
  EventId,
  MessageId,
  NodeId,
  type OrchestrationV2Run,
  ProjectId,
  ProviderDriverKind,
  ProviderInstanceId,
  ProviderThreadId,
  type ModelSelection,
  type Project,
  type RepositoryIdentity,
  RunId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts";
import { expect, it } from "@effect/vitest";
import * as ConfigProvider from "effect/ConfigProvider";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Logger from "effect/Logger";
import * as Option from "effect/Option";
import * as Queue from "effect/Queue";
import * as Ref from "effect/Ref";
import * as Schedule from "effect/Schedule";
import * as Semaphore from "effect/Semaphore";
import * as Stream from "effect/Stream";
import * as SubscriptionRef from "effect/SubscriptionRef";
import type * as SqlClient from "effect/sql/SqlClient";
import { McpSchema, McpServer } from "effect/ai";
import * as FetchHttpClient from "effect/http/FetchHttpClient";

import * as ServerConfig from "../config.ts";
import * as McpHttpServer from "../mcp/McpHttpServer.ts";
import * as McpInvocationContext from "../mcp/McpInvocationContext.ts";
import { idleThreadProjection, liveThreadShell } from "../mcp/McpToolAccess.testkit.ts";
import { CodexProviderCapabilitiesV2 } from "../orchestration-v2/Adapters/CodexAdapterV2.ts";
import * as EventSink from "../orchestration-v2/EventSink.ts";
import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import type { LinkedDelegationReservation } from "../orchestration-v2/ThreadAdmissionFence.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import type * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as ProviderAdapterRegistry from "../orchestration-v2/ProviderAdapterRegistry.ts";
import * as ProviderContinuationRequests from "@t3tools/provider-core/server/ProviderContinuationRequests";
import * as ThreadLaunch from "../orchestration-v2/ThreadLaunchService.ts";
import * as ThreadManagement from "../orchestration-v2/ThreadManagementService.ts";
import * as ProviderReplayHarness from "../orchestration-v2/testkit/ProviderReplayHarness.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ManagedProjectFolders from "../project/ManagedProjectFolders.ts";
import * as ProjectCloneTracker from "../project/ProjectCloneTracker.ts";
import * as ProjectService from "../project/ProjectService.ts";
import * as RepositoryIdentityResolver from "../project/RepositoryIdentityResolver.ts";
import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import * as ScheduledTaskService from "../scheduledTasks/ScheduledTaskService.ts";
import * as SecretRequests from "../secrets/SecretRequests.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as CommandReceiptStore from "../orchestration-v2/CommandReceiptStore.ts";
import * as SourceControlRepositoryService from "../sourceControl/SourceControlRepositoryService.ts";
import * as GitVcsDriver from "../vcs/GitVcsDriver.ts";
import * as PeerForwarding from "./PeerForwarding.ts";
import * as PeerLinks from "./PeerLinks.ts";
import { descriptorOf, layerLinkingEnvironment, linkTo, servePeer } from "./PeerLinks.testkit.ts";
import * as RemoteDelegation from "./RemoteDelegation.ts";
import { ProjectToolkit } from "../mcp/toolkits/project/tools.ts";
import * as PeerLinkRequests from "./PeerLinkRequests.ts";

// The laptop's agent delegates a task to the box through a link. The box is
// its real /mcp behind real OAuth, with one thread the test finishes; the
// laptop is its real orchestrator and toolkits. The parent here wakes as it
// would for a local child.

const laptop = descriptorOf("environment-laptop", "Laptop");
const box = descriptorOf("environment-box", "Box");
const boxProject = ProjectId.make("project:box");
const instanceId = ProviderInstanceId.make("codex");
const driver = ProviderDriverKind.make("codex");
const modelSelection = { instanceId, model: "gpt-5.4" };

type LaunchedWith = Pick<
  ThreadLaunch.ThreadLaunchInput,
  "modelSelection" | "runtimeMode" | "interactionMode"
>;

/** The thread the box launches for the task, which the test finishes. */
interface BoxThread {
  readonly launched: Ref.Ref<ThreadId | null>;
  /** The link session that launched it, as the box stamps it. */
  readonly linkOrigin: Ref.Ref<{ readonly sessionId: string; readonly label: string } | null>;
  /** The parent the launch names, so the thread there can link back to it. */
  readonly delegatedFrom: Ref.Ref<ThreadLaunch.ThreadLaunchInput["delegatedFrom"] | null>;
  /** The model and modes it was launched with. */
  readonly launchedWith: Ref.Ref<LaunchedWith | null>;
  /** The first message the thread there was launched with. */
  readonly message: Ref.Ref<string | null>;
  readonly status: Ref.Ref<OrchestrationV2Run["status"]>;
  readonly reply: Ref.Ref<string | null>;
  readonly error: Ref.Ref<string | null>;
  readonly laterError: Ref.Ref<string | null>;
  /** A later run's reply, after the task's own, as a follow-up message would leave. */
  readonly laterReply: Ref.Ref<string | null>;
  /** The run each wait asked for, in order. */
  readonly waitedFor: Ref.Ref<ReadonlyArray<RunId | undefined>>;
  /** The thread's run ends with a task of its own still running, whose result wakes it again. */
  readonly nested: Ref.Ref<boolean>;
  /** Completed once a wait there blocks on that task. */
  readonly nestedWaiting: Deferred.Deferred<void>;
  /** That task settled and the run it woke answered, with `laterReply`. */
  readonly nestedSettled: Deferred.Deferred<void>;
  /** Waiting there fails with this, as a thread deleted there does. */
  readonly gone: Ref.Ref<boolean>;
  readonly interrupted: Ref.Ref<number>;
  /** What each interrupt or stop there did, once per command id. */
  readonly stops: Ref.Ref<ReadonlyArray<"interrupt" | "thread.stop" | "delegated-tasks">>;
  /** The launch starts no run, as one recorded before its run was kept. */
  readonly runless: Ref.Ref<boolean>;
  /** Completed on the first interrupt there. */
  readonly interruptedOnce: Deferred.Deferred<void>;
  readonly finished: Deferred.Deferred<void>;
  /** While set, reading the thread there waits: completed once a read starts, released by `releaseRead`. */
  readonly holdRead: Ref.Ref<boolean>;
  readonly readStarted: Deferred.Deferred<void>;
  readonly releaseRead: Deferred.Deferred<void>;
  readonly holdFirstStop: Ref.Ref<boolean>;
  readonly stopStarted: Deferred.Deferred<void>;
  readonly releaseStop: Deferred.Deferred<void>;
  /** Messages sent to the thread there after its launch, each starting a later run. */
  readonly sent: Ref.Ref<ReadonlyArray<string>>;
  /** Runs as the launch there is answered, before the laptop hears back. */
  readonly afterLaunch: Ref.Ref<Effect.Effect<void>>;
  /** Runs as a launch request arrives there, before it is taken: a delayed request waits here. */
  readonly beforeAccept: Ref.Ref<Effect.Effect<void>>;
  /** Launch commands withdrawn there before they were taken; each is refused for good. */
  readonly withdrawn: Ref.Ref<ReadonlySet<string>>;
  /** How many withdrawals reached there. */
  readonly withdrawals: Ref.Ref<number>;
  /** Launch requests refused there because they were withdrawn first. */
  readonly refusedLaunches: Ref.Ref<number>;
  /** Project listing there fails while set. */
  readonly listingFails: Ref.Ref<boolean>;
}

const makeBoxThread = Effect.gen(function* () {
  return {
    launched: yield* Ref.make<ThreadId | null>(null),
    linkOrigin: yield* Ref.make<{ readonly sessionId: string; readonly label: string } | null>(
      null,
    ),
    delegatedFrom: yield* Ref.make<ThreadLaunch.ThreadLaunchInput["delegatedFrom"] | null>(null),
    launchedWith: yield* Ref.make<LaunchedWith | null>(null),
    message: yield* Ref.make<string | null>(null),
    status: yield* Ref.make<OrchestrationV2Run["status"]>("running"),
    reply: yield* Ref.make<string | null>("Working…"),
    error: yield* Ref.make<string | null>(null),
    laterError: yield* Ref.make<string | null>(null),
    laterReply: yield* Ref.make<string | null>(null),
    waitedFor: yield* Ref.make<ReadonlyArray<RunId | undefined>>([]),
    nested: yield* Ref.make(false),
    nestedWaiting: yield* Deferred.make<void>(),
    nestedSettled: yield* Deferred.make<void>(),
    gone: yield* Ref.make(false),
    interrupted: yield* Ref.make(0),
    stops: yield* Ref.make<ReadonlyArray<"interrupt" | "thread.stop" | "delegated-tasks">>([]),
    runless: yield* Ref.make(false),
    interruptedOnce: yield* Deferred.make<void>(),
    finished: yield* Deferred.make<void>(),
    holdRead: yield* Ref.make(false),
    readStarted: yield* Deferred.make<void>(),
    releaseRead: yield* Deferred.make<void>(),
    holdFirstStop: yield* Ref.make(false),
    stopStarted: yield* Deferred.make<void>(),
    releaseStop: yield* Deferred.make<void>(),
    sent: yield* Ref.make<ReadonlyArray<string>>([]),
    afterLaunch: yield* Ref.make<Effect.Effect<void>>(Effect.void),
    beforeAccept: yield* Ref.make<Effect.Effect<void>>(Effect.void),
    withdrawn: yield* Ref.make<ReadonlySet<string>>(new Set()),
    withdrawals: yield* Ref.make(0),
    refusedLaunches: yield* Ref.make(0),
    listingFails: yield* Ref.make(false),
  } satisfies BoxThread;
});

/** The box's projects: more than a page, with this repository's last. */
const boxProjects: ReadonlyArray<Project> = [
  ...Array.from({ length: 120 }, (_, index) => ({
    id: ProjectId.make(`project:box-other-${index}`),
    title: `other ${index}`,
    workspaceRoot: `/srv/other-${index}`,
    repositoryIdentity: null,
    defaultModelSelection: null,
    scripts: [],
    createdAt: "2026-10-01T00:00:00.000Z",
    updatedAt: "2026-10-01T00:00:00.000Z",
    deletedAt: null,
  })),
  {
    id: boxProject,
    title: "app",
    workspaceRoot: "/srv/app",
    repositoryIdentity: {
      canonicalKey: "github.com/acme/app",
      locator: {
        source: "git-remote",
        remoteName: "origin",
        remoteUrl: "git@github.com:acme/app.git",
      },
    },
    defaultModelSelection: null,
    scripts: [],
    createdAt: "2026-10-01T00:00:00.000Z",
    updatedAt: "2026-10-01T00:00:00.000Z",
    deletedAt: null,
  },
];

const serveBox = (thread: BoxThread) => {
  return servePeer(box, boxToolkitLayer(thread));
};

const boxRunId = RunId.make("run:box");
const boxLaterRunId = RunId.make("run:box-later");

const boxToolkitLayer = (thread: BoxThread) => {
  const runId = boxRunId;
  const interrupts = new Set<string>();
  const shellOf = (threadId: ThreadId) =>
    Effect.gen(function* () {
      if ((yield* Ref.get(thread.launched)) !== threadId) return null;
      const linkOrigin = yield* Ref.get(thread.linkOrigin);
      return {
        ...liveThreadShell(threadId, { runtimeMode: "full-access" }),
        projectId: boxProject,
        ...(linkOrigin === null ? {} : { linkOrigin }),
      };
    });
  const runOf = (status: OrchestrationV2Run["status"]) =>
    ({
      id: runId,
      threadId: ThreadId.make("thread:box"),
      ordinal: 1,
      status,
      modelSelection,
      requestedAt: DateTime.makeUnsafe(0),
      startedAt: DateTime.makeUnsafe(0),
      completedAt: null,
    }) as unknown as OrchestrationV2Run;
  const projectionOf = (threadId: ThreadId) =>
    Effect.gen(function* () {
      const shell = yield* shellOf(threadId);
      const status = yield* Ref.get(thread.status);
      const runless = yield* Ref.get(thread.runless);
      return shell === null
        ? (null as never)
        : { ...idleThreadProjection(shell), runs: runless ? [] : [runOf(status)] };
    });
  // One record per command id, as its receipt replays a repeat.
  const recordStop = (commandId: string, kind: "interrupt" | "thread.stop" | "delegated-tasks") =>
    Effect.gen(function* () {
      if (interrupts.has(`${kind}:${commandId}`)) return;
      interrupts.add(`${kind}:${commandId}`);
      yield* Ref.update(thread.stops, (seen) => [...seen, kind]);
      if (kind !== "delegated-tasks") {
        yield* Ref.update(thread.interrupted, (count) => count + 1);
        yield* Deferred.succeed(thread.interruptedOnce, undefined);
      }
    });
  const layerBoxThreads = Layer.mock(ThreadManagement.ThreadManagementService)({
    getThreadShell: shellOf,
    getProjectThreadRecords: (input) => projectionOf(input.threadId),
    getThreadRecords: (threadId) => projectionOf(threadId),
    waitForThread: (input) =>
      Effect.gen(function* () {
        yield* Ref.update(thread.waitedFor, (seen) => [...seen, input.runId]);
        // A thread with no run has nothing to wait for.
        if (yield* Ref.get(thread.runless)) {
          return { threadId: input.threadId, run: null, timedOut: false };
        }
        if (yield* Ref.get(thread.gone)) {
          return yield* new ThreadManagement.ThreadManagementThreadNotFoundError({
            projectId: boxProject,
            threadId: input.threadId,
          });
        }
        const done = yield* Deferred.await(thread.finished).pipe(
          Effect.timeoutOption(input.timeoutMs),
        );
        // Only a waiter that asks waits past the run for the thread's own task.
        if (
          Option.isSome(done) &&
          input.untilDelegatedWorkSettled === true &&
          (yield* Ref.get(thread.nested))
        ) {
          yield* Deferred.succeed(thread.nestedWaiting, undefined);
          const settled = yield* Deferred.await(thread.nestedSettled).pipe(
            Effect.timeoutOption(input.timeoutMs),
          );
          return {
            threadId: input.threadId,
            run: { id: runId, status: yield* Ref.get(thread.status) } as OrchestrationV2Run,
            timedOut: Option.isNone(settled),
            ...(Option.isSome(settled)
              ? { resultRun: { id: boxLaterRunId, status: "completed" } as OrchestrationV2Run }
              : {}),
          };
        }
        // Unpinned, a wait reports the latest run: a later one once there is one.
        const later = input.runId === undefined && (yield* Ref.get(thread.laterReply)) !== null;
        return {
          threadId: input.threadId,
          run: {
            id: later ? boxLaterRunId : runId,
            status: later ? "completed" : yield* Ref.get(thread.status),
          } as OrchestrationV2Run,
          timedOut: Option.isNone(done),
        };
      }),
    getTimelinePage: (threadId, options) =>
      Effect.gen(function* () {
        if (yield* Ref.get(thread.holdRead)) {
          yield* Deferred.succeed(thread.readStarted, undefined);
          yield* Deferred.await(thread.releaseRead);
        }
        const reply = yield* Ref.get(thread.reply);
        const later = yield* Ref.get(thread.laterReply);
        const error = yield* Ref.get(thread.error);
        const laterError = yield* Ref.get(thread.laterError);
        // One item per page, with errors available only in the activity view.
        const replies = [
          ...(reply === null
            ? []
            : [
                {
                  id: TurnItemId.make("item:reply"),
                  runId,
                  text: reply,
                  type: "assistant_message",
                },
              ]),
          ...(error === null
            ? []
            : [{ id: TurnItemId.make("item:error"), runId, text: error, type: "error" }]),
          ...(later === null
            ? []
            : [
                {
                  id: TurnItemId.make("item:later-reply"),
                  runId: boxLaterRunId,
                  text: later,
                  type: "assistant_message",
                },
              ]),
          ...(laterError === null
            ? []
            : [
                {
                  id: TurnItemId.make("item:later-error"),
                  runId: boxLaterRunId,
                  text: laterError,
                  type: "error",
                },
              ]),
        ].map((entry, position) => ({ ...entry, position }));
        const visible =
          options.itemId === undefined
            ? replies.filter(
                (entry) => options.view === "activity" || entry.type === "assistant_message",
              )
            : replies.filter((entry) => entry.id === options.itemId);
        const matching = visible
          .filter((entry) => entry.position > (options.afterPosition ?? -1))
          .slice(0, 1);
        return {
          items: matching.map(({ id, runId: itemRunId, text, position, type }) => ({
            position,
            visibility: "local" as const,
            sourceThreadId: threadId,
            sourceItemId: id,
            item: {
              id,
              threadId,
              runId: itemRunId,
              nodeId: null,
              providerThreadId: null,
              providerTurnId: null,
              nativeItemRef: null,
              parentItemId: null,
              ordinal: 1,
              status: "completed" as const,
              title: null,
              startedAt: DateTime.makeUnsafe(0),
              completedAt: DateTime.makeUnsafe(0),
              updatedAt: DateTime.makeUnsafe(0),
              ...(type === "error"
                ? { type, failure: { message: text } }
                : {
                    type: "assistant_message" as const,
                    messageId: MessageId.make(`message:${id}`),
                    text,
                    streaming: false,
                  }),
            } as never,
          })),
          totalItems: replies.length,
          hasMore:
            options.itemId === undefined &&
            matching.length > 0 &&
            visible.some((entry) => entry.position > matching.at(-1)!.position),
        };
      }),
    interruptThread: (input) =>
      recordStop(input.commandId, "interrupt").pipe(
        Effect.as({ type: "interrupt_requested", run: runOf("running") } as never),
      ),
    dispatch: (command) =>
      command.type === "thread.stop"
        ? recordStop(command.commandId, "thread.stop").pipe(
            Effect.tap(() =>
              Effect.gen(function* () {
                if (!(yield* Ref.getAndSet(thread.holdFirstStop, false))) return;
                yield* Deferred.succeed(thread.stopStarted, undefined);
                yield* Deferred.await(thread.releaseStop);
              }),
            ),
            Effect.as({ sequence: 0, storedEvents: [] } as never),
          )
        : Effect.die(`The box does not expect ${command.type}`),
    stopDelegatedTasks: (input) => recordStop(input.commandId, "delegated-tasks"),
    sendToThread: (input) =>
      Ref.update(thread.sent, (seen) => [...seen, input.text]).pipe(
        Effect.as({
          run: { id: boxLaterRunId, status: "running" },
          delivery: "started",
        } as never),
      ),
  });
  // A launch is taken, or withdrawn, in one step, as its receipt is written there.
  const receipts = Semaphore.makeUnsafe(1);
  const take = (input: ThreadLaunch.ThreadLaunchInput) =>
    receipts.withPermits(1)(
      Effect.gen(function* () {
        if ((yield* Ref.get(thread.withdrawn)).has(input.commandId)) {
          yield* Ref.update(thread.refusedLaunches, (count) => count + 1);
          return yield* new ThreadLaunch.ThreadLaunchError({
            operation: "read-receipt",
            commandId: input.commandId,
            projectId: input.projectId,
            cause: "The launch was withdrawn by its sender.",
          });
        }
        yield* Ref.set(thread.launched, input.threadId!);
      }),
    );
  const layerBoxLaunches = Layer.mock(ThreadLaunch.ThreadLaunchService)({
    withdraw: ({ commandId, threadId }) =>
      receipts.withPermits(1)(
        Effect.gen(function* () {
          yield* Ref.update(thread.withdrawals, (count) => count + 1);
          if ((yield* Ref.get(thread.launched)) === threadId) return { launched: true };
          yield* Ref.update(thread.withdrawn, (seen) => new Set([...seen, commandId]));
          return { launched: false };
        }),
      ),
    launch: (input) =>
      Effect.flatten(Ref.get(thread.beforeAccept)).pipe(
        Effect.andThen(take(input)),
        Effect.andThen(Ref.get(thread.runless)),
        Effect.flatMap((runless) =>
          Ref.set(thread.linkOrigin, input.linkOrigin ?? null).pipe(
            Effect.andThen(Ref.set(thread.delegatedFrom, input.delegatedFrom ?? null)),
            Effect.andThen(Ref.set(thread.message, input.initialMessage?.text ?? null)),
            Effect.andThen(
              Ref.set(thread.launchedWith, {
                modelSelection: input.modelSelection,
                runtimeMode: input.runtimeMode,
                interactionMode: input.interactionMode,
              }),
            ),
            Effect.andThen(Effect.flatten(Ref.get(thread.afterLaunch))),
            Effect.as({
              threadId: input.threadId,
              projection: {
                thread: {
                  id: input.threadId,
                  projectId: input.projectId,
                  title: input.title,
                  modelSelection: input.modelSelection,
                },
                runs:
                  input.initialMessage?.messageId && !runless
                    ? [
                        {
                          id: runId,
                          status: "running",
                          userMessageId: input.initialMessage.messageId,
                        },
                      ]
                    : [],
              },
              resumed: false,
            } as unknown as ThreadLaunch.ThreadLaunchResult),
          ),
        ),
      ),
  });
  return Layer.merge(
    McpHttpServer.layerOrchestratorToolkit,
    McpHttpServer.layerProjectRegistration,
  ).pipe(
    Layer.provide(DocumentText.layer.pipe(Layer.provideMerge(NodeServices.layer))),
    Layer.provide(NodeCrypto.layer),
    Layer.provide(layerBoxThreads),
    Layer.provide(layerBoxLaunches),
    Layer.provide(Layer.mock(RemoteDelegation.RemoteDelegation)({})),
    Layer.provide(Layer.mock(PeerForwarding.PeerForwarding)({})),
    Layer.provide(Layer.mock(PeerLinkRequests.PeerLinkRequests)({})),
    Layer.provide(Layer.mock(PeerLinks.PeerLinks)({})),
    Layer.provide(
      Layer.mock(ManagedProjectFolders.ManagedProjectFolders)({ namedProjectsRoot: "/p" }),
    ),
    Layer.provide(Layer.mock(GitVcsDriver.GitVcsDriver)({})),
    Layer.provide(Layer.mock(SourceControlRepositoryService.SourceControlRepositoryService)({})),
    Layer.provide(
      ServerConfig.layerTest(process.cwd(), { prefix: "t3-remote-delegation-box-" }).pipe(
        Layer.provide(NodeServices.layer),
      ),
    ),
    Layer.provide(
      Layer.mock(ProviderRegistry.ProviderRegistry)({ getProviders: Effect.succeed([]) }),
    ),
    Layer.provide(Layer.mock(ProviderAdapterRegistry.ProviderAdapterRegistryV2)({})),
    Layer.provide(Layer.mock(ScheduledTaskService.ScheduledTaskService)({})),
    Layer.provide(
      Layer.mock(ProjectService.ProjectService)({
        getById: () => Effect.succeedNone,
        // More than a page, so finding the project with this repository pages.
        listPage: ({ cursor, limit }) =>
          Ref.get(thread.listingFails).pipe(
            Effect.flatMap((fails) =>
              fails
                ? Effect.die("Project listing is unavailable there.")
                : Effect.succeed({
                    projects: boxProjects.slice(cursor, cursor + limit),
                    nextCursor: cursor + limit < boxProjects.length ? cursor + limit : null,
                  }),
            ),
          ),
      }),
    ),
    Layer.provide(Layer.mock(ProjectCloneTracker.ProjectCloneTracker)({})),
    Layer.provide(Layer.mock(SecretRequests.SecretRequests)({})),
    Layer.provide(ServerSettings.layerTest()),
    Layer.provide(NodeServices.layer),
  );
};

const mcpClient = McpSchema.McpServerClient.of({
  clientId: 1,
  protocolVersion: "2025-06-18",
  clientCapabilities: {},
  clientInfo: { name: "remote-delegation", version: "1" },
  initializePayload: {
    protocolVersion: "2025-06-18",
    capabilities: {},
    clientInfo: { name: "remote-delegation", version: "1" },
  },
  getClient: Effect.die("unused"),
});

const adapter = {
  instanceId,
  driver,
  getCapabilities: () => Effect.succeed(CodexProviderCapabilitiesV2),
  planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" as const }),
  openSession: () => Effect.die("No provider process needed"),
} as ProviderAdapter.ProviderAdapterV2["Service"];

/**
 * The laptop: a real orchestrator (in-memory SQLite) whose parent thread has
 * a live run, the real orchestrator toolkit, and RemoteDelegation. Built in
 * its own scope so a test can tear it down and build it again on the same
 * database, as a restart does.
 */
const makeLaptop = (
  database: Context.Context<SqlClient.SqlClient>,
  offers: SubscriptionRef.SubscriptionRef<
    ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
  >,
  /** The laptop's links from before a restart, which keep their sessions there. */
  kept?: Context.Context<Layer.Success<ReturnType<typeof layerLinkingEnvironment>>>,
  hooks: {
    /** Runs as the laptop looks up its repository to find the project there. */
    readonly beforeRemoteProjectLookup?: Effect.Effect<void>;
    /** Receives each launch reservation the laptop releases, once released. */
    readonly released?: Queue.Queue<string>;
    /** How many releases fail before they reach the database. */
    readonly failReleases?: Ref.Ref<number>;
    /** Runs before each linked task is recorded here, after its launch there was accepted. */
    readonly beforeRecord?: Effect.Effect<void>;
    /** Runs after each launch reservation's transaction commits, before the caller sees it. */
    readonly afterReserve?: Effect.Effect<void>;
  } = {},
) =>
  Effect.gen(function* () {
    const linking = kept ?? (yield* layerLinkingEnvironment(laptop).pipe(Layer.build));
    const layerDatabase = Layer.succeedContext(database);
    const layerOrchestrator = Layer.mergeAll(
      layerDatabase,
      ProjectionStore.layer.pipe(Layer.provide(layerDatabase)),
      ProviderReplayHarness.layerWithRegistry(
        { name: "remote-delegation-laptop" },
        ProviderAdapterRegistry.layerFromAdapters([adapter]),
        { databaseLayer: layerDatabase, runEffectWorker: false },
      ),
    ).pipe(
      Layer.provide(
        Layer.succeed(ProviderContinuationRequests.ProviderContinuationRequests, {
          offer: (request) => SubscriptionRef.update(offers, (seen) => [...seen, request]),
          take: Effect.never,
        }),
      ),
    );
    const layerThreads = ThreadManagement.layer.pipe(
      Layer.provide(CommandReceiptStore.layer.pipe(Layer.provide(layerDatabase))),
      Layer.provideMerge(Layer.merge(layerOrchestrator, ServerSettings.layerTest())),
    );
    const layerHere = McpHttpServer.layerOrchestratorToolkit.pipe(
      Layer.provideMerge(McpServer.McpServer.layer),
      Layer.provideMerge(
        RemoteDelegation.layer.pipe(
          Layer.provideMerge(PeerForwarding.layer),
          Layer.provide(
            Layer.effect(
              ThreadManagement.ThreadManagementService,
              Effect.map(ThreadManagement.ThreadManagementService, (threads) => ({
                ...threads,
                dispatch: ((command: Parameters<typeof threads.dispatch>[0]) =>
                  command.type === "delegated_task.remote.request" &&
                  hooks.beforeRecord !== undefined
                    ? Effect.andThen(hooks.beforeRecord, threads.dispatch(command))
                    : threads.dispatch(command)) as typeof threads.dispatch,
                reserveLinkedDelegation: (reservation, options) =>
                  threads
                    .reserveLinkedDelegation(reservation, options)
                    .pipe(Effect.tap(() => hooks.afterReserve ?? Effect.void)),
                releaseLinkedDelegation: (reservation: LinkedDelegationReservation) =>
                  Ref.modify(hooks.failReleases ?? Ref.makeUnsafe(0), (left) =>
                    left > 0 ? [true, left - 1] : [false, 0],
                  ).pipe(
                    Effect.flatMap((fail) =>
                      fail ? Effect.die("The release did not reach the database.") : Effect.void,
                    ),
                    Effect.andThen(threads.releaseLinkedDelegation(reservation)),
                    Effect.tap(() =>
                      hooks.released === undefined
                        ? Effect.void
                        : Queue.offer(hooks.released, reservation.commandId),
                    ),
                  ),
              })),
            ),
          ),
          Layer.provide(
            Layer.mock(ProjectService.ProjectService)({
              // A cold enrichment cache: the project itself reports no identity yet.
              getById: () =>
                Effect.succeedSome({
                  workspaceRoot: "/home/me/app",
                  repositoryIdentity: null,
                } as never),
            }),
          ),
          Layer.provide(
            Layer.mock(RepositoryIdentityResolver.RepositoryIdentityResolver)({
              resolve: (cwd) =>
                Effect.as(
                  hooks.beforeRemoteProjectLookup ?? Effect.void,
                  cwd === "/home/me/app"
                    ? ({ canonicalKey: "github.com/acme/app" } as RepositoryIdentity)
                    : null,
                ),
            }),
          ),
        ),
      ),
      Layer.provide(Layer.succeedContext(linking)),
      Layer.provide(Layer.mock(PeerLinkRequests.PeerLinkRequests)({})),
      Layer.provide(NodeCrypto.layer),
      Layer.provideMerge(layerThreads),
      Layer.provide(Layer.mock(ProviderRegistry.ProviderRegistry)({})),
      Layer.provide(Layer.mock(ProviderAdapterRegistry.ProviderAdapterRegistryV2)({})),
      Layer.provide(Layer.mock(ScheduledTaskService.ScheduledTaskService)({})),
      Layer.provide(Layer.mock(ProjectService.ProjectService)({})),
      Layer.provide(Layer.mock(ProjectCloneTracker.ProjectCloneTracker)({})),
      Layer.provide(Layer.mock(SecretRequests.SecretRequests)({})),
      Layer.provide(Layer.mock(ThreadLaunch.ThreadLaunchService)({})),
      Layer.provide(Layer.mock(GitVcsDriver.GitVcsDriver)({})),
      Layer.fresh,
    );
    const here = yield* Layer.build(layerHere);
    const server = Context.get(here, McpServer.McpServer);
    return {
      links: Context.get(linking, PeerLinks.PeerLinks),
      settings: Context.get(linking, ServerSettings.ServerSettingsService),
      orchestrator: Context.get(here, Orchestrator.OrchestratorV2),
      remote: Context.get(here, RemoteDelegation.RemoteDelegation),
      forwarding: Context.get(here, PeerForwarding.PeerForwarding),
      threads: Context.get(here, ThreadManagement.ThreadManagementService),
      projections: Context.get(here, ProjectionStore.ProjectionStoreV2),
      sink: Context.get(here, EventSink.EventSinkV2),
      call: (name: string, args: Record<string, unknown>, scope = parentScope) =>
        server
          .callTool({ name, arguments: args })
          .pipe(
            Effect.provideService(McpInvocationContext.McpInvocationContext, scope),
            Effect.provideService(McpSchema.McpServerClient, mcpClient),
          ),
    };
  });

const parentThreadId = ThreadId.make("thread:laptop-parent");
const parentRunId = RunId.make("run:laptop-parent");
const parentRootNode = NodeId.make("node:laptop-parent:root");
const parentScope: McpInvocationContext.McpInvocationScope = {
  environmentId: laptop.environmentId,
  requestNamespace: "provider-session:laptop-parent",
  thread: {
    threadId: parentThreadId,
    providerSessionId: "provider-session:laptop-parent",
    providerInstanceId: instanceId,
  },
  client: undefined,
  capabilities: new Set(["orchestration"]),
  issuedAt: 1,
};

/** The laptop's parent thread, mid-turn when its agent delegates. */
const seedParent = (
  laptopEnv: Effect.Success<ReturnType<typeof makeLaptop>>,
  selection: ModelSelection = modelSelection,
  parentDriver = driver,
) =>
  Effect.gen(function* () {
    const now = yield* DateTime.now;
    const providerThreadId = ProviderThreadId.make("provider-thread:laptop-parent");
    yield* laptopEnv.orchestrator.dispatch({
      type: "thread.create",
      createdBy: "user",
      creationSource: "web",
      commandId: CommandId.make("command:create:laptop-parent"),
      threadId: parentThreadId,
      projectId: ProjectId.make("project:laptop"),
      title: "Laptop parent",
      modelSelection: selection,
      runtimeMode: "full-access",
      interactionMode: "default",
      branch: null,
      worktreePath: null,
    });
    yield* laptopEnv.sink.write({
      commandId: CommandId.make("command:seed:laptop-parent"),
      events: [
        {
          id: EventId.make("event:seed-provider-thread:laptop-parent"),
          type: "provider-thread.updated",
          threadId: parentThreadId,
          driver: parentDriver,
          providerInstanceId: selection.instanceId,
          occurredAt: now,
          payload: {
            id: providerThreadId,
            driver: parentDriver,
            providerInstanceId: selection.instanceId,
            providerSessionId: null,
            appThreadId: parentThreadId,
            ownerNodeId: parentRootNode,
            nativeThreadRef: {
              driver: parentDriver,
              nativeId: "native:laptop-parent",
              strength: "strong",
            },
            nativeConversationHeadRef: null,
            status: "active",
            firstRunOrdinal: 1,
            lastRunOrdinal: 1,
            handoffIds: [],
            forkedFrom: null,
            createdAt: now,
            updatedAt: now,
          },
        },
        {
          id: EventId.make("event:seed-node:laptop-parent"),
          type: "node.updated",
          threadId: parentThreadId,
          runId: parentRunId,
          nodeId: parentRootNode,
          driver: parentDriver,
          providerInstanceId: selection.instanceId,
          occurredAt: now,
          payload: {
            id: parentRootNode,
            threadId: parentThreadId,
            runId: parentRunId,
            parentNodeId: null,
            rootNodeId: parentRootNode,
            kind: "root_turn",
            status: "running",
            countsForRun: true,
            providerThreadId,
            providerTurnId: null,
            nativeItemRef: null,
            runtimeRequestId: null,
            checkpointScopeId: null,
            startedAt: now,
            completedAt: null,
          },
        },
        {
          id: EventId.make("event:seed-run:laptop-parent"),
          type: "run.updated",
          threadId: parentThreadId,
          runId: parentRunId,
          nodeId: parentRootNode,
          providerInstanceId: selection.instanceId,
          occurredAt: now,
          payload: {
            id: parentRunId,
            threadId: parentThreadId,
            ordinal: 1,
            providerInstanceId: selection.instanceId,
            modelSelection: selection,
            providerThreadId,
            userMessageId: MessageId.make("message:seed-user:laptop-parent"),
            rootNodeId: parentRootNode,
            activeAttemptId: null,
            status: "running",
            requestedAt: now,
            startedAt: now,
            completedAt: null,
            checkpointId: null,
            contextHandoffId: null,
          },
        },
      ],
    });
  });

const delegateToBox = (laptopEnv: Effect.Success<ReturnType<typeof makeLaptop>>) =>
  laptopEnv
    .call("delegate_task", {
      task: "Run the full suite on the box.",
      target: {
        environmentId: box.environmentId,
        providerInstanceId: instanceId,
        model: "gpt-5.4",
      },
      mode: "async",
      clientRequestId: "suite-on-box",
    })
    .pipe(
      Effect.map((result) => {
        expect(result.isError, JSON.stringify(result.content)).toBe(false);
        return result.structuredContent as {
          taskId: NodeId;
          status: string;
          childThreadId: null;
          remoteChild: { environmentId: string; threadId: ThreadId; label: string };
          link?: string;
        };
      }),
    );

/** Waits until the task here has the result its thread there ended with. */
const taskResult = (laptopEnv: Effect.Success<ReturnType<typeof makeLaptop>>, taskId: NodeId) =>
  laptopEnv.orchestrator
    .streamStoredEventsFrom({
      threadId: parentThreadId,
      afterSequence: 0,
      eventType: "subagent.updated",
    })
    .pipe(
      Stream.filter(
        (stored) =>
          stored.event.type === "subagent.updated" &&
          stored.event.payload.id === taskId &&
          stored.event.payload.result !== null,
      ),
      Stream.runHead,
      Effect.map((stored) =>
        Option.isSome(stored) && stored.value.event.type === "subagent.updated"
          ? stored.value.event.payload
          : undefined,
      ),
    );

it.effect("enforces a remote Codex choice from a Claude parent and keeps replay identity", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const thread = yield* makeBoxThread;
      const b = yield* serveBox(thread);
      const offers = yield* SubscriptionRef.make<
        ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
      >([]);
      const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
      const a = yield* makeLaptop(database, offers);
      yield* linkTo(a.links, b, "full-access");
      const claude = {
        instanceId: ProviderInstanceId.make("claudeAgent"),
        model: "claude-opus-4-8",
      };
      yield* seedParent(a, claude, ProviderDriverKind.make("claudeAgent"));
      const scope = {
        ...parentScope,
        thread: { ...parentScope.thread!, providerInstanceId: claude.instanceId },
      };
      const request = {
        task: "Run the suite on the box.",
        target: {
          environmentId: box.environmentId,
          providerInstanceId: "codexHigh",
          model: "gpt-5.4",
          options: [
            { id: "serviceTier", value: "priority" },
            { id: "reasoningEffort", value: "low" },
          ],
        },
        mode: "async",
        clientRequestId: "claude-delegates-codex",
      };
      const delegated = yield* a.call("delegate_task", request, scope);
      expect(delegated.isError, JSON.stringify(delegated.content)).toBe(false);
      expect((yield* Ref.get(thread.launchedWith))?.modelSelection).toEqual({
        instanceId: "codexHigh",
        model: "gpt-6.2-sol",
        options: [
          { id: "serviceTier", value: "priority" },
          { id: "reasoningEffort", value: "high" },
        ],
      });
      const replay = yield* a.call("delegate_task", request, scope);
      expect(replay.structuredContent).toMatchObject({
        taskId: (delegated.structuredContent as { readonly taskId: string }).taskId,
      });
      const parent = yield* a.orchestrator.getThreadProjection(parentThreadId);
      expect(parent.thread.modelSelection).toEqual(claude);
      expect(parent.subagents).toHaveLength(1);
    }),
  ).pipe(
    Effect.provide(
      Layer.merge(
        NodeHttpServer.layerTest,
        ConfigProvider.layer(ConfigProvider.fromEnv({ env: { T3CODE_CODEX_SOL_HIGH: "1" } })),
      ),
    ),
  ),
);

it.effect("a task delegated to the box wakes the laptop's parent when it ends there", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const thread = yield* makeBoxThread;
      const b = yield* serveBox(thread);
      const offers = yield* SubscriptionRef.make<
        ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
      >([]);
      const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
      const a = yield* makeLaptop(database, offers);
      yield* linkTo(a.links, b, "full-access");
      yield* seedParent(a);

      const delegated = yield* delegateToBox(a);
      expect(delegated).toMatchObject({
        status: "running",
        childThreadId: null,
        remoteChild: { environmentId: box.environmentId, label: "Box" },
      });
      // The box launched it in the project with the same repository.
      expect(yield* Ref.get(thread.launched)).toBe(delegated.remoteChild.threadId);
      // Its link opens the thread there, so the parent can mention it like any other.
      expect(delegated.link).toBe(
        `<t3-thread://v2/${box.environmentId}/${delegated.remoteChild.threadId}>`,
      );
      // ...naming the parent here, so the thread there links back to it.
      expect(yield* Ref.get(thread.delegatedFrom)).toEqual({
        environmentId: laptop.environmentId,
        threadId: parentThreadId,
        title: "Laptop parent",
      });
      // A retry with the same key launches nothing new and records nothing new.
      const retried = yield* delegateToBox(a);
      expect(retried.taskId).toBe(delegated.taskId);
      expect((yield* a.orchestrator.getThreadProjection(parentThreadId)).subagents).toHaveLength(1);

      yield* Ref.set(thread.reply, "All 412 tests pass on the box.");
      yield* Ref.set(thread.status, "completed");
      yield* Deferred.succeed(thread.finished, undefined);
      const task = yield* taskResult(a, delegated.taskId);
      expect(task).toMatchObject({ status: "completed", result: "All 412 tests pass on the box." });
      // The parent's live run claims the result, as for a child here.
      const parentRun = (yield* a.orchestrator.getThreadProjection(parentThreadId)).runs.find(
        (run) => run.id === parentRunId,
      );
      expect(parentRun?.delegatedCompletion?.delivery?.taskIds).toEqual([delegated.taskId]);
      // The wake is offered after the result commits, so the result can be seen first.
      const offered = yield* SubscriptionRef.changes(offers).pipe(
        Stream.filter((seen) => seen.some((offer) => offer.threadId === parentThreadId)),
        Stream.runHead,
      );
      expect(Option.isSome(offered)).toBe(true);

      const status = yield* a.call("task_status", { taskId: delegated.taskId });
      expect(status.structuredContent).toMatchObject({
        status: "completed",
        summary: "All 412 tests pass on the box.",
      });
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect(
  "with the beta off here, a task already running there still ends, and no new one starts",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const thread = yield* makeBoxThread;
        const b = yield* serveBox(thread);
        const offers = yield* SubscriptionRef.make<
          ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
        >([]);
        const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
        const a = yield* makeLaptop(database, offers);
        yield* linkTo(a.links, b, "full-access");
        yield* seedParent(a);
        const delegated = yield* delegateToBox(a);

        yield* a.settings.updateSettings({ linkedEnvironmentsEnabled: false });
        const refused = yield* a.call("delegate_task", {
          task: "Run the linter on the box.",
          target: {
            environmentId: box.environmentId,
            providerInstanceId: instanceId,
            model: "gpt-5.4",
          },
          mode: "async",
          clientRequestId: "lint-on-box",
        });
        expect(refused.isError).toBe(true);
        expect(JSON.stringify(refused.content)).toContain(
          PeerForwarding.linkedEnvironmentsOff.message,
        );
        expect((yield* a.orchestrator.getThreadProjection(parentThreadId)).subagents).toHaveLength(
          1,
        );

        yield* Ref.set(thread.reply, "All 412 tests pass on the box.");
        yield* Ref.set(thread.status, "completed");
        yield* Deferred.succeed(thread.finished, undefined);
        expect(yield* taskResult(a, delegated.taskId)).toMatchObject({
          status: "completed",
          result: "All 412 tests pass on the box.",
        });
      }),
    ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("a task named only by environment inherits the parent's model, within the link", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const thread = yield* makeBoxThread;
      const b = yield* serveBox(thread);
      const offers = yield* SubscriptionRef.make<
        ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
      >([]);
      const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
      const a = yield* makeLaptop(database, offers);
      // The parent runs with full access; the link allows less.
      yield* linkTo(a.links, b, "auto-accept-edits");
      yield* seedParent(a);

      const result = yield* a.call("delegate_task", {
        task: "Run the suite on the box.",
        target: { environmentId: box.environmentId },
      });
      expect(result.isError, JSON.stringify(result.content)).toBe(false);
      // The parent's model, and the link's modes rather than the parent's.
      expect(yield* Ref.get(thread.launchedWith)).toEqual({
        modelSelection,
        runtimeMode: "auto-accept-edits",
        interactionMode: "default",
      });

      // Asking for more than the link allows is still refused there.
      const broader = yield* a.call("delegate_task", {
        task: "Run the suite on the box.",
        target: { environmentId: box.environmentId },
        runtimeMode: "full-access",
        clientRequestId: "broader",
      });
      expect(broader.isError).toBe(true);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("refuses worktree isolation for a task there before launching anything", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const thread = yield* makeBoxThread;
      const b = yield* serveBox(thread);
      const offers = yield* SubscriptionRef.make<
        ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
      >([]);
      const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
      const a = yield* makeLaptop(database, offers);
      yield* linkTo(a.links, b, "auto");
      yield* seedParent(a);

      const result = yield* a.call("delegate_task", {
        task: "Run the suite on the box.",
        target: { environmentId: box.environmentId },
        isolation: "worktree",
      });
      expect(result.isError).toBe(true);
      expect(JSON.stringify(result.content)).toContain("isolation");
      expect(yield* Ref.get(thread.launched)).toBeNull();
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("refuses a task there from a parent fenced for handover before launching anything", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const thread = yield* makeBoxThread;
      const b = yield* serveBox(thread);
      const offers = yield* SubscriptionRef.make<
        ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
      >([]);
      const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
      const a = yield* makeLaptop(database, offers);
      yield* linkTo(a.links, b, "auto");
      yield* seedParent(a);
      yield* a.orchestrator.setThreadAdmissionFence({
        threadId: parentThreadId,
        seat: "System Engineer",
        generation: 15,
        fenceId: "engineer-fence:remote",
        state: "drain_only",
      });

      const result = yield* a.call("delegate_task", {
        task: "Run the suite on the box.",
        target: { environmentId: box.environmentId },
      });
      expect(result.isError).toBe(true);
      expect(JSON.stringify(result.content)).toContain("fenced for a seat handover");
      expect(yield* Ref.get(thread.launched)).toBeNull();
      const parent = yield* a.orchestrator.getThreadProjection(parentThreadId);
      expect(parent.subagents).toHaveLength(0);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("follows an open task again after the laptop restarts", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const thread = yield* makeBoxThread;
      const b = yield* serveBox(thread);
      const offers = yield* SubscriptionRef.make<
        ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
      >([]);
      const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
      // The laptop before the restart delegates, then goes away.
      const delegated = yield* Effect.scoped(
        Effect.gen(function* () {
          const before = yield* makeLaptop(database, offers);
          yield* linkTo(before.links, b, "full-access");
          yield* seedParent(before);
          return yield* delegateToBox(before);
        }),
      );
      // The task finishes on the box while the laptop is down.
      yield* Ref.set(thread.reply, "Finished while you were away.");
      yield* Ref.set(thread.status, "completed");
      yield* Deferred.succeed(thread.finished, undefined);

      const after = yield* makeLaptop(database, offers);
      // The link lives in the laptop's own store, so it needs linking again here.
      yield* linkTo(after.links, b, "full-access");
      yield* after.remote.start();
      const task = yield* taskResult(after, delegated.taskId);
      expect(task).toMatchObject({ status: "completed", result: "Finished while you were away." });
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("fails the task when the box revokes the link, and cancel interrupts it there", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const thread = yield* makeBoxThread;
      const b = yield* serveBox(thread);
      const offers = yield* SubscriptionRef.make<
        ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
      >([]);
      const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
      const a = yield* makeLaptop(database, offers);
      yield* linkTo(a.links, b, "full-access");
      yield* seedParent(a);

      const cancelled = yield* delegateToBox(a);
      const cancel = yield* a.call("task_cancel", {
        taskId: cancelled.taskId,
        reason: "Not needed",
      });
      expect(cancel.structuredContent).toEqual({
        taskId: cancelled.taskId,
        status: "cancel_requested",
      });
      // Cancelling stops the thread there as Stop does: its queue and its own tasks too.
      expect(yield* Ref.get(thread.stops)).toEqual(["thread.stop", "delegated-tasks"]);
      expect(yield* taskResult(a, cancelled.taskId)).toMatchObject({ status: "cancelled" });

      // Cancelling again, once the result is in, still stops what came after it there.
      const again = yield* a.call("task_cancel", {
        taskId: cancelled.taskId,
        clientRequestId: "cancel-again",
      });
      expect(again.structuredContent).toEqual({ taskId: cancelled.taskId, status: "cancelled" });
      expect(yield* Ref.get(thread.interrupted)).toBe(2);
      // ...and a retry of that cancel stops nothing new.
      yield* a.call("task_cancel", { taskId: cancelled.taskId, clientRequestId: "cancel-again" });
      expect(yield* Ref.get(thread.interrupted)).toBe(2);

      // A second task, then the box revokes the link before it ends.
      const revoked = yield* a
        .call("delegate_task", {
          task: "Another one.",
          target: {
            environmentId: box.environmentId,
            providerInstanceId: instanceId,
            model: "gpt-5.4",
          },
          clientRequestId: "second",
        })
        .pipe(Effect.map((result) => result.structuredContent as { taskId: NodeId }));
      const [session] = yield* b.linkedSessions;
      yield* b.auth.revokeSession(session!.sessionId);
      yield* Deferred.succeed(thread.finished, undefined);
      const failed = yield* taskResult(a, revoked.taskId);
      expect(failed?.status).toBe("failed");
      expect(failed?.result).toBe(
        "The linked environment no longer accepts this link. It may have been revoked there; link it again.",
      );
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("a task's result is its own run's whole last reply, not a later run's", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const thread = yield* makeBoxThread;
      const b = yield* serveBox(thread);
      const offers = yield* SubscriptionRef.make<
        ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
      >([]);
      const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
      const a = yield* makeLaptop(database, offers);
      yield* linkTo(a.links, b, "full-access");
      yield* seedParent(a);

      const result = yield* a.call("delegate_task", {
        task: "Review the diff.",
        role: "review",
        target: { environmentId: box.environmentId },
        clientRequestId: "review-on-box",
      });
      expect(result.isError, JSON.stringify(result.content)).toBe(false);
      const { taskId } = result.structuredContent as { taskId: NodeId };
      // The role reaches the thread there, as it does a child here.
      expect(yield* Ref.get(thread.message)).toBe(
        "Act as the review sub-agent for this task.\n\nReview the diff.",
      );

      // A reply longer than one read, then a later run's reply on the same thread.
      const long = "x".repeat(45_000);
      yield* Ref.set(thread.reply, long);
      yield* Ref.set(thread.laterReply, "Someone else asked a follow-up.");
      yield* Ref.set(thread.status, "completed");
      yield* Deferred.succeed(thread.finished, undefined);
      const task = yield* taskResult(a, taskId);
      expect(task?.status).toBe("completed");
      expect(task?.result).toBe(long);
      // Every wait was for the run the launch started.
      const waits = yield* Ref.get(thread.waitedFor);
      expect(waits.length).toBeGreaterThan(0);
      expect(waits.every((runId) => runId === boxRunId)).toBe(true);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("a task whose thread there waits on its own task ends with the answer after it", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const thread = yield* makeBoxThread;
      const b = yield* serveBox(thread);
      const offers = yield* SubscriptionRef.make<
        ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
      >([]);
      const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
      const a = yield* makeLaptop(database, offers);
      yield* linkTo(a.links, b, "full-access");
      yield* seedParent(a);
      const delegated = yield* delegateToBox(a);

      // The task's run there ends after delegating a review of its own.
      yield* Ref.set(thread.nested, true);
      yield* Ref.set(thread.reply, "Started a review; I will answer when it reports.");
      yield* Ref.set(thread.status, "completed");
      yield* Deferred.succeed(thread.finished, undefined);
      const first = yield* Effect.raceFirst(
        Deferred.await(thread.nestedWaiting).pipe(Effect.as("waiting there" as const)),
        taskResult(a, delegated.taskId).pipe(Effect.as("completed here" as const)),
      );
      expect(first).toBe("waiting there");

      // The review reports and wakes the thread there, whose next run answers.
      yield* Ref.set(thread.laterReply, "The review found two issues; both are fixed.");
      yield* Deferred.succeed(thread.nestedSettled, undefined);
      expect(yield* taskResult(a, delegated.taskId)).toMatchObject({
        status: "completed",
        result: "The review found two issues; both are fixed.",
      });
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("the same key from another provider session is another task", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const thread = yield* makeBoxThread;
      const b = yield* serveBox(thread);
      const offers = yield* SubscriptionRef.make<
        ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
      >([]);
      const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
      const a = yield* makeLaptop(database, offers);
      yield* linkTo(a.links, b, "full-access");
      yield* seedParent(a);

      const first = yield* delegateToBox(a);
      const later = yield* a.call(
        "delegate_task",
        {
          task: "Run the full suite on the box.",
          target: { environmentId: box.environmentId },
          clientRequestId: "suite-on-box",
        },
        { ...parentScope, requestNamespace: "provider-session:laptop-parent-2" },
      );
      expect(later.isError, JSON.stringify(later.content)).toBe(false);
      const second = later.structuredContent as {
        taskId: NodeId;
        remoteChild: { threadId: ThreadId };
      };
      expect(second.taskId).not.toBe(first.taskId);
      expect(second.remoteChild.threadId).not.toBe(first.remoteChild.threadId);
      expect((yield* a.orchestrator.getThreadProjection(parentThreadId)).subagents).toHaveLength(2);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect.each([null, "Working before the provider failed."])(
  "reports the failed remote run's error instead of its earlier reply (%s)",
  (reply) =>
    Effect.scoped(
      Effect.gen(function* () {
        const thread = yield* makeBoxThread;
        const b = yield* serveBox(thread);
        const offers = yield* SubscriptionRef.make<
          ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
        >([]);
        const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
        const a = yield* makeLaptop(database, offers);
        yield* linkTo(a.links, b, "full-access");
        yield* seedParent(a);
        const delegated = yield* delegateToBox(a);
        yield* Ref.set(thread.reply, reply);
        const error = "Provider failed: authentication expired on the destination.";
        yield* Ref.set(thread.error, error);
        yield* Ref.set(thread.status, "failed");
        yield* Deferred.succeed(thread.finished, undefined);
        expect(yield* taskResult(a, delegated.taskId)).toMatchObject({
          status: "failed",
          result: error,
        });
        const status = yield* a.call("task_status", { taskId: delegated.taskId });
        expect(status.structuredContent).toMatchObject({
          status: "failed",
          summary: error,
          latestTerminalSummary: error,
        });
        const offered = yield* SubscriptionRef.changes(offers).pipe(
          Stream.filter((seen) => seen.some((offer) => offer.threadId === parentThreadId)),
          Stream.runHead,
        );
        expect(Option.isSome(offered)).toBe(true);
      }),
    ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect.each([false, true])(
  "ignores later-run errors and reads the failed run's full error (ownError=%s)",
  (ownError) =>
    Effect.scoped(
      Effect.gen(function* () {
        const thread = yield* makeBoxThread;
        const b = yield* serveBox(thread);
        const offers = yield* SubscriptionRef.make<
          ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
        >([]);
        const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
        const a = yield* makeLaptop(database, offers);
        yield* linkTo(a.links, b, "full-access");
        yield* seedParent(a);
        const delegated = yield* delegateToBox(a);
        yield* Ref.set(thread.reply, null);
        const error = `Provider failed: ${"detail ".repeat(10_000)}end of error.`;
        if (ownError) yield* Ref.set(thread.error, error);
        yield* Ref.set(thread.laterReply, "A later user run answered.");
        yield* Ref.set(thread.laterError, "Another run's provider error.");
        yield* Ref.set(thread.status, "failed");
        yield* Deferred.succeed(thread.finished, undefined);
        expect(yield* taskResult(a, delegated.taskId)).toMatchObject({
          status: "failed",
          result: ownError
            ? error
            : "(The thread in the linked environment ended without a reply.)",
        });
        expect(yield* Ref.get(thread.waitedFor)).toEqual([boxRunId]);
      }),
    ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("keeps a successful remote reply despite an error item in the run's activity", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const thread = yield* makeBoxThread;
      const b = yield* serveBox(thread);
      const offers = yield* SubscriptionRef.make<
        ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
      >([]);
      const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
      const a = yield* makeLaptop(database, offers);
      yield* linkTo(a.links, b, "full-access");
      yield* seedParent(a);
      const delegated = yield* delegateToBox(a);
      yield* Ref.set(thread.reply, "Recovered and completed the task.");
      yield* Ref.set(thread.error, "A recoverable tool error.");
      yield* Ref.set(thread.status, "completed");
      yield* Deferred.succeed(thread.finished, undefined);
      expect(yield* taskResult(a, delegated.taskId)).toMatchObject({
        status: "completed",
        result: "Recovered and completed the task.",
      });
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("fails the task when its thread there is gone, or the link here is", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const thread = yield* makeBoxThread;
      const b = yield* serveBox(thread);
      const offers = yield* SubscriptionRef.make<
        ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
      >([]);
      const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
      const a = yield* makeLaptop(database, offers);
      yield* linkTo(a.links, b, "full-access");
      yield* seedParent(a);

      yield* Ref.set(thread.gone, true);
      const gone = yield* delegateToBox(a);
      const failed = yield* taskResult(a, gone.taskId);
      expect(failed?.status).toBe("failed");
      expect(failed?.result).toContain("was not found");

      // The link is forgotten here while the task runs there.
      yield* Ref.set(thread.gone, false);
      const forgotten = yield* a
        .call("delegate_task", {
          task: "Another one.",
          target: { environmentId: box.environmentId },
          clientRequestId: "forgotten",
        })
        .pipe(Effect.map((result) => result.structuredContent as { taskId: NodeId }));
      yield* a.links.unlink(box.environmentId);
      yield* Ref.set(thread.status, "completed");
      yield* Deferred.succeed(thread.finished, undefined);
      const unlinked = yield* taskResult(a, forgotten.taskId);
      expect(unlinked?.status).toBe("failed");
      expect(unlinked?.result).toContain("not linked to");
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("cancel ends the task here even when the link is gone", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const thread = yield* makeBoxThread;
      const b = yield* serveBox(thread);
      const offers = yield* SubscriptionRef.make<
        ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
      >([]);
      const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
      const a = yield* makeLaptop(database, offers);
      yield* linkTo(a.links, b, "full-access");
      yield* seedParent(a);

      const delegated = yield* delegateToBox(a);
      yield* a.links.unlink(box.environmentId);
      const cancel = yield* a.call("task_cancel", { taskId: delegated.taskId });
      expect(cancel.structuredContent).toEqual({
        taskId: delegated.taskId,
        status: "cancel_requested",
      });
      const task = yield* taskResult(a, delegated.taskId);
      expect(task?.status).toBe("cancelled");
      expect(task?.result).toContain("could not be stopped in Box");
      expect(yield* Ref.get(thread.interrupted)).toBe(0);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("a parent stopped while the task's result is read still stops its thread there", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const thread = yield* makeBoxThread;
      const b = yield* serveBox(thread);
      const offers = yield* SubscriptionRef.make<
        ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
      >([]);
      const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
      const a = yield* makeLaptop(database, offers);
      yield* linkTo(a.links, b, "full-access");
      yield* seedParent(a);
      const delegated = yield* delegateToBox(a);

      // The task's run ends there, and while the follower reads its reply,
      // the parent here is stopped: more work may follow that run there.
      yield* Ref.set(thread.holdRead, true);
      yield* Ref.set(thread.reply, "Done there.");
      yield* Ref.set(thread.status, "completed");
      yield* Deferred.succeed(thread.finished, undefined);
      yield* Deferred.await(thread.readStarted);
      yield* a.threads.stopDelegatedTasks({
        threadId: parentThreadId,
        commandId: CommandId.make("command:stop:laptop-parent-mid-read"),
      });
      yield* Deferred.succeed(thread.releaseRead, undefined);

      // The Stop's result stands, and the thread there is still stopped.
      expect(yield* taskResult(a, delegated.taskId)).toMatchObject({ status: "interrupted" });
      yield* Deferred.await(thread.interruptedOnce);
      expect(yield* Ref.get(thread.stops)).toContain("thread.stop");
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("a stop the box refuses because the parent was lowered ends instead of retrying", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const thread = yield* makeBoxThread;
      const b = yield* serveBox(thread);
      const offers = yield* SubscriptionRef.make<
        ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
      >([]);
      const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
      const a = yield* makeLaptop(database, offers);
      yield* linkTo(a.links, b, "full-access");
      yield* seedParent(a);
      const delegated = yield* delegateToBox(a);

      // The parent is lowered below the full-access thread there, then stopped.
      yield* a.orchestrator.dispatch({
        type: "thread.runtime-mode.set",
        commandId: CommandId.make("command:lower:laptop-parent"),
        threadId: parentThreadId,
        runtimeMode: "approval-required",
      });
      yield* a.threads.stopDelegatedTasks({
        threadId: parentThreadId,
        commandId: CommandId.make("command:stop:laptop-parent-lowered"),
      });

      // The box refuses that stop; the follower records it as settled and
      // stops, so nothing retries it, now or after a restart.
      const settled = yield* a.orchestrator
        .streamStoredEventsFrom({
          threadId: parentThreadId,
          afterSequence: 0,
          eventType: "subagent.updated",
        })
        .pipe(
          Stream.filter(
            (stored) =>
              stored.event.type === "subagent.updated" &&
              stored.event.payload.id === delegated.taskId &&
              stored.event.payload.remoteChild?.stoppedThere === true,
          ),
          Stream.runHead,
        );
      expect(Option.isSome(settled)).toBe(true);
      expect(yield* Ref.get(thread.stops)).toEqual([]);
      expect(yield* a.projections.getOpenRemoteDelegatedTasks).toEqual([]);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("stopping the parent stops its task there", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const thread = yield* makeBoxThread;
      const b = yield* serveBox(thread);
      const offers = yield* SubscriptionRef.make<
        ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
      >([]);
      const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
      const a = yield* makeLaptop(database, offers);
      yield* linkTo(a.links, b, "full-access");
      yield* seedParent(a);

      const delegated = yield* delegateToBox(a);
      // What the delegated-tasks.stop effect runs once the parent's Stop commits.
      yield* a.threads.stopDelegatedTasks({
        threadId: parentThreadId,
        commandId: CommandId.make("command:stop:laptop-parent"),
        reason: "User stopped",
      });
      expect(yield* taskResult(a, delegated.taskId)).toMatchObject({
        status: "interrupted",
        result: "Stopped with its parent: User stopped",
      });
      // The follower sees it ended here and stops it there.
      yield* Deferred.await(thread.interruptedOnce);
      expect(yield* Ref.get(thread.interrupted)).toBe(1);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

/** A follower retry schedule the test steps: each failed attempt is offered, then waits for `retry`. */
const steppedRetries = Effect.gen(function* () {
  const failed = yield* Queue.unbounded<void>();
  const retry = yield* Queue.unbounded<void>();
  const schedule = Schedule.forever.pipe(
    Schedule.tap(() => Queue.offer(failed, undefined).pipe(Effect.andThen(Queue.take(retry)))),
  );
  return { failed, retry, schedule };
});

/** Waits until the task here records that the `stopCount`th Stop after its result reached there. */
const stoppedThere = (
  laptopEnv: Effect.Success<ReturnType<typeof makeLaptop>>,
  taskId: NodeId,
  // `null` for a cancel's stop, which carries no count.
  stopCount: number | null = 1,
) =>
  laptopEnv.orchestrator
    .streamStoredEventsFrom({
      threadId: parentThreadId,
      afterSequence: 0,
      eventType: "subagent.updated",
    })
    .pipe(
      Stream.filter(
        (stored) =>
          stored.event.type === "subagent.updated" &&
          stored.event.payload.id === taskId &&
          stored.event.payload.remoteChild?.stoppedThere === true &&
          stored.event.payload.remoteChild.stopCount === (stopCount ?? undefined),
      ),
      Stream.runHead,
      Effect.map((stored) =>
        Option.isSome(stored) && stored.value.event.type === "subagent.updated"
          ? stored.value.event.payload
          : undefined,
      ),
    );

it.effect("stopping the parent stops follow-up work on a task there that has its result", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const thread = yield* makeBoxThread;
      const b = yield* serveBox(thread);
      const offers = yield* SubscriptionRef.make<
        ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
      >([]);
      const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
      const a = yield* makeLaptop(database, offers);
      yield* a.remote.start();
      yield* linkTo(a.links, b, "full-access");
      yield* seedParent(a);
      const delegated = yield* delegateToBox(a);
      yield* Ref.set(thread.reply, "All green.");
      yield* Ref.set(thread.status, "completed");
      yield* Deferred.succeed(thread.finished, undefined);
      expect(yield* taskResult(a, delegated.taskId)).toMatchObject({
        status: "completed",
        result: "All green.",
      });

      // The parent sends the thread there a follow-up, which starts a run there.
      const sent = yield* a.call("t3_thread_send", {
        environmentId: box.environmentId,
        threadId: delegated.remoteChild.threadId,
        message: "Now run the slow suite too.",
      });
      expect(sent.isError, JSON.stringify(sent.content)).toBe(false);
      expect(yield* Ref.get(thread.sent)).toEqual(["Now run the slow suite too."]);
      expect(yield* Ref.get(thread.interrupted)).toBe(0);

      yield* a.threads.stopDelegatedTasks({
        threadId: parentThreadId,
        commandId: CommandId.make("command:stop:laptop-parent-after-result"),
      });
      // The thread there is stopped as Stop does, and the task keeps its result.
      const task = yield* stoppedThere(a, delegated.taskId);
      expect(yield* Ref.get(thread.stops)).toEqual(["thread.stop", "delegated-tasks"]);
      expect(task).toMatchObject({ status: "completed", result: "All green." });
      expect(yield* a.projections.getOpenRemoteDelegatedTasks).toEqual([]);

      // A second Stop owes a second stop there, not a replay of the first.
      yield* a.threads.stopDelegatedTasks({
        threadId: parentThreadId,
        commandId: CommandId.make("command:stop:laptop-parent-again"),
      });
      expect(yield* stoppedThere(a, delegated.taskId, 2)).toMatchObject({ status: "completed" });
      expect(yield* Ref.get(thread.interrupted)).toBe(2);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("a delayed Stop acknowledgement leaves a newer Stop owed", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const thread = yield* makeBoxThread;
      const b = yield* serveBox(thread);
      const offers = yield* SubscriptionRef.make<
        ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
      >([]);
      const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
      const a = yield* makeLaptop(database, offers);
      yield* a.remote.start();
      yield* linkTo(a.links, b, "full-access");
      yield* seedParent(a);
      const delegated = yield* delegateToBox(a);
      yield* Ref.set(thread.reply, "All green.");
      yield* Ref.set(thread.status, "completed");
      yield* Deferred.succeed(thread.finished, undefined);
      yield* taskResult(a, delegated.taskId);

      yield* Ref.set(thread.holdFirstStop, true);
      yield* a.threads.stopDelegatedTasks({
        threadId: parentThreadId,
        commandId: CommandId.make("command:stop:delayed-first"),
      });
      yield* Deferred.await(thread.stopStarted);
      // Work starts after the first Stop landed there, but before its acknowledgement returns.
      yield* a.call("t3_thread_send", {
        environmentId: box.environmentId,
        threadId: delegated.remoteChild.threadId,
        message: "Run another check.",
      });
      yield* a.threads.stopDelegatedTasks({
        threadId: parentThreadId,
        commandId: CommandId.make("command:stop:delayed-second"),
      });
      const pending = yield* a.threads.getThreadRecords(parentThreadId, ["subagents"]);
      expect(
        pending.subagents.find((task) => task.id === delegated.taskId)?.remoteChild,
      ).toMatchObject({ stoppedThere: false, stopCount: 2 });
      yield* Deferred.succeed(thread.releaseStop, undefined);
      expect(yield* stoppedThere(a, delegated.taskId, 2)).toMatchObject({
        status: "completed",
        result: "All green.",
      });
      expect(yield* Ref.get(thread.interrupted)).toBe(2);
      expect(yield* a.projections.getOpenRemoteDelegatedTasks).toEqual([]);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("a Stop on a task that has its result reaches there after a restart", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const thread = yield* makeBoxThread;
      const b = yield* serveBox(thread);
      const offers = yield* SubscriptionRef.make<
        ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
      >([]);
      const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
      const linking = yield* layerLinkingEnvironment(laptop).pipe(Layer.build);
      // The laptop records the Stop, then goes away before its follower sends it.
      const delegated = yield* Effect.scoped(
        Effect.gen(function* () {
          const before = yield* makeLaptop(database, offers, linking);
          yield* linkTo(before.links, b, "full-access");
          yield* seedParent(before);
          const task = yield* delegateToBox(before);
          yield* Ref.set(thread.status, "completed");
          yield* Deferred.succeed(thread.finished, undefined);
          yield* taskResult(before, task.taskId);
          yield* before.threads.stopDelegatedTasks({
            threadId: parentThreadId,
            commandId: CommandId.make("command:stop:laptop-parent-before-restart"),
          });
          return task;
        }),
      );
      expect(yield* Ref.get(thread.interrupted)).toBe(0);

      const after = yield* makeLaptop(database, offers, linking);
      expect(yield* after.projections.getOpenRemoteDelegatedTasks).toEqual([
        { parentThreadId, taskId: delegated.taskId },
      ]);
      yield* after.remote.start();
      expect(yield* stoppedThere(after, delegated.taskId)).toMatchObject({ status: "completed" });
      expect(yield* Ref.get(thread.stops)).toEqual(["thread.stop", "delegated-tasks"]);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("a parent stopped while the box is unreachable still stops its task there", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const thread = yield* makeBoxThread;
      const b = yield* serveBox(thread);
      const offers = yield* SubscriptionRef.make<
        ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
      >([]);
      const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
      const retries = yield* steppedRetries;
      const a = yield* makeLaptop(database, offers).pipe(
        Effect.provideService(RemoteDelegation.FollowRetrySchedule, retries.schedule),
      );
      yield* linkTo(a.links, b, "full-access");
      yield* seedParent(a);
      // The box sleeps as soon as the task is there, so its follower's first attempt fails.
      yield* Ref.set(
        thread.afterLaunch,
        Ref.set(b.descriptor, descriptorOf("environment-elsewhere", "Elsewhere")),
      );
      const delegated = yield* delegateToBox(a);
      yield* Queue.take(retries.failed);
      // The parent is stopped meanwhile.
      yield* a.threads.stopDelegatedTasks({
        threadId: parentThreadId,
        commandId: CommandId.make("command:stop:laptop-parent-offline"),
      });
      expect(yield* taskResult(a, delegated.taskId)).toMatchObject({ status: "interrupted" });

      // Once the box is back, the follower's next attempt stops the task there.
      yield* Ref.set(b.descriptor, box);
      yield* Queue.offer(retries.retry, undefined);
      yield* Deferred.await(thread.interruptedOnce);
      expect(yield* Ref.get(thread.interrupted)).toBe(1);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("a task cancelled while the box is unreachable is stopped there after a restart", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const thread = yield* makeBoxThread;
      const b = yield* serveBox(thread);
      const offers = yield* SubscriptionRef.make<
        ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
      >([]);
      const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
      // Its links outlive the restart, so the box knows it as the same link session.
      const linking = yield* layerLinkingEnvironment(laptop).pipe(Layer.build);
      // The laptop cancels while the box sleeps, then restarts before it wakes.
      const delegated = yield* Effect.scoped(
        Effect.gen(function* () {
          const before = yield* makeLaptop(database, offers, linking);
          yield* linkTo(before.links, b, "full-access");
          yield* seedParent(before);
          const task = yield* delegateToBox(before);
          yield* Ref.set(b.descriptor, descriptorOf("environment-elsewhere", "Elsewhere"));
          yield* before.call("task_cancel", { taskId: task.taskId });
          expect(yield* taskResult(before, task.taskId)).toMatchObject({ status: "cancelled" });
          return task;
        }),
      );
      expect(yield* Ref.get(thread.interrupted)).toBe(0);

      yield* Ref.set(b.descriptor, box);
      const after = yield* makeLaptop(database, offers, linking);
      yield* after.remote.start();
      yield* Deferred.await(thread.interruptedOnce);
      // Once the stop is recorded, nothing is owed there any more.
      yield* stoppedThere(after, delegated.taskId, null);
      expect(yield* after.projections.getOpenRemoteDelegatedTasks).toEqual([]);
      expect(yield* Ref.get(thread.stops)).toEqual(["thread.stop", "delegated-tasks"]);
      // The result here is still the cancel's.
      expect(yield* taskResult(after, delegated.taskId)).toMatchObject({ status: "cancelled" });
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

const handoverFence = {
  threadId: parentThreadId,
  seat: "System Engineer",
  generation: 15,
  fenceId: "engineer-fence:in-flight",
} as const;

/** The parent's turn ends, so only owed work keeps a settled fence away. */
const completeParent = (laptopEnv: Effect.Success<ReturnType<typeof makeLaptop>>, label: string) =>
  Effect.gen(function* () {
    const active = (yield* laptopEnv.orchestrator.getThreadProjection(parentThreadId)).runs[0]!;
    const now = yield* DateTime.now;
    yield* laptopEnv.sink.write({
      commandId: CommandId.make(`command:complete-parent:${label}`),
      events: [
        {
          id: EventId.make(`event:complete-parent:${label}`),
          type: "run.updated",
          threadId: parentThreadId,
          runId: parentRunId,
          occurredAt: now,
          payload: { ...active, status: "completed", completedAt: now },
        },
      ],
    });
  });

it.effect("refuses a task there when a settled fence commits during the project lookup", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const thread = yield* makeBoxThread;
      const b = yield* serveBox(thread);
      const offers = yield* SubscriptionRef.make<
        ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
      >([]);
      const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
      const lookupRequested = yield* Deferred.make<void>();
      const allowLookup = yield* Deferred.make<void>();
      const a = yield* makeLaptop(database, offers, undefined, {
        beforeRemoteProjectLookup: Deferred.succeed(lookupRequested, undefined).pipe(
          Effect.andThen(Deferred.await(allowLookup)),
        ),
      });
      yield* linkTo(a.links, b, "auto");
      yield* seedParent(a);
      const pending = yield* a
        .call("delegate_task", {
          task: "Run the suite on the box.",
          target: { environmentId: box.environmentId },
        })
        .pipe(Effect.forkScoped);
      yield* Deferred.await(lookupRequested);
      yield* completeParent(a, "during-lookup");
      const fenced = yield* a.orchestrator.setThreadAdmissionFence({
        ...handoverFence,
        state: "drain_only",
        requireSettled: true,
      });
      expect(fenced.outstandingTaskCount).toBe(0);
      yield* Deferred.succeed(allowLookup, undefined);

      const result = yield* Fiber.join(pending);
      expect(result.isError).toBe(true);
      expect(JSON.stringify(result.content)).toContain("fenced for a seat handover");
      expect(yield* Ref.get(thread.launched), "nothing launched there after the fence").toBeNull();
      expect((yield* a.orchestrator.getThreadProjection(parentThreadId)).subagents).toHaveLength(0);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("a settled fence waits for a launch there that is still in flight", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const thread = yield* makeBoxThread;
      const b = yield* serveBox(thread);
      const offers = yield* SubscriptionRef.make<
        ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
      >([]);
      const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
      const a = yield* makeLaptop(database, offers);
      yield* linkTo(a.links, b, "full-access");
      yield* seedParent(a);
      // While the box takes the launch, the parent's turn ends and the handover asks to settle.
      const during = yield* Ref.make<
        | {
            readonly outstanding: number;
            readonly settled: Exit.Exit<unknown, unknown>;
          }
        | undefined
      >(undefined);
      yield* Ref.set(
        thread.afterLaunch,
        Effect.gen(function* () {
          yield* completeParent(a, "during-launch").pipe(Effect.orDie);
          const settled = yield* a.orchestrator
            .setThreadAdmissionFence({
              ...handoverFence,
              state: "drain_only",
              requireSettled: true,
            })
            .pipe(Effect.exit);
          const { outstandingTaskCount } = yield* a.orchestrator
            .getThreadAdmissionFence(parentThreadId)
            .pipe(Effect.orDie);
          yield* Ref.set(during, { outstanding: outstandingTaskCount, settled });
        }),
      );

      const result = yield* a.call("delegate_task", {
        task: "Run the suite on the box.",
        target: { environmentId: box.environmentId },
      });
      const seen = yield* Ref.get(during);
      expect(seen?.outstanding, "the launch in flight is owed work").toBe(1);
      expect(Exit.isFailure(seen!.settled), "no settled fence while the launch is in flight").toBe(
        true,
      );
      expect(JSON.stringify(seen!.settled)).toContain("unsettled");

      // The parent's turn ended, so nothing here can own the thread there: it is stopped there.
      expect(result.isError).toBe(true);
      expect(yield* Ref.get(thread.launched)).not.toBeNull();
      expect(yield* Ref.get(thread.stops)).toContain("thread.stop");
      expect((yield* a.orchestrator.getThreadProjection(parentThreadId)).subagents).toHaveLength(0);
      const fenced = yield* a.orchestrator.setThreadAdmissionFence({
        ...handoverFence,
        state: "drain_only",
        requireSettled: true,
      });
      expect(fenced.fence?.state).toBe("drain_only");
      expect(fenced.outstandingTaskCount).toBe(0);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("a draining fence set during a launch there keeps the task it launched", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const thread = yield* makeBoxThread;
      const b = yield* serveBox(thread);
      const offers = yield* SubscriptionRef.make<
        ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
      >([]);
      const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
      const a = yield* makeLaptop(database, offers);
      yield* linkTo(a.links, b, "full-access");
      yield* seedParent(a);
      yield* Ref.set(
        thread.afterLaunch,
        a.orchestrator
          .setThreadAdmissionFence({ ...handoverFence, state: "drain_only" })
          .pipe(Effect.orDie, Effect.asVoid),
      );

      const delegated = yield* delegateToBox(a);
      expect(delegated.remoteChild.threadId).toBe(yield* Ref.get(thread.launched));
      const readback = yield* a.orchestrator.getThreadAdmissionFence(parentThreadId);
      expect(readback.fence?.state).toBe("drain_only");
      expect(readback.outstandingTaskCount, "the task, counted once").toBe(1);
      expect(yield* Ref.get(thread.stops)).toEqual([]);

      // It drains as any task does: its result still reaches the fenced parent.
      yield* Ref.set(thread.reply, "Suite passed.");
      yield* Ref.set(thread.status, "completed");
      yield* Deferred.succeed(thread.finished, undefined);
      expect(yield* taskResult(a, delegated.taskId)).toMatchObject({
        status: "completed",
        result: "Suite passed.",
      });
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect(
  "keeps a launch whose answer was lost owed until it is stopped there, across a restart",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const thread = yield* makeBoxThread;
        const b = yield* serveBox(thread);
        const offers = yield* SubscriptionRef.make<
          ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
        >([]);
        const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
        const linking = yield* layerLinkingEnvironment(laptop).pipe(Layer.build);
        const launchedThere = yield* Effect.scoped(
          Effect.gen(function* () {
            const retries = yield* steppedRetries;
            const before = yield* makeLaptop(database, offers, linking).pipe(
              Effect.provideService(RemoteDelegation.FollowRetrySchedule, retries.schedule),
            );
            yield* linkTo(before.links, b, "full-access");
            yield* seedParent(before);
            // The box takes the launch, then drops off before its answer arrives here.
            yield* Ref.set(
              thread.afterLaunch,
              Ref.set(b.descriptor, descriptorOf("environment-elsewhere", "Elsewhere")).pipe(
                Effect.andThen(Ref.set(thread.afterLaunch, Effect.void)),
                Effect.andThen(Effect.die("The answer to the launch was lost.")),
              ),
            );
            const result = yield* before.call("delegate_task", {
              task: "Run the suite on the box.",
              target: { environmentId: box.environmentId },
              clientRequestId: "suite-lost-answer",
            });
            expect(result.isError).toBe(true);
            const launched = yield* Ref.get(thread.launched);
            expect(launched).not.toBeNull();
            expect(
              (yield* before.orchestrator.getThreadAdmissionFence(parentThreadId))
                .outstandingTaskCount,
              "the launch whose answer was lost is owed work",
            ).toBe(1);
            // Following up can't reach the box yet, so the launch stays owed here.
            yield* Queue.take(retries.failed);
            yield* completeParent(before, "lost-answer");
            const unsettled = yield* before.orchestrator
              .setThreadAdmissionFence({
                ...handoverFence,
                state: "drain_only",
                requireSettled: true,
              })
              .pipe(Effect.flip);
            expect(unsettled).toMatchObject({ reason: "unsettled" });
            expect(
              (yield* before.orchestrator.getThreadAdmissionFence(parentThreadId))
                .outstandingTaskCount,
            ).toBe(1);
            return launched;
          }),
        );
        expect(yield* Ref.get(thread.stops)).toEqual([]);

        // After the restart, with the box back, the launch is found there and stopped.
        yield* Ref.set(b.descriptor, box);
        const released = yield* Queue.unbounded<string>();
        const after = yield* makeLaptop(database, offers, linking, { released });
        yield* after.remote.start();
        yield* Deferred.await(thread.interruptedOnce);
        expect(yield* Ref.get(thread.launched), "the same thread there, not a new one").toBe(
          launchedThere,
        );
        expect(yield* Ref.get(thread.stops)).toContain("thread.stop");
        yield* Queue.take(released);
        expect(
          (yield* after.orchestrator.getThreadAdmissionFence(parentThreadId)).outstandingTaskCount,
        ).toBe(0);
        const fenced = yield* after.orchestrator.setThreadAdmissionFence({
          ...handoverFence,
          state: "drain_only",
          requireSettled: true,
        });
        expect(fenced.fence?.state).toBe("drain_only");
        expect(
          (yield* after.orchestrator.getThreadProjection(parentThreadId)).subagents,
        ).toHaveLength(0);
      }),
    ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("a task whose thread there has no run ends with its last reply", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const thread = yield* makeBoxThread;
      const b = yield* serveBox(thread);
      const offers = yield* SubscriptionRef.make<
        ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
      >([]);
      const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
      const a = yield* makeLaptop(database, offers);
      yield* linkTo(a.links, b, "full-access");
      yield* seedParent(a);
      // As a task recorded before its run was kept, whose thread there is idle.
      yield* Ref.set(thread.runless, true);
      yield* Ref.set(thread.reply, "Done before it was followed.");

      const delegated = yield* delegateToBox(a);
      expect(yield* taskResult(a, delegated.taskId)).toMatchObject({
        status: "completed",
        result: "Done before it was followed.",
      });
      // One look, not a loop.
      expect(yield* Ref.get(thread.waitedFor)).toEqual([undefined]);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("a local task runs in this thread's project", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const offers = yield* SubscriptionRef.make<
        ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
      >([]);
      const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
      const a = yield* makeLaptop(database, offers);
      yield* seedParent(a);

      const result = yield* a.call("delegate_task", {
        task: "Run it here.",
        target: { projectId: "project:elsewhere" },
      });
      expect(result.isError).toBe(true);
      expect(JSON.stringify(result.content)).toContain("invalid_request");
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

/** Warnings that a launch there stays owed, as the laptop logs them while `observe` runs. */
const owedWarnings = Effect.gen(function* () {
  const warnings = yield* Queue.unbounded<string>();
  const logger = Logger.make(({ message }) => {
    const text = (Array.isArray(message) ? message : [message]).map(String).join(" ");
    if (text.includes("stays owed")) Queue.offerUnsafe(warnings, text);
  });
  return {
    warnings,
    observe: <A, E, R>(effect: Effect.Effect<A, E, R>) =>
      Effect.provideService(effect, Logger.CurrentLoggers, new Set([logger])),
  };
});

const lateLaunch = (key: string) => ({
  projectId: boxProject,
  title: "Laptop parent",
  modelSelection,
  message: "Run only while the parent authorizes it.",
  clientRequestId: `delegate:${parentThreadId}:${key}`,
});

it.effect("a Stop withdraws a launch still on its way there, which is then refused there", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const thread = yield* makeBoxThread;
      const b = yield* serveBox(thread);
      const offers = yield* SubscriptionRef.make<
        ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
      >([]);
      const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
      const released = yield* Queue.unbounded<string>();
      const a = yield* makeLaptop(database, offers, undefined, { released });
      yield* linkTo(a.links, b, "full-access");
      yield* seedParent(a);
      yield* a.remote.start();
      const arrived = yield* Deferred.make<void>();
      const deliver = yield* Deferred.make<void>();
      yield* Ref.set(
        thread.beforeAccept,
        Deferred.succeed(arrived, undefined).pipe(Effect.andThen(Deferred.await(deliver))),
      );
      const caller = yield* a
        .call("delegate_task", {
          task: "Run only while the parent authorizes it.",
          target: { environmentId: box.environmentId, projectId: boxProject },
          clientRequestId: "delayed-original",
        })
        .pipe(Effect.forkScoped);
      yield* Deferred.await(arrived);
      expect(
        (yield* a.orchestrator.getThreadAdmissionFence(parentThreadId)).outstandingTaskCount,
      ).toBe(1);

      yield* a.orchestrator.dispatch({
        type: "thread.stop",
        threadId: parentThreadId,
        commandId: CommandId.make("command:stop:delayed-original"),
      });
      yield* Queue.take(released);
      expect(yield* Ref.get(thread.withdrawals)).toBe(1);
      expect(
        (yield* a.orchestrator.getThreadAdmissionFence(parentThreadId)).outstandingTaskCount,
      ).toBe(0);

      // The original request reaches the launch only now.
      yield* Deferred.succeed(deliver, undefined);
      const result = yield* Fiber.join(caller);
      expect(result.isError).toBe(true);
      expect(yield* Ref.get(thread.refusedLaunches)).toBe(1);
      expect(yield* Ref.get(thread.launched), "no thread there after Stop").toBeNull();
      expect(yield* Ref.get(thread.stops)).toEqual([]);
      expect((yield* a.orchestrator.getThreadProjection(parentThreadId)).subagents).toHaveLength(0);
      expect(yield* a.threads.listLinkedDelegationReservations).toEqual([]);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect(
  "recovery after Stop, a drain fence and a restart withdraws a launch that never arrived",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const thread = yield* makeBoxThread;
        const b = yield* serveBox(thread);
        const offers = yield* SubscriptionRef.make<
          ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
        >([]);
        const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
        const linking = yield* layerLinkingEnvironment(laptop).pipe(Layer.build);
        yield* Effect.scoped(
          Effect.gen(function* () {
            const retries = yield* steppedRetries;
            const a = yield* makeLaptop(database, offers, linking).pipe(
              Effect.provideService(RemoteDelegation.FollowRetrySchedule, retries.schedule),
            );
            yield* linkTo(a.links, b, "full-access");
            yield* seedParent(a);
            // The link fails its identity check before the launch is sent.
            yield* Ref.set(b.descriptor, descriptorOf("environment-elsewhere", "Elsewhere"));
            const result = yield* a.call("delegate_task", {
              task: "Run only while the parent authorizes it.",
              target: { environmentId: box.environmentId, projectId: boxProject },
              clientRequestId: "not-received",
            });
            expect(result.isError).toBe(true);
            yield* Queue.take(retries.failed);
            expect(yield* Ref.get(thread.launched)).toBeNull();
            yield* a.orchestrator.dispatch({
              type: "thread.stop",
              threadId: parentThreadId,
              commandId: CommandId.make("command:stop:not-received"),
            });
            const fenced = yield* a.orchestrator.setThreadAdmissionFence({
              ...handoverFence,
              state: "drain_only",
            });
            expect(fenced.fence?.state).toBe("drain_only");
            expect(fenced.outstandingTaskCount).toBe(1);
          }),
        );

        yield* Ref.set(b.descriptor, box);
        const released = yield* Queue.unbounded<string>();
        const after = yield* makeLaptop(database, offers, linking, { released });
        yield* after.remote.start();
        yield* Queue.take(released);
        const readback = yield* after.orchestrator.getThreadAdmissionFence(parentThreadId);
        expect(readback.fence?.state).toBe("drain_only");
        expect(readback.outstandingTaskCount).toBe(0);
        expect(yield* Ref.get(thread.withdrawals)).toBe(1);
        expect(
          yield* Ref.get(thread.launched),
          "no first launch after Stop and a drain fence",
        ).toBeNull();
        expect(yield* Ref.get(thread.stops)).toEqual([]);

        // Should the original request arrive after all, it is refused there.
        const late = yield* after.forwarding
          .call(
            parentScope,
            ProjectToolkit.tools.t3_thread_launch,
            box.environmentId,
            lateLaunch("not-received"),
          )
          .pipe(Effect.flip);
        expect(late.code, late.message).toBe("orchestration_error");
        expect(yield* Ref.get(thread.refusedLaunches)).toBe(1);
        expect(yield* Ref.get(thread.launched)).toBeNull();
      }),
    ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("a peer too old to withdraw keeps a lost launch owed until it can answer", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const thread = yield* makeBoxThread;
      const b = yield* serveBox(thread);
      const offers = yield* SubscriptionRef.make<
        ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
      >([]);
      const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
      const linking = yield* layerLinkingEnvironment(laptop).pipe(Layer.build);
      const owed = yield* owedWarnings;
      yield* Ref.set(b.absentTools, new Set(["t3_thread_launch_withdraw"]));
      const child = yield* Effect.scoped(
        Effect.gen(function* () {
          const a = yield* makeLaptop(database, offers, linking);
          yield* linkTo(a.links, b, "full-access");
          yield* seedParent(a);
          // The box takes the launch and its answer is lost.
          yield* Ref.set(
            thread.afterLaunch,
            Ref.set(thread.afterLaunch, Effect.void).pipe(
              Effect.andThen(Effect.die("The answer to the launch was lost.")),
            ),
          );
          const result = yield* owed.observe(
            a.call("delegate_task", {
              task: "Stay running.",
              target: { environmentId: box.environmentId },
              clientRequestId: "old-peer-lost",
            }),
          );
          expect(result.isError).toBe(true);
          expect(yield* Queue.take(b.absentCalls)).toBe("t3_thread_launch_withdraw");
          yield* Queue.take(owed.warnings);
          yield* completeParent(a, "old-peer");
          const unsettled = yield* a.orchestrator
            .setThreadAdmissionFence({
              ...handoverFence,
              state: "drain_only",
              requireSettled: true,
            })
            .pipe(Effect.flip);
          expect(unsettled).toMatchObject({ reason: "unsettled" });
          const fenced = yield* a.orchestrator.setThreadAdmissionFence({
            ...handoverFence,
            state: "drain_only",
          });
          expect(fenced.outstandingTaskCount, "the lost launch is still owed").toBe(1);
          return yield* Ref.get(thread.launched);
        }),
      );
      expect(child).not.toBeNull();
      expect(yield* Ref.get(thread.stops)).toEqual([]);

      // A restart asks again and still cannot learn the outcome there.
      yield* Effect.scoped(
        Effect.gen(function* () {
          const restarted = yield* makeLaptop(database, offers, linking);
          yield* owed.observe(restarted.remote.start());
          yield* Queue.take(b.absentCalls);
          yield* Queue.take(owed.warnings);
          expect(
            (yield* restarted.orchestrator.getThreadAdmissionFence(parentThreadId))
              .outstandingTaskCount,
          ).toBe(1);
        }),
      );
      expect(yield* Ref.get(thread.stops)).toEqual([]);
      expect(yield* Ref.get(thread.launched)).toBe(child);

      // Once the box can answer, its definite answer settles it: the thread is stopped there.
      yield* Ref.set(b.absentTools, new Set());
      const released = yield* Queue.unbounded<string>();
      const upgraded = yield* makeLaptop(database, offers, linking, { released });
      yield* upgraded.remote.start();
      yield* Queue.take(released);
      expect(yield* Ref.get(thread.stops)).toContain("thread.stop");
      expect(yield* Ref.get(thread.launched), "the same thread there, not a new one").toBe(child);
      const settled = yield* upgraded.orchestrator.getThreadAdmissionFence(parentThreadId);
      expect(settled.outstandingTaskCount).toBe(0);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("forgetting or remaking the link keeps a lost launch owed", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const thread = yield* makeBoxThread;
      const b = yield* serveBox(thread);
      const offers = yield* SubscriptionRef.make<
        ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
      >([]);
      const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
      const linking = yield* layerLinkingEnvironment(laptop).pipe(Layer.build);
      const owed = yield* owedWarnings;
      yield* Effect.scoped(
        Effect.gen(function* () {
          const retries = yield* steppedRetries;
          const a = yield* makeLaptop(database, offers, linking).pipe(
            Effect.provideService(RemoteDelegation.FollowRetrySchedule, retries.schedule),
          );
          yield* linkTo(a.links, b, "full-access");
          yield* seedParent(a);
          yield* Ref.set(
            thread.afterLaunch,
            Ref.set(b.descriptor, descriptorOf("environment-elsewhere", "Elsewhere")).pipe(
              Effect.andThen(Effect.die("Drop the reply after launch.")),
            ),
          );
          const result = yield* a.call("delegate_task", {
            task: "Stay running.",
            target: { environmentId: box.environmentId },
            clientRequestId: "lost-then-forgotten",
          });
          expect(result.isError).toBe(true);
          yield* Queue.take(retries.failed);
          expect(yield* Ref.get(thread.launched)).not.toBeNull();
          yield* completeParent(a, "lost-then-forgotten");
          expect(yield* a.links.unlink(box.environmentId)).toBe(true);
        }),
      );
      const withdrawalsBefore = yield* Ref.get(thread.withdrawals);

      // Forgotten: nothing here can reach it, so it stays owed.
      yield* Ref.set(b.descriptor, box);
      yield* Effect.scoped(
        Effect.gen(function* () {
          const after = yield* makeLaptop(database, offers, linking);
          yield* owed.observe(after.remote.start());
          yield* Queue.take(owed.warnings);
          expect(yield* Ref.get(thread.stops)).toEqual([]);
          expect(yield* Ref.get(thread.status)).toBe("running");
          expect(
            (yield* after.orchestrator.getThreadProjection(parentThreadId)).subagents,
          ).toHaveLength(0);
          const set = yield* after.orchestrator
            .setThreadAdmissionFence({
              ...handoverFence,
              state: "drain_only",
              requireSettled: true,
            })
            .pipe(Effect.exit);
          expect(Exit.isFailure(set), "a known live launch still holds the settled fence").toBe(
            true,
          );
          // Linking again starts another session there, which cannot name that launch.
          yield* linkTo(after.links, b, "full-access");
        }),
      );
      const remade = yield* makeLaptop(database, offers, linking);
      yield* owed.observe(remade.remote.start());
      yield* Queue.take(owed.warnings);
      expect(yield* Ref.get(thread.withdrawals), "nothing asked through another session").toBe(
        withdrawalsBefore,
      );
      expect(yield* Ref.get(thread.stops)).toEqual([]);
      expect(
        (yield* remade.orchestrator.getThreadAdmissionFence(parentThreadId)).outstandingTaskCount,
      ).toBe(1);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("a task recorded for the launch takes over a reservation left behind", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const thread = yield* makeBoxThread;
      const b = yield* serveBox(thread);
      const offers = yield* SubscriptionRef.make<
        ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
      >([]);
      const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
      const released = yield* Queue.unbounded<string>();
      const a = yield* makeLaptop(database, offers, undefined, {
        released,
        failReleases: yield* Ref.make(1),
      });
      yield* linkTo(a.links, b, "full-access");
      yield* seedParent(a);
      const delegated = yield* delegateToBox(a);
      yield* Queue.take(released);
      expect(yield* Ref.get(thread.withdrawals), "the task here settles it without asking").toBe(0);
      expect(yield* Ref.get(thread.stops)).toEqual([]);
      expect(yield* a.threads.listLinkedDelegationReservations).toEqual([]);
      expect(
        (yield* a.orchestrator.getThreadAdmissionFence(parentThreadId)).outstandingTaskCount,
      ).toBe(1);
      expect(delegated.remoteChild.threadId).toBe(yield* Ref.get(thread.launched));
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("interrupting the caller during an accepted launch leaves cleanup owed", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const thread = yield* makeBoxThread;
      const b = yield* serveBox(thread);
      const offers = yield* SubscriptionRef.make<
        ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
      >([]);
      const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
      const released = yield* Queue.unbounded<string>();
      const a = yield* makeLaptop(database, offers, undefined, { released });
      yield* linkTo(a.links, b, "full-access");
      yield* seedParent(a);
      const accepted = yield* Deferred.make<void>();
      const releaseReply = yield* Deferred.make<void>();
      yield* Ref.set(
        thread.afterLaunch,
        Ref.set(thread.afterLaunch, Effect.void).pipe(
          Effect.andThen(Deferred.succeed(accepted, undefined)),
          Effect.andThen(Deferred.await(releaseReply)),
        ),
      );
      const caller = yield* a
        .call("delegate_task", {
          task: "Run the suite on the box.",
          target: { environmentId: box.environmentId },
          clientRequestId: "interrupted-after-acceptance",
        })
        .pipe(Effect.forkScoped);
      yield* Deferred.await(accepted);
      const child = yield* Ref.get(thread.launched);
      expect(child).not.toBeNull();
      const fence = yield* a.orchestrator.setThreadAdmissionFence({
        ...handoverFence,
        state: "drain_only",
      });
      expect(fence.outstandingTaskCount).toBe(1);
      yield* Fiber.interrupt(caller);
      yield* Deferred.succeed(releaseReply, undefined);
      yield* Queue.take(released);
      expect(yield* Ref.get(thread.launched)).toBe(child);
      expect(yield* Ref.get(thread.stops)).toContain("thread.stop");
      expect(
        (yield* a.orchestrator.getThreadAdmissionFence(parentThreadId)).outstandingTaskCount,
      ).toBe(0);
      expect((yield* a.orchestrator.getThreadProjection(parentThreadId)).subagents).toHaveLength(0);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("a same-key retry through a remade link leaves the owed launch alone", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const oldChild = yield* makeBoxThread;
      const oldPeer = yield* serveBox(oldChild);
      const offers = yield* SubscriptionRef.make<
        ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
      >([]);
      const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
      const retries = yield* steppedRetries;
      const a = yield* makeLaptop(database, offers).pipe(
        Effect.provideService(RemoteDelegation.FollowRetrySchedule, retries.schedule),
      );
      yield* linkTo(a.links, oldPeer, "full-access");
      yield* seedParent(a);
      yield* Ref.set(
        oldChild.afterLaunch,
        Ref.set(oldPeer.descriptor, descriptorOf("environment-elsewhere", "Elsewhere")).pipe(
          Effect.andThen(Ref.set(oldChild.afterLaunch, Effect.void)),
          Effect.andThen(Effect.die("Lose the accepted launch reply.")),
        ),
      );
      const input = {
        task: "Stay running.",
        target: { environmentId: box.environmentId, projectId: boxProject },
        clientRequestId: "retry-on-remade-link",
      };
      expect((yield* a.call("delegate_task", input)).isError).toBe(true);
      const oldId = yield* Ref.get(oldChild.launched);
      expect(oldId).not.toBeNull();
      const initial = yield* a.threads.listLinkedDelegationReservations;
      expect(initial).toHaveLength(1);
      yield* a.orchestrator.setThreadAdmissionFence({
        ...handoverFence,
        state: "drain_only",
        requireSettled: false,
      });
      expect(yield* a.links.unlink(box.environmentId)).toBe(true);
      yield* Ref.set(oldPeer.descriptor, box);
      yield* linkTo(a.links, oldPeer, "full-access");
      const retry = yield* a.call("delegate_task", input);
      const replacementId = yield* Ref.get(oldChild.launched);
      const owed = yield* a.threads.listLinkedDelegationReservations;
      const tasks = (yield* a.orchestrator.getThreadProjection(parentThreadId)).subagents;
      expect({
        retryRefused: retry.isError ?? false,
        replacementStarted: replacementId !== oldId,
        originalWasStopped: (yield* Ref.get(oldChild.stops)).length !== 0,
        originalReservationStillOwed: owed.some(
          (row) => row.linkGeneration === initial[0]!.linkGeneration,
        ),
        recordedTasks: tasks.length,
      }).toEqual({
        retryRefused: true,
        replacementStarted: false,
        originalWasStopped: false,
        originalReservationStillOwed: true,
        recordedTasks: 0,
      });
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("a Stop during project lookup prevents the first linked launch", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const thread = yield* makeBoxThread;
      const b = yield* serveBox(thread);
      const offers = yield* SubscriptionRef.make<
        ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
      >([]);
      const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
      const lookupRequested = yield* Deferred.make<void>();
      const allowLookup = yield* Deferred.make<void>();
      const a = yield* makeLaptop(database, offers, undefined, {
        beforeRemoteProjectLookup: Deferred.succeed(lookupRequested, undefined).pipe(
          Effect.andThen(Deferred.await(allowLookup)),
        ),
      });
      yield* linkTo(a.links, b, "full-access");
      yield* seedParent(a);
      yield* a.remote.start();
      const caller = yield* a
        .call("delegate_task", {
          task: "Run only while the parent authorizes it.",
          target: { environmentId: box.environmentId },
          clientRequestId: "stop-during-project-lookup",
        })
        .pipe(Effect.forkScoped);
      yield* Deferred.await(lookupRequested);
      expect(yield* a.threads.listLinkedDelegationReservations).toEqual([]);
      yield* a.orchestrator.dispatch({
        type: "thread.stop",
        threadId: parentThreadId,
        commandId: CommandId.make("command:stop:during-peer-project-lookup"),
      });
      yield* Deferred.succeed(allowLookup, undefined);
      expect((yield* Fiber.join(caller)).isError).toBe(true);
      expect({
        peerStarted: (yield* Ref.get(thread.launched)) !== null,
        stopsAfterLaunch: yield* Ref.get(thread.stops),
      }).toEqual({ peerStarted: false, stopsAfterLaunch: [] });
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("a same-key retry through the same link takes over its owed launch", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const child = yield* makeBoxThread;
      const peer = yield* serveBox(child);
      const offers = yield* SubscriptionRef.make<
        ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
      >([]);
      const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
      const retries = yield* steppedRetries;
      const a = yield* makeLaptop(database, offers).pipe(
        Effect.provideService(RemoteDelegation.FollowRetrySchedule, retries.schedule),
      );
      yield* linkTo(a.links, peer, "full-access");
      yield* seedParent(a);
      yield* Ref.set(
        child.afterLaunch,
        Ref.set(peer.descriptor, descriptorOf("environment-elsewhere", "Elsewhere")).pipe(
          Effect.andThen(Ref.set(child.afterLaunch, Effect.void)),
          Effect.andThen(Effect.die("Lose the accepted launch reply.")),
        ),
      );
      const input = {
        task: "Stay running.",
        target: { environmentId: box.environmentId, projectId: boxProject },
        clientRequestId: "retry-on-same-link",
      };
      expect((yield* a.call("delegate_task", input)).isError).toBe(true);
      const launchedId = yield* Ref.get(child.launched);
      expect(launchedId).not.toBeNull();
      expect(yield* a.threads.listLinkedDelegationReservations).toHaveLength(1);
      yield* Ref.set(peer.descriptor, box);
      const retry = yield* a.call("delegate_task", input);
      expect(retry.isError, JSON.stringify(retry.content)).toBe(false);
      const tasks = (yield* a.orchestrator.getThreadProjection(parentThreadId)).subagents;
      expect({
        sameThreadThere: (yield* Ref.get(child.launched)) === launchedId,
        recordedThread: tasks.map((task) => task.remoteChild?.threadId),
        owed: (yield* a.threads.listLinkedDelegationReservations).length,
        stops: yield* Ref.get(child.stops),
      }).toEqual({ sameThreadThere: true, recordedThread: [launchedId], owed: 0, stops: [] });
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect(
  "a retry of a recorded task through the same link returns it without asking there again",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const child = yield* makeBoxThread;
        const peer = yield* serveBox(child);
        const offers = yield* SubscriptionRef.make<
          ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
        >([]);
        const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
        const a = yield* makeLaptop(database, offers);
        yield* linkTo(a.links, peer, "full-access");
        yield* seedParent(a);
        const launchRequests = yield* Ref.make(0);
        yield* Ref.set(
          child.beforeAccept,
          Ref.update(launchRequests, (count) => count + 1),
        );
        const first = yield* delegateToBox(a);
        const retry = yield* delegateToBox(a);
        expect(retry.taskId).toBe(first.taskId);
        expect((yield* a.orchestrator.getThreadProjection(parentThreadId)).subagents).toHaveLength(
          1,
        );
        expect(yield* Ref.get(launchRequests)).toBe(1);
      }),
    ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("a retry of a recorded task through a remade link returns it and launches nothing", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const child = yield* makeBoxThread;
      const peer = yield* serveBox(child);
      const offers = yield* SubscriptionRef.make<
        ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
      >([]);
      const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
      const a = yield* makeLaptop(database, offers);
      yield* linkTo(a.links, peer, "full-access");
      yield* seedParent(a);
      const input = {
        task: "Stay running.",
        target: { environmentId: box.environmentId, projectId: boxProject },
        clientRequestId: "recorded-retry-on-remade-link",
      };
      const first = yield* a.call("delegate_task", input);
      expect(first.isError, JSON.stringify(first.content)).toBe(false);
      const originalId = yield* Ref.get(child.launched);
      expect(originalId).not.toBeNull();
      expect(yield* a.threads.listLinkedDelegationReservations).toEqual([]);
      expect(yield* a.links.unlink(box.environmentId)).toBe(true);
      yield* linkTo(a.links, peer, "full-access");

      const retry = yield* a.call("delegate_task", input);
      const tasks = (yield* a.orchestrator.getThreadProjection(parentThreadId)).subagents;
      expect(tasks.map((task) => task.remoteChild?.threadId)).toEqual([originalId]);
      expect({
        retryRefused: retry.isError,
        lastLaunch: yield* Ref.get(child.launched),
        withdrawals: yield* Ref.get(child.withdrawals),
        stops: yield* Ref.get(child.stops),
        owed: (yield* a.threads.listLinkedDelegationReservations).length,
      }).toMatchObject({ lastLaunch: originalId, withdrawals: 0, stops: [], owed: 0 });
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect.each([false, true])(
  "a delayed launch is refused once a newer run is current, even while the old run stays active (%s)",
  (oldRunStillActive) =>
    Effect.scoped(
      Effect.gen(function* () {
        const child = yield* makeBoxThread;
        const peer = yield* serveBox(child);
        const offers = yield* SubscriptionRef.make<
          ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
        >([]);
        const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
        const lookupRequested = yield* Deferred.make<void>();
        const allowLookup = yield* Deferred.make<void>();
        const a = yield* makeLaptop(database, offers, undefined, {
          beforeRemoteProjectLookup: Deferred.succeed(lookupRequested, undefined).pipe(
            Effect.andThen(Deferred.await(allowLookup)),
          ),
        });
        yield* linkTo(a.links, peer, "full-access");
        yield* seedParent(a);
        const caller = yield* a
          .call("delegate_task", {
            task: "Run this under the caller's current turn.",
            target: { environmentId: box.environmentId },
            clientRequestId: "lookup-during-parent-change",
          })
          .pipe(Effect.forkScoped);
        yield* Deferred.await(lookupRequested);
        if (!oldRunStillActive) yield* completeParent(a, "before-successor");
        yield* seedSuccessorRun(a);
        yield* Deferred.succeed(allowLookup, undefined);
        const result = yield* Fiber.join(caller);
        const tasks = (yield* a.orchestrator.getThreadProjection(parentThreadId)).subagents;
        expect({
          refused: result.isError,
          launched: yield* Ref.get(child.launched),
          taskRunIds: tasks.map((task) => task.runId),
        }).toEqual({ refused: true, launched: null, taskRunIds: [] });
      }),
    ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("a recorded retry after a failed release starts no unowned child", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const child = yield* makeBoxThread;
      const peer = yield* serveBox(child);
      const offers = yield* SubscriptionRef.make<
        ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
      >([]);
      const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
      const released = yield* Queue.unbounded<string>();
      const failReleases = yield* Ref.make(0);
      const a = yield* makeLaptop(database, offers, undefined, { released, failReleases });
      yield* linkTo(a.links, peer, "full-access");
      yield* seedParent(a);
      const input = {
        task: "Stay running.",
        target: { environmentId: box.environmentId, projectId: boxProject },
        clientRequestId: "relinked-release-fails",
      };
      const first = yield* a.call("delegate_task", input);
      expect(first.isError, JSON.stringify(first.content)).toBe(false);
      const command = yield* Queue.take(released);
      const originalId = yield* Ref.get(child.launched);
      expect(originalId).not.toBeNull();
      expect(yield* a.links.unlink(box.environmentId)).toBe(true);
      yield* linkTo(a.links, peer, "full-access");
      yield* Ref.set(failReleases, 1);

      const retry = yield* a.call("delegate_task", input);
      if ((yield* Ref.get(child.launched)) !== originalId) {
        expect(yield* Queue.take(released)).toBe(command);
      }
      const tasks = (yield* a.orchestrator.getThreadProjection(parentThreadId)).subagents;
      expect(tasks.map((task) => task.remoteChild?.threadId)).toEqual([originalId]);
      const lastLaunch = yield* Ref.get(child.launched);
      const stops = yield* Ref.get(child.stops);
      const withdrawals = yield* Ref.get(child.withdrawals);
      expect({
        originalTaskReturned:
          retry.structuredContent === undefined
            ? false
            : (retry.structuredContent as { taskId: string }).taskId === tasks[0]?.id,
        childUnownedAndUnstopped: lastLaunch !== originalId && stops.length === 0,
        withdrawals,
        outstandingReservations: (yield* a.threads.listLinkedDelegationReservations).length,
      }).toMatchObject({ childUnownedAndUnstopped: false });
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

/** Installs a newer running run on the parent, leaving the old one as it is. */
const seedSuccessorRun = (laptopEnv: Effect.Success<ReturnType<typeof makeLaptop>>) =>
  Effect.gen(function* () {
    const projection = yield* laptopEnv.orchestrator.getThreadProjection(parentThreadId);
    const oldRun = projection.runs.find((run) => run.id === parentRunId)!;
    const oldRoot = projection.nodes.find((node) => node.id === parentRootNode)!;
    const runId = RunId.make("run:laptop-parent:next");
    const nodeId = NodeId.make("node:laptop-parent:next");
    const now = yield* DateTime.now;
    yield* laptopEnv.sink.write({
      commandId: CommandId.make("command:seed-successor-run"),
      events: [
        {
          id: EventId.make("event:seed-successor-node"),
          type: "node.updated",
          threadId: parentThreadId,
          runId,
          nodeId,
          occurredAt: now,
          payload: { ...oldRoot, id: nodeId, runId, rootNodeId: nodeId },
        },
        {
          id: EventId.make("event:seed-successor-run"),
          type: "run.updated",
          threadId: parentThreadId,
          runId,
          nodeId,
          occurredAt: now,
          payload: {
            ...oldRun,
            id: runId,
            rootNodeId: nodeId,
            ordinal: oldRun.ordinal + 1,
            status: "running",
            startedAt: now,
            requestedAt: now,
            completedAt: null,
          },
        },
      ],
    });
    return runId;
  });

it.effect("the newest of two active runs may still delegate there", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const child = yield* makeBoxThread;
      const peer = yield* serveBox(child);
      const offers = yield* SubscriptionRef.make<
        ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
      >([]);
      const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
      const a = yield* makeLaptop(database, offers);
      yield* linkTo(a.links, peer, "full-access");
      yield* seedParent(a);
      const successor = yield* seedSuccessorRun(a);
      const delegated = yield* delegateToBox(a);
      const tasks = (yield* a.orchestrator.getThreadProjection(parentThreadId)).subagents;
      expect(tasks.map((task) => [task.id, task.runId])).toEqual([[delegated.taskId, successor]]);
      expect(yield* Ref.get(child.launched)).toBe(delegated.remoteChild.threadId);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect.each([false, true])(
  "a recorded key retried with a different task is refused and launches nothing (remade link: %s)",
  (remade) =>
    Effect.scoped(
      Effect.gen(function* () {
        const child = yield* makeBoxThread;
        const peer = yield* serveBox(child);
        const offers = yield* SubscriptionRef.make<
          ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
        >([]);
        const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
        const a = yield* makeLaptop(database, offers);
        yield* linkTo(a.links, peer, "full-access");
        yield* seedParent(a);
        const launchRequests = yield* Ref.make(0);
        yield* Ref.set(
          child.beforeAccept,
          Ref.update(launchRequests, (count) => count + 1),
        );
        const input = {
          task: "Stay running.",
          target: { environmentId: box.environmentId, projectId: boxProject },
          clientRequestId: "recorded-then-changed",
        };
        const first = yield* a.call("delegate_task", input);
        expect(first.isError, JSON.stringify(first.content)).toBe(false);
        if (remade) {
          expect(yield* a.links.unlink(box.environmentId)).toBe(true);
          yield* linkTo(a.links, peer, "full-access");
        }
        const changed = yield* a.call("delegate_task", { ...input, task: "Do something else." });
        const waited = yield* a.call("delegate_task", { ...input, mode: "wait" });
        const tasks = (yield* a.orchestrator.getThreadProjection(parentThreadId)).subagents;
        expect({
          changedRefused: changed.isError,
          waitedRefused: waited.isError,
          launchRequests: yield* Ref.get(launchRequests),
          tasks: tasks.length,
          owed: (yield* a.threads.listLinkedDelegationReservations).length,
          withdrawals: yield* Ref.get(child.withdrawals),
          stops: yield* Ref.get(child.stops),
        }).toEqual({
          changedRefused: true,
          waitedRefused: true,
          launchRequests: 1,
          tasks: 1,
          owed: 0,
          withdrawals: 0,
          stops: [],
        });
      }),
    ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect(
  "a retry racing the task's record sees the record or is refused, never a second child",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const child = yield* makeBoxThread;
        const peer = yield* serveBox(child);
        const offers = yield* SubscriptionRef.make<
          ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
        >([]);
        const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
        const recording = yield* Deferred.make<void>();
        const allowRecord = yield* Deferred.make<void>();
        const holds = yield* Ref.make(1);
        const a = yield* makeLaptop(database, offers, undefined, {
          // Holds only the first record, after its launch there was accepted.
          beforeRecord: Ref.modify(holds, (left) => [left > 0, Math.max(0, left - 1)]).pipe(
            Effect.flatMap((hold) =>
              hold
                ? Deferred.succeed(recording, undefined).pipe(
                    Effect.andThen(Deferred.await(allowRecord)),
                  )
                : Effect.void,
            ),
          ),
        });
        yield* linkTo(a.links, peer, "full-access");
        yield* seedParent(a);
        const launchRequests = yield* Ref.make(0);
        yield* Ref.set(
          child.beforeAccept,
          Ref.update(launchRequests, (count) => count + 1),
        );
        const input = {
          task: "Stay running.",
          target: { environmentId: box.environmentId, projectId: boxProject },
          clientRequestId: "retry-races-record",
        };
        const first = yield* a.call("delegate_task", input).pipe(Effect.forkScoped);
        yield* Deferred.await(recording);
        const originalId = yield* Ref.get(child.launched);
        expect(originalId).not.toBeNull();
        expect(yield* a.links.unlink(box.environmentId)).toBe(true);
        yield* linkTo(a.links, peer, "full-access");

        // Before the record commits, the saved reservation answers: the retry is refused.
        const early = yield* a.call("delegate_task", input);
        expect(early.isError).toBe(true);
        // While the record commits, the retry's check lands on one side of it.
        const [racing] = yield* Effect.all(
          [a.call("delegate_task", input), Deferred.succeed(allowRecord, undefined)],
          { concurrency: "unbounded" },
        );
        const recorded = yield* Fiber.join(first);
        expect(recorded.isError, JSON.stringify(recorded.content)).toBe(false);
        const taskId = (recorded.structuredContent as { taskId: string }).taskId;
        if (!racing.isError) {
          expect((racing.structuredContent as { taskId: string }).taskId).toBe(taskId);
        }
        // After the record commits, the retry is answered by it.
        const late = yield* a.call("delegate_task", input);
        expect(late.isError, JSON.stringify(late.content)).toBe(false);
        expect((late.structuredContent as { taskId: string }).taskId).toBe(taskId);

        const tasks = (yield* a.orchestrator.getThreadProjection(parentThreadId)).subagents;
        expect({
          tasks: tasks.map((task) => [task.id, task.remoteChild?.threadId]),
          launchRequests: yield* Ref.get(launchRequests),
          lastLaunch: yield* Ref.get(child.launched),
          withdrawals: yield* Ref.get(child.withdrawals),
          stops: yield* Ref.get(child.stops),
          owed: (yield* a.threads.listLinkedDelegationReservations).length,
        }).toEqual({
          tasks: [[taskId, originalId]],
          launchRequests: 1,
          lastLaunch: originalId,
          withdrawals: 0,
          stops: [],
          owed: 0,
        });
      }),
    ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

// Live: the wait times out on the real clock.
it.live("an identical wait retry after a timeout returns the same task", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const child = yield* makeBoxThread;
      const peer = yield* serveBox(child);
      const offers = yield* SubscriptionRef.make<
        ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
      >([]);
      const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
      const a = yield* makeLaptop(database, offers);
      yield* linkTo(a.links, peer, "full-access");
      yield* seedParent(a);
      const launchRequests = yield* Ref.make(0);
      yield* Ref.set(
        child.beforeAccept,
        Ref.update(launchRequests, (count) => count + 1),
      );
      // The thread there keeps running, so each wait times out.
      const input = {
        task: "Stay running.",
        target: { environmentId: box.environmentId, projectId: boxProject },
        mode: "wait",
        timeoutMs: 20,
        clientRequestId: "wait-retry-after-timeout",
      };
      const first = yield* a.call("delegate_task", input);
      expect(first.isError, JSON.stringify(first.content)).toBe(false);
      const firstResult = first.structuredContent as { taskId: string; waitTimedOut: boolean };
      expect(firstResult.waitTimedOut).toBe(true);

      const retry = yield* a.call("delegate_task", input);
      expect(retry.isError, JSON.stringify(retry.content)).toBe(false);
      const tasks = (yield* a.orchestrator.getThreadProjection(parentThreadId)).subagents;
      expect({
        result: retry.structuredContent,
        launchRequests: yield* Ref.get(launchRequests),
        wakes: tasks.map((task) => task.completionWake),
      }).toEqual({
        result: expect.objectContaining({ taskId: firstResult.taskId, waitTimedOut: true }),
        launchRequests: 1,
        wakes: ["always"],
      });

      // The same key with the other mode is a different request.
      const async = yield* a.call("delegate_task", { ...input, mode: "async" });
      expect(async.isError).toBe(true);
      expect(JSON.stringify(async.content)).toContain("different delegated task");
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("a recorded retry returns its task without asking there for projects", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const child = yield* makeBoxThread;
      const peer = yield* serveBox(child);
      const offers = yield* SubscriptionRef.make<
        ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
      >([]);
      const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
      const lookups = yield* Ref.make(0);
      const a = yield* makeLaptop(database, offers, undefined, {
        beforeRemoteProjectLookup: Ref.update(lookups, (count) => count + 1),
      });
      yield* linkTo(a.links, peer, "full-access");
      yield* seedParent(a);
      const launchRequests = yield* Ref.make(0);
      yield* Ref.set(
        child.beforeAccept,
        Ref.update(launchRequests, (count) => count + 1),
      );
      // No projectId: the first call finds the project there by this thread's repository.
      const input = {
        task: "Stay running.",
        target: { environmentId: box.environmentId },
        clientRequestId: "recorded-retry-without-listing",
      };
      const first = yield* a.call("delegate_task", input);
      expect(first.isError, JSON.stringify(first.content)).toBe(false);
      expect(yield* Ref.get(lookups)).toBe(1);

      yield* Ref.set(child.listingFails, true);
      const retry = yield* a.call("delegate_task", input);
      expect(retry.isError, JSON.stringify(retry.content)).toBe(false);
      expect({
        taskId: (retry.structuredContent as { taskId: string }).taskId,
        lookups: yield* Ref.get(lookups),
        launchRequests: yield* Ref.get(launchRequests),
        tasks: (yield* a.orchestrator.getThreadProjection(parentThreadId)).subagents.length,
      }).toEqual({
        taskId: (first.structuredContent as { taskId: string }).taskId,
        lookups: 1,
        launchRequests: 1,
        tasks: 1,
      });

      // A new start still needs the lookup there, and fails without it.
      const fresh = yield* a.call("delegate_task", {
        ...input,
        clientRequestId: "new-start-without-listing",
      });
      expect(fresh.isError).toBe(true);
      expect(yield* Ref.get(launchRequests)).toBe(1);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect.each([
  { pauseAt: "reservation", subscriberStarted: true },
  { pauseAt: "reservation", subscriberStarted: false },
  { pauseAt: "address lookup", subscriberStarted: false },
  { pauseAt: "initialize", subscriberStarted: false },
  { pauseAt: "renewal", subscriberStarted: false },
])(
  "a Stop during $pauseAt prevents a launch send (subscriber started: $subscriberStarted)",
  ({ pauseAt, subscriberStarted }) =>
    Effect.scoped(
      Effect.gen(function* () {
        const child = yield* makeBoxThread;
        const peer = yield* serveBox(child);
        const offers = yield* SubscriptionRef.make<
          ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
        >([]);
        const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
        const released = yield* Queue.unbounded<string>();
        const paused = Promise.withResolvers<void>();
        const resume = Promise.withResolvers<void>();
        const pause = () => {
          paused.resolve();
          return resume.promise;
        };
        const a = yield* makeLaptop(database, offers, undefined, {
          released,
          ...(pauseAt === "reservation" ? { afterReserve: Effect.promise(pause) } : {}),
        });
        let launchSends = 0;
        let initializations = 0;
        let held = false;
        const fetchPeer = yield* FetchHttpClient.Fetch;
        const fetch: typeof fetchPeer = async (url, init) => {
          const path = new URL(String(url)).pathname;
          const raw = init?.body;
          const json = raw instanceof Uint8Array ? new TextDecoder().decode(raw) : raw;
          const body = typeof json === "string" ? JSON.parse(json) : undefined;
          if (body?.method === "initialize") initializations++;
          if (
            !held &&
            ((pauseAt === "address lookup" && path === "/.well-known/t3/environment") ||
              (body?.method === "initialize" &&
                (pauseAt === "initialize" || (pauseAt === "renewal" && initializations === 2))))
          ) {
            held = true;
            await pause();
          }
          if (body?.params?.name === "t3_thread_launch") {
            launchSends++;
            if (pauseAt === "renewal" && launchSends === 1)
              return new Response(null, { status: 404 });
          }
          return fetchPeer(url, init);
        };
        yield* linkTo(a.links, peer, "full-access");
        yield* seedParent(a);
        if (subscriberStarted) yield* a.remote.start();
        const launchRequests = yield* Ref.make(0);
        yield* Ref.set(
          child.beforeAccept,
          Ref.update(launchRequests, (count) => count + 1),
        );
        const caller = yield* a
          .call("delegate_task", {
            task: "Run only while the parent authorizes it.",
            target: { environmentId: box.environmentId, projectId: boxProject },
            clientRequestId: "stop-after-reservation",
          })
          .pipe(Effect.provideService(FetchHttpClient.Fetch, fetch), Effect.forkScoped);
        yield* Effect.promise(() => paused.promise);
        const sendsBeforeStop = pauseAt === "renewal" ? 1 : 0;
        expect(launchSends).toBe(sendsBeforeStop);
        expect(yield* a.threads.listLinkedDelegationReservations).toHaveLength(1);

        yield* a.orchestrator.dispatch({
          type: "thread.stop",
          threadId: parentThreadId,
          commandId: CommandId.make("command:stop:after-reservation"),
        });
        if (subscriberStarted) yield* Queue.take(released);
        resume.resolve();
        const result = yield* Fiber.join(caller);
        expect(launchSends).toBe(sendsBeforeStop);
        expect(result.isError).toBe(true);
        expect(JSON.stringify(result.content)).toContain("stopped or has ended");
        if (!subscriberStarted) yield* Queue.take(released);
        expect({
          launchRequests: yield* Ref.get(launchRequests),
          launched: yield* Ref.get(child.launched),
          withdrawals: yield* Ref.get(child.withdrawals),
          stops: yield* Ref.get(child.stops),
          tasks: (yield* a.orchestrator.getThreadProjection(parentThreadId)).subagents.length,
          owed: (yield* a.threads.listLinkedDelegationReservations).length,
        }).toEqual({
          launchRequests: 0,
          launched: null,
          withdrawals: 1,
          stops: [],
          tasks: 0,
          owed: 0,
        });
      }),
    ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);
