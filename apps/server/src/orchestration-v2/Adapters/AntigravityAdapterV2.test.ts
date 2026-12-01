import * as NodeSqlite from "node:sqlite";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, describe, it } from "@effect/vitest";
import {
  ChatFileAttachment,
  MessageId,
  NodeId,
  ProjectId,
  ProviderInstanceId,
  ProviderSessionId,
  RunAttemptId,
  RunId,
  ThreadId,
} from "@t3tools/contracts";
import { resolveSelfInvocation } from "@t3tools/shared/nodeRuntime";
import { htmlRenderFromToolItem } from "@t3tools/shared/toolOutput";
import * as Crypto from "effect/Crypto";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";
import { ChildProcessSpawner } from "effect/process";
import type * as EffectAcpSchema from "effect-acp/compat";
import * as EffectAcpErrors from "effect-acp/errors";

import * as ProviderHost from "@t3tools/provider-core/server/ProviderHost";
import * as McpProviderSessions from "@t3tools/provider-core/server/McpProviderSessions";
import * as TestProviderHost from "@t3tools/provider-testing/TestProviderHost";
import type * as AcpSessionRuntime from "@t3tools/provider-acp/server/AcpSessionRuntime";
import { makeAcpAdapterV2 } from "@t3tools/provider-acp/server/adapter";
import { makeAntigravityAcpRuntime } from "../../provider/acp/AntigravityAcpSupport.ts";
import { resolveAttachmentPath } from "../../attachmentStore.ts";
import { normalizeAntigravitySessionUpdate } from "../../provider/acp/AntigravityProtocol.ts";
import { ANTIGRAVITY_SIGN_IN_REQUIRED_MESSAGE } from "../../provider/antigravityAuthSupport.ts";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import {
  makeAntigravityAcpAdapterFlavor,
  makeAntigravityAdapterV2,
} from "./AntigravityAdapterV2.ts";

const flavor = makeAntigravityAcpAdapterFlavor({
  instanceId: ProviderInstanceId.make("antigravity-test"),
  crypto: undefined as never,
  fileSystem: undefined as never,
  path: undefined as never,
  host: undefined as never,
  selfInvocation: undefined as never,
  makeRuntime: () => Effect.die("not spawned in this test"),
  withProcess: (_stop, task) => task,
  // @effect-diagnostics-next-line effectSucceedWithVoid:off - This optional result requires undefined, not the wider void type.
  defaultModel: Effect.succeed(undefined),
});

function permissionRequest(
  toolCallId: string,
  options: ReadonlyArray<EffectAcpSchema.PermissionOption>,
): EffectAcpSchema.RequestPermissionRequest {
  return {
    sessionId: "session-1",
    options,
    toolCall: { toolCallId, title: "Which branch?" },
  };
}

describe("AntigravityAdapterV2 flavor", () => {
  it("keeps a successful subagent launch running until the parent turn becomes idle", () => {
    const batch = flavor.extractSubagentUpdate?.({
      toolCallId: "trajectory:4",
      title: "Running start_subagent",
      kind: "other",
      status: "completed",
      data: { rawOutput: "Started two agents." },
    });
    assert.equal(batch?.status, "running");
    assert.equal(batch?.prompt, "Started two agents.");
    assert.isNull(batch?.result);
    assert.isTrue(flavor.subagentsIdleOnTurnCompletion);
  });

  it("routes interaction_* permission requests to the question card", () => {
    const question = flavor.extractPermissionQuestion?.(
      permissionRequest("interaction_1", [
        { optionId: "main", name: "main", kind: "allow_once" },
        { optionId: "dev", name: "dev", kind: "allow_once" },
      ]),
    );
    assert.isDefined(question);
    assert.deepEqual(
      question?.question.options.map((option) => option.label),
      ["main", "dev"],
    );
    assert.deepEqual(question?.respond({ interaction_1: "dev" }), {
      outcome: { outcome: "selected", optionId: "dev" },
    });
    assert.isUndefined(question?.respond({ interaction_1: "nope" }));
    assert.isUndefined(
      flavor.extractPermissionQuestion?.(
        permissionRequest("tool_1", [{ optionId: "allow", name: "Allow", kind: "allow_once" }]),
      ),
    );
  });

  it("keeps the question card to the agent's own options so a typed answer cannot be sent", () => {
    const question = flavor.extractPermissionQuestion?.(
      permissionRequest("interaction_2", [
        { optionId: "opt-main", name: "main", kind: "allow_once" },
        { optionId: "opt-dev", name: "dev", kind: "allow_once" },
      ]),
    );
    assert.strictEqual(question?.question.allowCustomAnswer, false);
    assert.deepEqual(
      question?.question.options.map((option) => option.value),
      ["opt-main", "opt-dev"],
    );
    assert.deepEqual(question?.respond({ interaction_2: "opt-dev" }), {
      outcome: { outcome: "selected", optionId: "opt-dev" },
    });
  });
});

const layerSession = Layer.mergeAll(
  NodeServices.layer,
  IdAllocator.layer,
  McpProviderSessions.layer,
  TestProviderHost.layer().pipe(Layer.provide(NodeServices.layer)),
);

describe("AntigravityAdapterV2 compaction", () => {
  it.effect("does not expose unsupported manual compaction on the provider session", () =>
    Effect.gen(function* () {
      const childProcessSpawner = yield* ChildProcessSpawner.ChildProcessSpawner;
      const path = yield* Path.Path;
      const crypto = yield* Crypto.Crypto;
      const mockAgentPath = yield* path.fromFileUrl(
        new URL("../../../scripts/acp-mock-agent.ts", import.meta.url),
      );
      const instanceId = ProviderInstanceId.make("antigravity-compaction-test");
      const adapter = yield* makeAntigravityAdapterV2({
        instanceId,
        selfInvocation: yield* resolveSelfInvocation(),
        makeRuntime: (input) =>
          makeAntigravityAcpRuntime({
            ...input,
            childProcessSpawner,
            spawn: {
              command: process.execPath,
              args: [mockAgentPath],
              cwd: input.cwd,
              env: { T3_ACP_ANTIGRAVITY: "1" },
            },
          }).pipe(Effect.provideService(Crypto.Crypto, crypto)),
        withProcess: (_stop, task) => task,
        // @effect-diagnostics-next-line effectSucceedWithVoid:off - This optional result requires undefined, not the wider void type.
        defaultModel: Effect.succeed(undefined),
      });
      const session = yield* adapter.openSession({
        threadId: ThreadId.make("thread-antigravity-compaction"),
        providerSessionId: ProviderSessionId.make("provider-session-antigravity-compaction"),
        modelSelection: { instanceId, model: "gemini-test-low" },
        runtimePolicy: ProviderAdapter.ProviderAdapterV2RuntimePolicy.make({
          runtimeMode: "full-access",
          interactionMode: "default",
          cwd: process.cwd(),
        }),
      });
      assert.isUndefined(session.compactThread);
    }).pipe(Effect.provide(layerSession), Effect.scoped),
  );
});

describe("AntigravityAdapterV2 session open", () => {
  it.effect.each([
    {
      name: "browser sign-in",
      cause: new EffectAcpErrors.AcpTransportError({
        detail: ANTIGRAVITY_SIGN_IN_REQUIRED_MESSAGE,
        cause: undefined,
      }),
      requiresSignIn: true,
    },
    {
      name: "ACP authentication required",
      cause: EffectAcpErrors.AcpRequestError.authRequired(),
      requiresSignIn: true,
    },
    {
      name: "transport failure",
      cause: new EffectAcpErrors.AcpTransportError({
        detail: "Connection closed",
        cause: undefined,
      }),
      requiresSignIn: undefined,
    },
  ] as const)("classifies $name during session open", ({ cause, requiresSignIn }) =>
    Effect.gen(function* () {
      const instanceId = ProviderInstanceId.make("antigravity-sign-in-test");
      const adapter = yield* makeAntigravityAdapterV2({
        instanceId,
        selfInvocation: yield* resolveSelfInvocation(),
        makeRuntime: () => Effect.fail(cause),
        withProcess: (_stop, task) => task,
        // @effect-diagnostics-next-line effectSucceedWithVoid:off - This optional result requires undefined, not the wider void type.
        defaultModel: Effect.succeed(undefined),
      });
      const threadId = ThreadId.make("thread-antigravity-sign-in");
      const error = yield* adapter
        .openSession({
          threadId,
          providerSessionId: ProviderSessionId.make("provider-session-antigravity-sign-in"),
          modelSelection: { instanceId, model: "gemini-test-low" },
          runtimePolicy: ProviderAdapter.ProviderAdapterV2RuntimePolicy.make({
            runtimeMode: "full-access",
            interactionMode: "default",
            cwd: process.cwd(),
          }),
        })
        .pipe(Effect.flip);

      assert.equal(error._tag, "ProviderAdapterOpenSessionError");
      assert.equal(
        error._tag === "ProviderAdapterOpenSessionError" && error.requiresSignIn,
        requiresSignIn,
      );
    }).pipe(Effect.provide(layerSession), Effect.scoped),
  );
});

describe("AntigravityAdapterV2 client file system", () => {
  it.effect("serves confined reads and leaves edits to the agent's diff tools", () =>
    Effect.gen(function* () {
      const childProcessSpawner = yield* ChildProcessSpawner.ChildProcessSpawner;
      const fileSystem = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const host = yield* ProviderHost.ProviderHost;
      const mockAgentPath = yield* path.fromFileUrl(
        new URL("../../../scripts/acp-mock-agent.ts", import.meta.url),
      );
      type RuntimeService = AcpSessionRuntime.AcpSessionRuntime["Service"];
      // effect-acp keeps the last handler registered per method; so does this.
      let readTextFile: Parameters<RuntimeService["handleReadTextFile"]>[0] | undefined;
      let writeTextFile: Parameters<RuntimeService["handleWriteTextFile"]>[0] | undefined;
      const logs = yield* fileSystem.makeTempDirectoryScoped({ prefix: "t3-antigravity-log-" });
      const requestLog = path.join(logs, "requests.ndjson");
      const crypto = yield* Crypto.Crypto;
      const instanceId = ProviderInstanceId.make("antigravity-containment-test");
      const adapter = yield* makeAntigravityAdapterV2({
        instanceId,
        selfInvocation: yield* resolveSelfInvocation(),
        makeRuntime: (input) =>
          makeAntigravityAcpRuntime({
            ...input,
            childProcessSpawner,
            spawn: {
              command: process.execPath,
              args: [mockAgentPath],
              cwd: input.cwd,
              env: { T3_ACP_ANTIGRAVITY: "1", T3_ACP_REQUEST_LOG_PATH: requestLog },
            },
          }).pipe(
            Effect.provideService(Crypto.Crypto, crypto),
            Effect.map((runtime): RuntimeService => ({
              ...runtime,
              handleReadTextFile: (handler) =>
                Effect.sync(() => {
                  readTextFile = handler;
                }).pipe(Effect.andThen(runtime.handleReadTextFile(handler))),
              handleWriteTextFile: (handler) =>
                Effect.sync(() => {
                  writeTextFile = handler;
                }).pipe(Effect.andThen(runtime.handleWriteTextFile(handler))),
            })),
          ),
        withProcess: (_stop, task) => task,
        // @effect-diagnostics-next-line effectSucceedWithVoid:off - This optional result requires undefined, not the wider void type.
        defaultModel: Effect.succeed(undefined),
      });
      const workspace = yield* fileSystem.makeTempDirectoryScoped({
        prefix: "t3-antigravity-workspace-",
      });
      const outside = yield* fileSystem.makeTempDirectoryScoped({
        prefix: "t3-antigravity-outside-",
      });
      const outsideFile = path.join(outside, "secret.txt");
      yield* fileSystem.writeFileString(outsideFile, "secret");
      const attachment = path.join(host.paths.attachmentsDir, "pasted.txt");
      yield* fileSystem.writeFileString(attachment, "pasted");

      const threadId = ThreadId.make("thread-antigravity-containment");
      const runtimePolicy = ProviderAdapter.ProviderAdapterV2RuntimePolicy.make({
        runtimeMode: "full-access",
        interactionMode: "default",
        cwd: workspace,
      });
      const modelSelection = { instanceId, model: "gemini-test-low" } as const;
      const session = yield* adapter.openSession({
        threadId,
        providerSessionId: ProviderSessionId.make("provider-session-antigravity-containment"),
        modelSelection,
        runtimePolicy,
      });
      yield* session.ensureThread({ threadId, modelSelection, runtimePolicy });
      const initialize = (yield* fileSystem.readFileString(requestLog))
        .trim()
        .split("\n")
        .map(
          (line) =>
            JSON.parse(line) as {
              method?: string;
              params?: { clientCapabilities?: { fs?: unknown }; clientInfo?: { name?: string } };
            },
        )
        .find((request) => request.method === "initialize");
      assert.deepEqual(initialize?.params?.clientCapabilities?.fs, {
        readTextFile: true,
        writeTextFile: false,
      });
      assert.equal(initialize?.params?.clientInfo?.name, "zed");
      assert.isUndefined(writeTextFile);
      if (readTextFile === undefined) {
        return yield* Effect.die("Antigravity sessions must serve client file reads");
      }
      const context = (method: string) => ({ requestId: `test-${method}`, method });

      const insidePath = path.join(workspace, "src", "inside.ts");
      yield* fileSystem.makeDirectory(path.dirname(insidePath), { recursive: true });
      yield* fileSystem.writeFileString(insidePath, "inside");
      const pasted = yield* readTextFile(
        { sessionId: "mock-session-1", path: attachment },
        context("fs/read_text_file"),
      );
      assert.equal(pasted.content, "pasted");
      yield* fileSystem.writeFileString(insidePath, "\uFEFFfirst\né中🙂\nlast");
      const sliced = yield* readTextFile(
        { sessionId: "mock-session-1", path: insidePath, line: 2, limit: 1 },
        context("fs/read_text_file"),
      );
      assert.equal(sliced.content, "é中🙂");
      yield* fileSystem.writeFileString(insidePath, "inside");
      for (const [name, bytes] of [
        ["image.png", new Uint8Array([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a])],
        ["data.bin", new Uint8Array([0x61, 0, 0x62])],
      ] as const) {
        const binaryPath = path.join(workspace, name);
        yield* fileSystem.writeFile(binaryPath, bytes);
        const binaryRead = yield* readTextFile(
          { sessionId: "mock-session-1", path: binaryPath },
          context("fs/read_text_file"),
        ).pipe(Effect.flip);
        assert.propertyVal(binaryRead, "code", -32602, `${name} is refused as binary`);
      }

      const outsideRead = yield* readTextFile(
        { sessionId: "mock-session-1", path: outsideFile },
        context("fs/read_text_file"),
      ).pipe(Effect.exit);
      assert.isTrue(Exit.isFailure(outsideRead));
      const linkPath = path.join(workspace, "linked-secret.txt");
      yield* fileSystem.symlink(outsideFile, linkPath);
      const linkedRead = yield* readTextFile(
        { sessionId: "mock-session-1", path: linkPath },
        context("fs/read_text_file"),
      ).pipe(Effect.exit);
      assert.isTrue(Exit.isFailure(linkedRead), "a read through an escaping symlink is denied");
      const insideLink = path.join(workspace, "inside-link.ts");
      yield* fileSystem.symlink(insidePath, insideLink);
      const viaInsideLink = yield* readTextFile(
        { sessionId: "mock-session-1", path: insideLink },
        context("fs/read_text_file"),
      );
      assert.equal(viaInsideLink.content, "inside");
    }).pipe(Effect.provide(layerSession), Effect.scoped),
  );
});

describe("AntigravityAdapterV2 workspace changes", () => {
  it.effect("confines file requests to the workspace of the turn in progress", () =>
    Effect.gen(function* () {
      const childProcessSpawner = yield* ChildProcessSpawner.ChildProcessSpawner;
      const fileSystem = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const crypto = yield* Crypto.Crypto;
      const mockAgentPath = yield* path.fromFileUrl(
        new URL("../../../scripts/acp-mock-agent.ts", import.meta.url),
      );
      type RuntimeService = AcpSessionRuntime.AcpSessionRuntime["Service"];
      const promptReceived = yield* Deferred.make<Parameters<RuntimeService["prompt"]>[0]>();
      const host = yield* ProviderHost.ProviderHost;
      const document = ChatFileAttachment.make({
        type: "file",
        id: "native-pdf",
        name: "diagram.pdf",
        mimeType: "application/pdf",
        sizeBytes: 9,
      });
      const documentPath = resolveAttachmentPath({
        attachmentsDir: host.paths.attachmentsDir,
        attachment: document,
      })!;
      yield* fileSystem.writeFileString(documentPath, "%PDF-1.7");
      let readTextFile: Parameters<RuntimeService["handleReadTextFile"]>[0] | undefined;
      const instanceId = ProviderInstanceId.make("antigravity-workspace-change-test");
      const adapter = yield* makeAntigravityAdapterV2({
        instanceId,
        selfInvocation: yield* resolveSelfInvocation(),
        makeRuntime: (input) =>
          makeAntigravityAcpRuntime({
            ...input,
            childProcessSpawner,
            spawn: {
              command: process.execPath,
              args: [mockAgentPath],
              cwd: input.cwd,
              env: { T3_ACP_ANTIGRAVITY: "1", T3_ACP_HANG_PROMPT_FOREVER: "1" },
            },
          }).pipe(
            Effect.provideService(Crypto.Crypto, crypto),
            Effect.map((runtime): RuntimeService => ({
              ...runtime,
              prompt: (request) =>
                Deferred.succeed(promptReceived, request).pipe(
                  Effect.andThen(runtime.prompt(request)),
                ),
              start: () =>
                runtime.start().pipe(
                  Effect.map((started) => ({
                    ...started,
                    initializeResult: {
                      ...started.initializeResult,
                      agentCapabilities: {
                        ...started.initializeResult.agentCapabilities,
                        promptCapabilities: { image: true, audio: true, embeddedContext: true },
                      },
                    },
                  })),
                ),
              handleReadTextFile: (handler) =>
                Effect.sync(() => {
                  readTextFile = handler;
                }).pipe(Effect.andThen(runtime.handleReadTextFile(handler))),
            })),
          ),
        withProcess: (_stop, task) => task,
        // @effect-diagnostics-next-line effectSucceedWithVoid:off - This optional result requires undefined, not the wider void type.
        defaultModel: Effect.succeed(undefined),
      });
      const workspaceA = yield* fileSystem.makeTempDirectoryScoped({ prefix: "t3-ag-a-" });
      const workspaceB = yield* fileSystem.makeTempDirectoryScoped({ prefix: "t3-ag-b-" });
      yield* fileSystem.writeFileString(path.join(workspaceA, "a.txt"), "from a");
      yield* fileSystem.writeFileString(path.join(workspaceB, "b.txt"), "from b");
      const policyFor = (cwd: string) =>
        ProviderAdapter.ProviderAdapterV2RuntimePolicy.make({
          runtimeMode: "full-access",
          interactionMode: "default",
          cwd,
        });
      const threadId = ThreadId.make("thread-antigravity-workspace-change");
      const modelSelection = { instanceId, model: "gemini-test-low" } as const;
      const session = yield* adapter.openSession({
        threadId,
        providerSessionId: ProviderSessionId.make("provider-session-antigravity-workspace-change"),
        modelSelection,
        runtimePolicy: policyFor(workspaceA),
      });
      const providerThread = yield* session.ensureThread({
        threadId,
        modelSelection,
        runtimePolicy: policyFor(workspaceA),
      });
      const now = yield* DateTime.now;
      yield* session
        .startTurn({
          appThread: {
            createdBy: "user",
            creationSource: "web",
            id: threadId,
            projectId: ProjectId.make("project-antigravity-workspace-change"),
            title: "Antigravity workspace change",
            providerInstanceId: instanceId,
            modelSelection,
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: workspaceB,
            activeProviderThreadId: providerThread.id,
            lineage: { parentThreadId: null, relationshipToParent: null, rootThreadId: threadId },
            forkedFrom: null,
            createdAt: now,
            updatedAt: now,
            archivedAt: null,
            settledOverride: null,
            settledAt: null,
            lastVisitedAt: null,
            deletedAt: null,
          },
          threadId,
          runId: RunId.make("run-antigravity-workspace-change"),
          runOrdinal: 1,
          providerTurnOrdinal: 1,
          attemptId: RunAttemptId.make("attempt-antigravity-workspace-change"),
          rootNodeId: NodeId.make("node-antigravity-workspace-change"),
          providerThread,
          message: {
            createdBy: "user",
            creationSource: "web",
            messageId: MessageId.make("message-antigravity-workspace-change"),
            text: "read b.txt",
            attachments: [document],
          },
          modelSelection,
          runtimePolicy: policyFor(workspaceB),
        })
        .pipe(Effect.forkScoped);
      yield* session.events.pipe(
        Stream.filter((event) => event.type === "provider_turn.updated"),
        Stream.runHead,
      );
      const sent = yield* Deferred.await(promptReceived);
      assert.deepEqual(
        sent.prompt.filter((block) => block.type === "resource_link"),
        [
          {
            type: "resource_link",
            uri: (yield* path.toFileUrl(documentPath)).href,
            name: "diagram.pdf",
            mimeType: "application/pdf",
          },
        ],
      );
      assert.include(JSON.stringify(sent.prompt), host.resolveAttachmentPath(document)!);
      if (readTextFile === undefined) {
        return yield* Effect.die("Antigravity sessions must serve client file requests");
      }
      const context = { requestId: "test-read", method: "fs/read_text_file" };
      const fromB = yield* readTextFile(
        { sessionId: "mock-session-1", path: path.join(workspaceB, "b.txt") },
        context,
      );
      assert.equal(fromB.content, "from b");
      const fromA = yield* readTextFile(
        { sessionId: "mock-session-1", path: path.join(workspaceA, "a.txt") },
        context,
      ).pipe(Effect.exit);
      assert.isTrue(Exit.isFailure(fromA), "the previous workspace is no longer readable");
    }).pipe(Effect.provide(layerSession), Effect.scoped),
  );
});

describe("AntigravityAdapterV2 html_render pages", () => {
  it.effect("shows the page html_render published when the agent reports only a summary", () =>
    Effect.gen(function* () {
      const childProcessSpawner = yield* ChildProcessSpawner.ChildProcessSpawner;
      const path = yield* Path.Path;
      const crypto = yield* Crypto.Crypto;
      const mcpSessions = yield* McpProviderSessions.McpProviderSessions;
      const mockAgentPath = yield* path.fromFileUrl(
        new URL("../../../scripts/acp-mock-agent.ts", import.meta.url),
      );
      type RuntimeService = AcpSessionRuntime.AcpSessionRuntime["Service"];
      let sessionUpdate: Parameters<RuntimeService["handleSessionUpdate"]>[0] | undefined;
      const instanceId = ProviderInstanceId.make("antigravity-html-render-test");
      const threadId = ThreadId.make("thread-antigravity-html-render");
      const page = (name: string) => ({
        attachmentId: `${threadId}-${name}-html`,
        title: "Revenue",
        height: 240,
      });
      // Long enough that Antigravity bounds the html the adapter sees.
      const rows = Array.from({ length: 500 }, (_, row) => `<tr><td>Row ${row}</td></tr>`);
      const report = { html: `<table>${rows.join("")}</table>`, title: "Revenue", height: 240 };
      const failed = { ...report, html: "<p>Revenue</p>" };
      const errored = { ...report, html: "<p>Revenue error</p>" };
      const adapter = yield* makeAntigravityAdapterV2({
        instanceId,
        selfInvocation: yield* resolveSelfInvocation(),
        makeRuntime: (input) =>
          makeAntigravityAcpRuntime({
            ...input,
            childProcessSpawner,
            spawn: {
              command: process.execPath,
              args: [mockAgentPath],
              cwd: input.cwd,
              env: { T3_ACP_ANTIGRAVITY: "1" },
            },
          }).pipe(
            Effect.provideService(Crypto.Crypto, crypto),
            Effect.map((runtime): RuntimeService => ({
              ...runtime,
              handleSessionUpdate: (handler) =>
                Effect.sync(() => {
                  sessionUpdate = handler;
                }).pipe(Effect.andThen(runtime.handleSessionUpdate(handler))),
              // agy_acp_server 1.3/1.4 without a permission prompt: the call is
              // titled "Running <tool>" and completes with the step's summary
              // in place of the MCP result.
              prompt: () =>
                Effect.gen(function* () {
                  const send = (update: EffectAcpSchema.SessionUpdate) =>
                    sessionUpdate === undefined
                      ? Effect.die("the adapter must handle session updates")
                      : sessionUpdate(
                          normalizeAntigravitySessionUpdate({
                            sessionId: "mock-session-1",
                            update,
                          }),
                        );
                  const calls = [
                    ["published", report],
                    ["unpublished", { ...report, html: "<p>Costs</p>" }],
                    ["failed", failed],
                    ["error", errored],
                  ] as const;
                  for (const [toolCallId, rawInput] of calls) {
                    yield* send({
                      sessionUpdate: "tool_call",
                      toolCallId,
                      title: "Running html_render",
                      kind: "other",
                      status: "in_progress",
                      rawInput,
                    });
                  }
                  yield* mcpSessions.recordHtmlRender(threadId, report, page("report"));
                  yield* mcpSessions.recordHtmlRender(threadId, failed, page("failed"));
                  yield* mcpSessions.recordHtmlRender(threadId, errored, page("error"));
                  for (const [toolCallId, status] of [
                    ["unpublished", "completed"],
                    ["failed", "failed"],
                    ["published", "completed"],
                    ["published", "completed"],
                  ] as const) {
                    yield* send({
                      sessionUpdate: "tool_call_update",
                      toolCallId,
                      status,
                      rawOutput: `Summary of ${toolCallId}`,
                    });
                  }
                  yield* send({
                    sessionUpdate: "tool_call_update",
                    toolCallId: "error",
                    status: "completed",
                    rawOutput: { result: { isError: true, content: [] } },
                  });
                  for (const [name, rawInput] of [
                    ["failed", failed],
                    ["error", errored],
                  ] as const) {
                    const toolCallId = `${name}-retry`;
                    yield* send({
                      sessionUpdate: "tool_call",
                      toolCallId,
                      title: "Running html_render",
                      kind: "other",
                      status: "in_progress",
                      rawInput,
                    });
                    yield* mcpSessions.recordHtmlRender(threadId, rawInput, page(toolCallId));
                    yield* send({
                      sessionUpdate: "tool_call_update",
                      toolCallId: name,
                      status: name === "failed" ? "failed" : "completed",
                      rawOutput:
                        name === "failed"
                          ? "Summary of failed"
                          : { result: { isError: true, content: [] } },
                    });
                    yield* send({
                      sessionUpdate: "tool_call_update",
                      toolCallId,
                      status: "completed",
                      rawOutput: `Summary of ${toolCallId}`,
                    });
                  }
                  yield* mcpSessions.recordHtmlRender(threadId, report, page("replacement"));
                  yield* send({
                    sessionUpdate: "tool_call_update",
                    toolCallId: "published",
                    status: "completed",
                    rawOutput: { htmlRender: page("replacement") },
                  });
                  yield* send({
                    sessionUpdate: "tool_call_update",
                    toolCallId: "published",
                    status: "completed",
                    rawOutput: "Summary of published",
                  });
                  return { stopReason: "end_turn" as const };
                }),
            })),
          ),
        withProcess: (_stop, task) => task,
        // @effect-diagnostics-next-line effectSucceedWithVoid:off - This optional result requires undefined, not the wider void type.
        defaultModel: Effect.succeed(undefined),
      });
      const runtimePolicy = ProviderAdapter.ProviderAdapterV2RuntimePolicy.make({
        runtimeMode: "full-access",
        interactionMode: "default",
        cwd: process.cwd(),
      });
      const modelSelection = { instanceId, model: "gemini-test-low" } as const;
      const session = yield* adapter.openSession({
        threadId,
        providerSessionId: ProviderSessionId.make("provider-session-antigravity-html-render"),
        modelSelection,
        runtimePolicy,
      });
      const providerThread = yield* session.ensureThread({
        threadId,
        modelSelection,
        runtimePolicy,
      });
      const now = yield* DateTime.now;
      yield* session.startTurn({
        appThread: {
          createdBy: "user",
          creationSource: "web",
          id: threadId,
          projectId: ProjectId.make("project-antigravity-html-render"),
          title: "Antigravity html_render",
          providerInstanceId: instanceId,
          modelSelection,
          runtimeMode: "full-access",
          interactionMode: "default",
          branch: null,
          worktreePath: process.cwd(),
          activeProviderThreadId: providerThread.id,
          lineage: { parentThreadId: null, relationshipToParent: null, rootThreadId: threadId },
          forkedFrom: null,
          createdAt: now,
          updatedAt: now,
          archivedAt: null,
          settledOverride: null,
          settledAt: null,
          lastVisitedAt: null,
          deletedAt: null,
        },
        threadId,
        runId: RunId.make("run-antigravity-html-render"),
        runOrdinal: 1,
        providerTurnOrdinal: 1,
        attemptId: RunAttemptId.make("attempt-antigravity-html-render"),
        rootNodeId: NodeId.make("node-antigravity-html-render"),
        providerThread,
        message: {
          createdBy: "user",
          creationSource: "web",
          messageId: MessageId.make("message-antigravity-html-render"),
          text: "chart the revenue",
          attachments: [],
        },
        modelSelection,
        runtimePolicy,
      });
      const events = Array.from(
        yield* session.events.pipe(
          Stream.takeUntil((event) => event.type === "turn.terminal"),
          Stream.runCollect,
        ),
      );
      const tool = (nativeId: string) => {
        const event = events.findLast(
          (event) =>
            event.type === "turn_item.updated" &&
            event.turnItem.nativeItemRef?.nativeId === nativeId,
        );
        if (event?.type !== "turn_item.updated" || event.turnItem.type !== "dynamic_tool") {
          return undefined;
        }
        const item = event.turnItem;
        return {
          status: item.status,
          toolName: item.toolName,
          page: htmlRenderFromToolItem(item),
          output: item.output,
        };
      };

      assert.deepEqual(tool("published"), {
        status: "completed",
        toolName: "t3-code.html_render",
        page: page("replacement"),
        output: { htmlRender: page("replacement") },
      });
      assert.deepEqual(tool("unpublished"), {
        status: "completed",
        toolName: "t3-code.html_render",
        page: undefined,
        output: "Summary of unpublished",
      });
      assert.deepEqual(tool("failed"), {
        status: "failed",
        toolName: "t3-code.html_render",
        page: undefined,
        output: "Summary of failed",
      });
      assert.deepEqual(tool("error"), {
        status: "completed",
        toolName: "t3-code.html_render",
        page: undefined,
        output: [],
      });
      assert.deepEqual(
        events.flatMap((event) =>
          event.type === "turn_item.updated" &&
          event.turnItem.type === "dynamic_tool" &&
          event.turnItem.nativeItemRef?.nativeId === "published" &&
          event.turnItem.status === "completed"
            ? [htmlRenderFromToolItem(event.turnItem)]
            : [],
        ),
        [page("report"), page("report"), page("replacement"), page("replacement")],
      );
      for (const name of ["failed-retry", "error-retry"]) {
        assert.deepEqual(tool(name), {
          status: "completed",
          toolName: "t3-code.html_render",
          page: page(name),
          output: { htmlRender: page(name) },
        });
      }
      assert.strictEqual(yield* mcpSessions.takeHtmlRender(threadId, report), undefined);
      assert.strictEqual(yield* mcpSessions.takeHtmlRender(threadId, failed), undefined);
      assert.strictEqual(yield* mcpSessions.takeHtmlRender(threadId, errored), undefined);
    }).pipe(Effect.provide(layerSession), Effect.scoped),
  );
});

describe("AntigravityAdapterV2 subagent reads", () => {
  it.effect("completes a read T3 served when the agent later fails it with a step error", () =>
    Effect.gen(function* () {
      const childProcessSpawner = yield* ChildProcessSpawner.ChildProcessSpawner;
      const fileSystem = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const crypto = yield* Crypto.Crypto;
      const mockAgentPath = yield* path.fromFileUrl(
        new URL("../../../scripts/acp-mock-agent.ts", import.meta.url),
      );
      const workspace = yield* fileSystem.makeTempDirectoryScoped({
        prefix: "t3-antigravity-reads-",
      });
      const outside = yield* fileSystem.makeTempDirectoryScoped({
        prefix: "t3-antigravity-reads-outside-",
      });
      const served = path.join(workspace, "served.ts");
      yield* fileSystem.writeFileString(served, "export {};");
      const denied = path.join(outside, "secret.txt");
      yield* fileSystem.writeFileString(denied, "secret");
      const unseen = path.join(workspace, "unseen.ts");
      const retried = path.join(workspace, "retried.ts");
      const stepError = 'Model produced invalid output. ("model output error")';
      type RuntimeService = AcpSessionRuntime.AcpSessionRuntime["Service"];
      let sessionUpdate: Parameters<RuntimeService["handleSessionUpdate"]>[0] | undefined;
      let readTextFile: Parameters<RuntimeService["handleReadTextFile"]>[0] | undefined;
      const instanceId = ProviderInstanceId.make("antigravity-subagent-reads-test");
      const threadId = ThreadId.make("thread-antigravity-subagent-reads");
      const adapter = yield* makeAntigravityAdapterV2({
        instanceId,
        selfInvocation: yield* resolveSelfInvocation(),
        makeRuntime: (input) =>
          makeAntigravityAcpRuntime({
            ...input,
            childProcessSpawner,
            spawn: {
              command: process.execPath,
              args: [mockAgentPath],
              cwd: input.cwd,
              env: { T3_ACP_ANTIGRAVITY: "1" },
            },
          }).pipe(
            Effect.provideService(Crypto.Crypto, crypto),
            Effect.map((runtime): RuntimeService => ({
              ...runtime,
              handleSessionUpdate: (handler) =>
                Effect.sync(() => {
                  sessionUpdate = handler;
                }).pipe(Effect.andThen(runtime.handleSessionUpdate(handler))),
              handleReadTextFile: (handler) =>
                Effect.sync(() => {
                  readTextFile = handler;
                }).pipe(Effect.andThen(runtime.handleReadTextFile(handler))),
              // agy_acp_server announces a subagent's client_view_file on the parent session,
              // never completes it, then fails every open call with the next step error.
              prompt: () =>
                Effect.gen(function* () {
                  if (sessionUpdate === undefined || readTextFile === undefined) {
                    return yield* Effect.die("the adapter must handle updates and reads");
                  }
                  const send = sessionUpdate;
                  const handleRead = readTextFile;
                  const update = (update: EffectAcpSchema.SessionUpdate) =>
                    send(
                      normalizeAntigravitySessionUpdate({ sessionId: "mock-session-1", update }),
                    );
                  // The agent's own view_file never reaches T3, so it must not take a served read.
                  const reads = [
                    ["call_native", served, "Running view_file"],
                    ["call_served", served, "Running client_view_file"],
                    ["call_missing", retried, "Running client_view_file"],
                    ["call_retried", retried, "Running client_view_file"],
                    ["call_denied", denied, "Running client_view_file"],
                    ["call_unseen", unseen, "Running client_view_file"],
                  ] as const;
                  for (const [toolCallId, target, title] of reads) {
                    yield* update({
                      sessionUpdate: "tool_call",
                      toolCallId,
                      title,
                      kind: "read",
                      status: "in_progress",
                      rawInput: { absolute_path: target },
                      locations: [{ path: target }],
                    });
                  }
                  const serve = (target: string) =>
                    handleRead(
                      { sessionId: "subagent-conversation", path: target },
                      { requestId: `read-${target}`, method: "fs/read_text_file" },
                    ).pipe(Effect.exit);
                  yield* serve(served);
                  yield* serve(retried);
                  yield* fileSystem.writeFileString(retried, "export {};").pipe(Effect.orDie);
                  yield* serve(retried);
                  yield* serve(denied);
                  for (const [toolCallId] of reads) {
                    yield* update({
                      sessionUpdate: "tool_call_update",
                      toolCallId,
                      status: "failed",
                      rawOutput: stepError,
                    });
                  }
                  return { stopReason: "end_turn" as const };
                }),
            })),
          ),
        withProcess: (_stop, task) => task,
        // @effect-diagnostics-next-line effectSucceedWithVoid:off - This optional result requires undefined, not the wider void type.
        defaultModel: Effect.succeed(undefined),
      });
      const runtimePolicy = ProviderAdapter.ProviderAdapterV2RuntimePolicy.make({
        runtimeMode: "full-access",
        interactionMode: "default",
        cwd: workspace,
      });
      const modelSelection = { instanceId, model: "gemini-test-low" } as const;
      const session = yield* adapter.openSession({
        threadId,
        providerSessionId: ProviderSessionId.make("provider-session-antigravity-subagent-reads"),
        modelSelection,
        runtimePolicy,
      });
      const providerThread = yield* session.ensureThread({
        threadId,
        modelSelection,
        runtimePolicy,
      });
      const now = yield* DateTime.now;
      yield* session.startTurn({
        appThread: {
          createdBy: "user",
          creationSource: "web",
          id: threadId,
          projectId: ProjectId.make("project-antigravity-subagent-reads"),
          title: "Antigravity subagent reads",
          providerInstanceId: instanceId,
          modelSelection,
          runtimeMode: "full-access",
          interactionMode: "default",
          branch: null,
          worktreePath: workspace,
          activeProviderThreadId: providerThread.id,
          lineage: { parentThreadId: null, relationshipToParent: null, rootThreadId: threadId },
          forkedFrom: null,
          createdAt: now,
          updatedAt: now,
          archivedAt: null,
          settledOverride: null,
          settledAt: null,
          lastVisitedAt: null,
          deletedAt: null,
        },
        threadId,
        runId: RunId.make("run-antigravity-subagent-reads"),
        runOrdinal: 1,
        providerTurnOrdinal: 1,
        attemptId: RunAttemptId.make("attempt-antigravity-subagent-reads"),
        rootNodeId: NodeId.make("node-antigravity-subagent-reads"),
        providerThread,
        message: {
          createdBy: "user",
          creationSource: "web",
          messageId: MessageId.make("message-antigravity-subagent-reads"),
          text: "review the codebase",
          attachments: [],
        },
        modelSelection,
        runtimePolicy,
      });
      const events = Array.from(
        yield* session.events.pipe(
          Stream.takeUntil((event) => event.type === "turn.terminal"),
          Stream.runCollect,
        ),
      );
      const read = (nativeId: string) => {
        const event = events.findLast(
          (event) =>
            event.type === "turn_item.updated" &&
            event.turnItem.nativeItemRef?.nativeId === nativeId,
        );
        return event?.type === "turn_item.updated" && event.turnItem.type === "dynamic_tool"
          ? { status: event.turnItem.status, output: event.turnItem.output }
          : undefined;
      };

      const firstEvent = (nativeId: string, status: string) =>
        events.findIndex(
          (event) =>
            event.type === "turn_item.updated" &&
            event.turnItem.nativeItemRef?.nativeId === nativeId &&
            event.turnItem.status === status,
        );
      // T3 completes a served read itself instead of leaving it running until the flush.
      assert.isAbove(firstEvent("call_served", "completed"), -1);
      assert.isBelow(firstEvent("call_served", "completed"), firstEvent("call_native", "failed"));
      const failed = { status: "failed" as const, output: stepError };
      assert.deepEqual(read("call_served"), { status: "completed", output: undefined });
      assert.deepEqual(read("call_retried"), { status: "completed", output: undefined });
      assert.deepEqual(read("call_native"), failed);
      assert.deepEqual(read("call_missing"), failed);
      assert.deepEqual(read("call_denied"), failed);
      assert.deepEqual(read("call_unseen"), failed);
    }).pipe(Effect.provide(layerSession), Effect.scoped),
  );
});

function encodeVarintTest(value: number): Array<number> {
  const out: Array<number> = [];
  let n = BigInt(value);
  while (n >= 0x80n) {
    out.push(Number((n & 0x7fn) | 0x80n));
    n >>= 7n;
  }
  out.push(Number(n));
  return out;
}

function encodeTagLenBytesTest(field: number, payload: ReadonlyArray<number>): Array<number> {
  return [...encodeVarintTest((field << 3) | 2), ...encodeVarintTest(payload.length), ...payload];
}

function encodeTimestampProtoTest(ms: number): Array<number> {
  const seconds = Math.floor(ms / 1000);
  const nanos = (ms % 1000) * 1_000_000;
  return [
    ...encodeVarintTest((1 << 3) | 0),
    ...encodeVarintTest(seconds),
    ...(nanos > 0 ? [...encodeVarintTest((2 << 3) | 0), ...encodeVarintTest(nanos)] : []),
  ];
}

function encodeCheckpointMetadataTest(input: {
  readonly startedMs: number;
  readonly completedMs: number;
  readonly uncachedInput?: number;
  readonly cachedInput?: number;
}): Uint8Array {
  const bytes: Array<number> = [
    ...encodeTagLenBytesTest(1, encodeTimestampProtoTest(input.startedMs)),
    ...encodeTagLenBytesTest(32, encodeTimestampProtoTest(input.startedMs)),
    ...encodeTagLenBytesTest(8, encodeTimestampProtoTest(input.completedMs)),
  ];
  const usage: Array<number> = [];
  if (input.uncachedInput !== undefined) {
    usage.push(...encodeVarintTest((2 << 3) | 0), ...encodeVarintTest(input.uncachedInput));
  }
  if (input.cachedInput !== undefined) {
    usage.push(...encodeVarintTest((5 << 3) | 0), ...encodeVarintTest(input.cachedInput));
  }
  if (usage.length > 0) {
    bytes.push(...encodeTagLenBytesTest(9, usage));
  }
  return Uint8Array.from(bytes);
}

function createSyntheticAntigravityDb(dbPath: string): NodeSqlite.DatabaseSync {
  const db = new NodeSqlite.DatabaseSync(dbPath);
  db.exec(`
    PRAGMA journal_mode = WAL;
    CREATE TABLE steps (
      idx INTEGER PRIMARY KEY,
      step_type INTEGER NOT NULL,
      status INTEGER NOT NULL,
      metadata BLOB,
      error_details BLOB
    );
    CREATE INDEX idx_steps_step_type ON steps(step_type);
  `);
  return db;
}

describe("AntigravityAdapterV2 native compaction telemetry", () => {
  it.effect("keeps supportsCompaction false and exposes no compactThread method", () =>
    Effect.gen(function* () {
      const childProcessSpawner = yield* ChildProcessSpawner.ChildProcessSpawner;
      const crypto = yield* Crypto.Crypto;
      const pathService = yield* Path.Path;
      const mockAgentPath = yield* pathService.fromFileUrl(
        new URL("../../../scripts/acp-mock-agent.ts", import.meta.url),
      );
      const instanceId = ProviderInstanceId.make("antigravity-compaction-caps");
      const adapter = yield* makeAntigravityAdapterV2({
        instanceId,
        selfInvocation: yield* resolveSelfInvocation(),
        makeRuntime: (input) =>
          makeAntigravityAcpRuntime({
            ...input,
            childProcessSpawner,
            spawn: {
              command: process.execPath,
              args: [mockAgentPath],
              cwd: input.cwd,
              env: { T3_ACP_ANTIGRAVITY: "1" },
            },
          }).pipe(Effect.provideService(Crypto.Crypto, crypto)),
        withProcess: (_stop, task) => task,
        // @effect-diagnostics-next-line effectSucceedWithVoid:off
        defaultModel: Effect.succeed(undefined),
      });
      assert.strictEqual(flavor.supportsCompaction, false);
      const runtimePolicy = ProviderAdapter.ProviderAdapterV2RuntimePolicy.make({
        runtimeMode: "full-access",
        interactionMode: "default",
        cwd: process.cwd(),
      });
      const session = yield* adapter.openSession({
        threadId: ThreadId.make("thread-ag-caps"),
        providerSessionId: ProviderSessionId.make("provider-session-ag-caps"),
        modelSelection: { instanceId, model: "gemini-test-low" },
        runtimePolicy,
      });
      assert.isUndefined(session.compactThread);
    }).pipe(Effect.provide(layerSession), Effect.scoped),
  );

  it.effect(
    "emits strong root compactions on usage drop, failed turns, and idle reconcile without duplicates or subagent leakage",
    () =>
      Effect.gen(function* () {
        const fileSystem = yield* FileSystem.FileSystem;
        const profileDirectory = yield* fileSystem.makeTempDirectoryScoped({
          prefix: "t3-ag-compaction-profile-",
        });
        const workspace = yield* fileSystem.makeTempDirectoryScoped({
          prefix: "t3-ag-compaction-ws-",
        });
        const pathService = yield* Path.Path;
        const nativeUuid = "affd9fb3-94f8-42fd-b222-c5bb49c54bab";
        const convDir = pathService.join(profileDirectory, "antigravity-acp", "conversations");
        yield* fileSystem.makeDirectory(convDir, { recursive: true });
        const db = createSyntheticAntigravityDb(pathService.join(convDir, `${nativeUuid}.db`));

        const persistedItemIds = new Set<string>();
        let promptCallCount = 0;
        let sessionUpdateHandler:
          | Parameters<AcpSessionRuntime.AcpSessionRuntime["Service"]["handleSessionUpdate"]>[0]
          | undefined;

        const childProcessSpawner = yield* ChildProcessSpawner.ChildProcessSpawner;
        const crypto = yield* Crypto.Crypto;
        const mockAgentPath = yield* pathService.fromFileUrl(
          new URL("../../../scripts/acp-mock-agent.ts", import.meta.url),
        );
        type RuntimeService = AcpSessionRuntime.AcpSessionRuntime["Service"];
        const makeStubRuntime = (
          input: Parameters<Parameters<typeof makeAntigravityAdapterV2>[0]["makeRuntime"]>[0],
        ) =>
          makeAntigravityAcpRuntime({
            ...input,
            childProcessSpawner,
            spawn: {
              command: process.execPath,
              args: [mockAgentPath],
              cwd: input.cwd,
              env: { T3_ACP_ANTIGRAVITY: "1" },
            },
          }).pipe(
            Effect.provideService(Crypto.Crypto, crypto),
            Effect.map((runtime): RuntimeService => ({
              ...runtime,
              start: () =>
                runtime.start().pipe(
                  Effect.map((started) => ({
                    ...started,
                    sessionId: nativeUuid,
                  })),
                ),
              loadSession: () =>
                runtime.start().pipe(
                  Effect.map((started) => ({
                    ...started,
                    sessionId: nativeUuid,
                  })),
                ),
              handleSessionUpdate: (handler) =>
                Effect.sync(() => {
                  sessionUpdateHandler = handler;
                }).pipe(Effect.andThen(runtime.handleSessionUpdate(handler))),
              prompt: () =>
                Effect.gen(function* () {
                  promptCallCount += 1;
                  if (promptCallCount === 1) {
                    if (sessionUpdateHandler) {
                      yield* sessionUpdateHandler({
                        sessionId: nativeUuid,
                        update: {
                          sessionUpdate: "usage_update",
                          used: 500_000,
                          size: 1_000_000,
                        } as unknown as EffectAcpSchema.SessionUpdate,
                      });
                    }
                    db.prepare(
                      "INSERT INTO steps (idx, step_type, status, metadata, error_details) VALUES (?, 23, 3, ?, NULL)",
                    ).run(
                      12,
                      encodeCheckpointMetadataTest({
                        startedMs: 1_770_000_000_000,
                        completedMs: 1_770_000_004_000,
                        uncachedInput: 100_000,
                        cachedInput: 400_000,
                      }),
                    );
                    if (sessionUpdateHandler) {
                      yield* sessionUpdateHandler({
                        sessionId: nativeUuid,
                        update: {
                          sessionUpdate: "usage_update",
                          used: 120_000,
                          size: 1_000_000,
                        } as unknown as EffectAcpSchema.SessionUpdate,
                      });
                    }
                    return { stopReason: "end_turn" } as EffectAcpSchema.PromptResponse;
                  }
                  db.prepare(
                    "INSERT INTO steps (idx, step_type, status, metadata, error_details) VALUES (?, 23, 5, ?, NULL)",
                  ).run(
                    45,
                    encodeCheckpointMetadataTest({
                      startedMs: 1_770_000_100_000,
                      completedMs: 1_770_000_105_000,
                      uncachedInput: 60_000,
                      cachedInput: 340_000,
                    }),
                  );
                  return yield* new EffectAcpErrors.AcpRequestError({
                    method: "session/prompt",
                    code: -32603,
                    errorMessage: "simulated prompt failure after checkpoint",
                  });
                }),
            })),
          );

        const instanceId = ProviderInstanceId.make("antigravity-compaction-e2e");
        const adapter = yield* makeAntigravityAdapterV2({
          instanceId,
          profileDirectory,
          hasPersistedTurnItem: ({ itemId }) => Effect.succeed(persistedItemIds.has(itemId)),
          selfInvocation: yield* resolveSelfInvocation(),
          makeRuntime: makeStubRuntime,
          withProcess: (_stop, task) => task,
          // @effect-diagnostics-next-line effectSucceedWithVoid:off
          defaultModel: Effect.succeed(undefined),
        });

        const threadId = ThreadId.make("thread-ag-compaction-e2e");
        const modelSelection = { instanceId, model: "gemini-test-low" } as const;
        const runtimePolicy = ProviderAdapter.ProviderAdapterV2RuntimePolicy.make({
          runtimeMode: "full-access",
          interactionMode: "default",
          cwd: workspace,
        });
        const session = yield* adapter.openSession({
          threadId,
          providerSessionId: ProviderSessionId.make("provider-session-ag-compaction-e2e"),
          modelSelection,
          runtimePolicy,
        });
        let providerThread = yield* session.ensureThread({
          threadId,
          modelSelection,
          runtimePolicy,
        });
        const now = yield* DateTime.now;
        const rootNode1 = NodeId.make("node-ag-compaction-1");
        yield* session.startTurn({
          appThread: {
            createdBy: "user",
            creationSource: "web",
            id: threadId,
            projectId: ProjectId.make("project-ag-compaction"),
            title: "Antigravity compaction",
            providerInstanceId: instanceId,
            modelSelection,
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: workspace,
            activeProviderThreadId: providerThread.id,
            lineage: { parentThreadId: null, relationshipToParent: null, rootThreadId: threadId },
            forkedFrom: null,
            createdAt: now,
            updatedAt: now,
            archivedAt: null,
            settledOverride: null,
            settledAt: null,
            lastVisitedAt: null,
            deletedAt: null,
          },
          threadId,
          runId: RunId.make("run-ag-compaction-1"),
          runOrdinal: 1,
          providerTurnOrdinal: 1,
          attemptId: RunAttemptId.make("attempt-ag-compaction-1"),
          rootNodeId: rootNode1,
          providerThread,
          message: {
            createdBy: "user",
            creationSource: "web",
            messageId: MessageId.make("msg-ag-compaction-1"),
            text: "turn 1",
            attachments: [],
          },
          modelSelection,
          runtimePolicy,
        });

        const turn1Events = Array.from(
          yield* session.events.pipe(
            Stream.takeUntil((event) => event.type === "turn.terminal"),
            Stream.runCollect,
          ),
        );
        const turn1Compactions = turn1Events.flatMap((event) =>
          event.type === "turn_item.updated" && event.turnItem.type === "compaction"
            ? [event.turnItem]
            : [],
        );
        assert.equal(turn1Compactions.length, 1);
        const c1 = turn1Compactions[0]!;
        assert.equal(c1.nodeId, rootNode1);
        assert.isNull(c1.parentItemId);
        assert.equal(c1.status, "completed");
        assert.equal(c1.beforeTokenCount, 500_000);
        assert.equal(c1.nativeItemRef?.nativeId, `${nativeUuid}:checkpoint:12`);
        assert.equal(c1.nativeItemRef?.strength, "strong");
        persistedItemIds.add(c1.id);

        const cursorUpdates1 = turn1Events.flatMap((event) =>
          event.type === "provider_thread.updated" &&
          event.providerThread.nativeMetadata?.antigravityCompactionCursor
            ? [event.providerThread]
            : [],
        );
        assert.isAbove(cursorUpdates1.length, 0);
        providerThread = cursorUpdates1[cursorUpdates1.length - 1]!;
        assert.equal(
          providerThread.nativeMetadata?.antigravityCompactionCursor?.lastTerminalStepIndex,
          12,
        );
        assert.equal(
          providerThread.nativeMetadata?.antigravityCompactionCursor?.coverageState,
          "verified",
        );

        // Turn 2: fails after step 45 commits; finalizeTurn must still reconcile step 45!
        const rootNode2 = NodeId.make("node-ag-compaction-2");
        yield* session.startTurn({
          appThread: {
            createdBy: "user",
            creationSource: "web",
            id: threadId,
            projectId: ProjectId.make("project-ag-compaction"),
            title: "Antigravity compaction",
            providerInstanceId: instanceId,
            modelSelection,
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: workspace,
            activeProviderThreadId: providerThread.id,
            lineage: { parentThreadId: null, relationshipToParent: null, rootThreadId: threadId },
            forkedFrom: null,
            createdAt: now,
            updatedAt: now,
            archivedAt: null,
            settledOverride: null,
            settledAt: null,
            lastVisitedAt: null,
            deletedAt: null,
          },
          threadId,
          runId: RunId.make("run-ag-compaction-2"),
          runOrdinal: 2,
          providerTurnOrdinal: 2,
          attemptId: RunAttemptId.make("attempt-ag-compaction-2"),
          rootNodeId: rootNode2,
          providerThread,
          message: {
            createdBy: "user",
            creationSource: "web",
            messageId: MessageId.make("msg-ag-compaction-2"),
            text: "turn 2",
            attachments: [],
          },
          modelSelection,
          runtimePolicy,
        });
        const turn2Events = Array.from(
          yield* session.events.pipe(
            Stream.takeUntil((event) => event.type === "turn.terminal"),
            Stream.runCollect,
          ),
        );
        const turn2Compactions = turn2Events.flatMap((event) =>
          event.type === "turn_item.updated" && event.turnItem.type === "compaction"
            ? [event.turnItem]
            : [],
        );
        assert.equal(turn2Compactions.length, 1);
        assert.equal(turn2Compactions[0]!.nativeItemRef?.nativeId, `${nativeUuid}:checkpoint:45`);
        assert.equal(turn2Compactions[0]!.nodeId, rootNode2);
        assert.equal(turn2Compactions[0]!.beforeTokenCount, 400_000);
        persistedItemIds.add(turn2Compactions[0]!.id);

        const cursorUpdates2 = turn2Events.flatMap((event) =>
          event.type === "provider_thread.updated" &&
          event.providerThread.nativeMetadata?.antigravityCompactionCursor
            ? [event.providerThread]
            : [],
        );
        providerThread = cursorUpdates2[cursorUpdates2.length - 1]!;
        assert.equal(
          providerThread.nativeMetadata?.antigravityCompactionCursor?.lastTerminalStepIndex,
          45,
        );

        // Idle reconcile: insert step 70, call reconcileNativeCompactions with no active run.
        db.prepare(
          "INSERT INTO steps (idx, step_type, status, metadata, error_details) VALUES (?, 23, 3, ?, NULL)",
        ).run(
          70,
          encodeCheckpointMetadataTest({
            startedMs: 1_770_000_200_000,
            completedMs: 1_770_000_203_000,
            uncachedInput: 50_000,
            cachedInput: 250_000,
          }),
        );
        assert.isDefined(session.reconcileNativeCompactions);
        yield* session.reconcileNativeCompactions!({
          providerThread,
          rootNodeId: NodeId.make(`${threadId}:root`),
        });
        const idleEvents = Array.from(
          yield* session.events.pipe(
            Stream.takeUntil(
              (event) =>
                event.type === "provider_thread.updated" &&
                event.providerThread.nativeMetadata?.antigravityCompactionCursor
                  ?.lastTerminalStepIndex === 70,
            ),
            Stream.runCollect,
          ),
        );
        const idleCompactions = idleEvents.flatMap((event) =>
          event.type === "turn_item.updated" && event.turnItem.type === "compaction"
            ? [event.turnItem]
            : [],
        );
        assert.equal(idleCompactions.length, 1);
        assert.isNull(idleCompactions[0]!.runId);
        assert.isNull(idleCompactions[0]!.providerTurnId);
        assert.equal(idleCompactions[0]!.nodeId, NodeId.make(`${threadId}:root`));
        assert.equal(idleCompactions[0]!.nativeItemRef?.nativeId, `${nativeUuid}:checkpoint:70`);
        assert.equal(idleCompactions[0]!.nativeItemRef?.strength, "strong");
        persistedItemIds.add(idleCompactions[0]!.id);

        // Reset cursor on a fresh session: hasPersistedTurnItem prevents duplicate emission while advancing cursor!
        const freshSession = yield* adapter.openSession({
          threadId,
          providerSessionId: ProviderSessionId.make("provider-session-ag-compaction-e2e-replay"),
          modelSelection,
          runtimePolicy,
        });
        const resetThread = {
          ...providerThread,
          nativeMetadata: undefined,
        };
        yield* freshSession.reconcileNativeCompactions!({
          providerThread: resetThread,
          rootNodeId: NodeId.make(`${threadId}:root`),
        });
        const replayEvents = Array.from(
          yield* freshSession.events.pipe(
            Stream.takeUntil(
              (event) =>
                event.type === "provider_thread.updated" &&
                event.providerThread.nativeMetadata?.antigravityCompactionCursor
                  ?.lastTerminalStepIndex === 70,
            ),
            Stream.runCollect,
          ),
        );
        const replayCompactions = replayEvents.filter(
          (event) => event.type === "turn_item.updated" && event.turnItem.type === "compaction",
        );
        assert.equal(replayCompactions.length, 0);

        // Subagent providerThread (ownerNodeId !== null) must never emit any events, followed by
        // missing DB which sets coverageState = "unknown" and preserves lastTerminalStepIndex.
        const subagentThread = {
          ...providerThread,
          ownerNodeId: NodeId.make("subagent-node-1"),
          nativeMetadata: undefined,
        };
        yield* freshSession.reconcileNativeCompactions!({
          providerThread: subagentThread,
          rootNodeId: NodeId.make("subagent-node-1"),
        });
        const missingSessionThread = {
          ...providerThread,
          nativeThreadRef: {
            ...providerThread.nativeThreadRef!,
            nativeId: "11111111-2222-4333-8444-555555555555",
          },
          nativeMetadata: {
            antigravityCompactionCursor: {
              lastTerminalStepIndex: 12,
              lastCheckedAt: DateTime.formatIso(now),
              coverageState: "verified" as const,
            },
          },
        };
        yield* freshSession.reconcileNativeCompactions!({
          providerThread: missingSessionThread,
          rootNodeId: NodeId.make(`${threadId}:root`),
        });
        const tailEvents = Array.from(
          yield* freshSession.events.pipe(
            Stream.takeUntil(
              (event) =>
                event.type === "provider_thread.updated" &&
                event.providerThread.nativeMetadata?.antigravityCompactionCursor?.coverageState ===
                  "unknown",
            ),
            Stream.runCollect,
          ),
        );
        assert.equal(
          tailEvents.filter((event) => event.type === "turn_item.updated").length,
          0,
          "subagent reconcile and missing DB must emit zero turn items",
        );
        const unknownUpdate = tailEvents.find(
          (event) =>
            event.type === "provider_thread.updated" &&
            event.providerThread.nativeMetadata?.antigravityCompactionCursor?.coverageState ===
              "unknown",
        );
        assert.isDefined(unknownUpdate);
        assert.equal(
          unknownUpdate?.type === "provider_thread.updated"
            ? unknownUpdate.providerThread.nativeMetadata?.antigravityCompactionCursor
                ?.lastTerminalStepIndex
            : undefined,
          12,
        );

        db.close();
      }).pipe(Effect.provide(layerSession), Effect.scoped),
  );

  it.live(
    "bounds and fail-softs turn-path compaction reads when the reader throws a defect or stalls past timeout",
    () =>
      Effect.gen(function* () {
        const fileSystem = yield* FileSystem.FileSystem;
        const workspace = yield* fileSystem.makeTempDirectoryScoped({
          prefix: "t3-ag-compaction-failsoft-",
        });
        const pathService = yield* Path.Path;
        const crypto = yield* Crypto.Crypto;
        const host = yield* ProviderHost.ProviderHost;
        const childProcessSpawner = yield* ChildProcessSpawner.ChildProcessSpawner;
        const mockAgentPath = yield* pathService.fromFileUrl(
          new URL("../../../scripts/acp-mock-agent.ts", import.meta.url),
        );
        const nativeUuid = "22222222-3333-4444-8555-666666666666";
        const instanceId = ProviderInstanceId.make("antigravity-compaction-failsoft");

        let readMode: "defect" | "hang" = "defect";
        const baseFlavor = makeAntigravityAcpAdapterFlavor({
          instanceId,
          crypto,
          fileSystem,
          path: pathService,
          host,
          selfInvocation: yield* resolveSelfInvocation(),
          makeRuntime: (input) =>
            makeAntigravityAcpRuntime({
              ...input,
              childProcessSpawner,
              spawn: {
                command: process.execPath,
                args: [mockAgentPath],
                cwd: input.cwd,
                env: { T3_ACP_ANTIGRAVITY: "1" },
              },
            }).pipe(
              Effect.provideService(Crypto.Crypto, crypto),
              Effect.map((runtime) => ({
                ...runtime,
                start: () =>
                  runtime.start().pipe(
                    Effect.map((started) => ({
                      ...started,
                      sessionId: nativeUuid,
                    })),
                  ),
                loadSession: () =>
                  runtime.start().pipe(
                    Effect.map((started) => ({
                      ...started,
                      sessionId: nativeUuid,
                    })),
                  ),
                prompt: () =>
                  Effect.succeed({ stopReason: "end_turn" } as EffectAcpSchema.PromptResponse),
              })),
            ),
          withProcess: (_stop, task) => task,
          // @effect-diagnostics-next-line effectSucceedWithVoid:off
          defaultModel: Effect.succeed(undefined),
        });

        const adapter = yield* makeAcpAdapterV2({
          instanceId,
          selfInvocation: yield* resolveSelfInvocation(),
          flavor: {
            ...baseFlavor,
            readNativeCompactions: () =>
              readMode === "defect"
                ? Effect.die(new Error("simulated native reader defect"))
                : Effect.never,
          },
        });

        const threadId = ThreadId.make("thread-ag-failsoft");
        const modelSelection = { instanceId, model: "gemini-test-low" } as const;
        const runtimePolicy = ProviderAdapter.ProviderAdapterV2RuntimePolicy.make({
          runtimeMode: "full-access",
          interactionMode: "default",
          cwd: workspace,
        });
        const session = yield* adapter.openSession({
          threadId,
          providerSessionId: ProviderSessionId.make("provider-session-ag-failsoft"),
          modelSelection,
          runtimePolicy,
        });
        const providerThread = yield* session.ensureThread({
          threadId,
          modelSelection,
          runtimePolicy,
        });
        const now = yield* DateTime.now;
        const baseAppThread = {
          createdBy: "user" as const,
          creationSource: "web" as const,
          id: threadId,
          projectId: ProjectId.make("project-ag-failsoft"),
          title: "Antigravity failsoft",
          providerInstanceId: instanceId,
          modelSelection,
          runtimeMode: "full-access" as const,
          interactionMode: "default" as const,
          branch: null,
          worktreePath: workspace,
          activeProviderThreadId: providerThread.id,
          lineage: { parentThreadId: null, relationshipToParent: null, rootThreadId: threadId },
          forkedFrom: null,
          createdAt: now,
          updatedAt: now,
          archivedAt: null,
          settledOverride: null,
          settledAt: null,
          lastVisitedAt: null,
          deletedAt: null,
        };

        // Turn 1: reader throws a defect -> turn still completes and degrades cursor to unknown/read-failed.
        yield* session.startTurn({
          appThread: baseAppThread,
          threadId,
          runId: RunId.make("run-ag-failsoft-1"),
          runOrdinal: 1,
          providerTurnOrdinal: 1,
          attemptId: RunAttemptId.make("attempt-ag-failsoft-1"),
          rootNodeId: NodeId.make("node-ag-failsoft-1"),
          providerThread,
          message: {
            createdBy: "user",
            creationSource: "web",
            messageId: MessageId.make("msg-ag-failsoft-1"),
            text: "turn 1",
            attachments: [],
          },
          modelSelection,
          runtimePolicy,
        });
        const turn1Events = Array.from(
          yield* session.events.pipe(
            Stream.takeUntil((event) => event.type === "turn.terminal"),
            Stream.runCollect,
          ),
        );
        const turn1Terminal = turn1Events.find((e) => e.type === "turn.terminal");
        assert.isDefined(turn1Terminal);
        if (turn1Terminal?.type === "turn.terminal") {
          assert.equal(turn1Terminal.status, "completed");
        }
        const defectCursor = [...turn1Events]
          .reverse()
          .find(
            (e) =>
              e.type === "provider_thread.updated" &&
              e.providerThread.nativeMetadata?.antigravityCompactionCursor?.coverageState ===
                "unknown",
          );
        assert.isDefined(defectCursor);
        if (defectCursor?.type === "provider_thread.updated") {
          assert.equal(
            defectCursor.providerThread.nativeMetadata?.antigravityCompactionCursor?.reason,
            "read-failed",
          );
        }

        // Turn 2: reader hangs indefinitely -> bounded 1,500ms/2,000ms timeout allows turn to complete cleanly.
        readMode = "hang";
        const startedAtMs = DateTime.toEpochMillis(yield* DateTime.now);
        yield* session.startTurn({
          appThread: baseAppThread,
          threadId,
          runId: RunId.make("run-ag-failsoft-2"),
          runOrdinal: 2,
          providerTurnOrdinal: 2,
          attemptId: RunAttemptId.make("attempt-ag-failsoft-2"),
          rootNodeId: NodeId.make("node-ag-failsoft-2"),
          providerThread,
          message: {
            createdBy: "user",
            creationSource: "web",
            messageId: MessageId.make("msg-ag-failsoft-2"),
            text: "turn 2",
            attachments: [],
          },
          modelSelection,
          runtimePolicy,
        });
        const turn2Events = Array.from(
          yield* session.events.pipe(
            Stream.takeUntil((event) => event.type === "turn.terminal"),
            Stream.runCollect,
          ),
        );
        const turn2ElapsedMs = DateTime.toEpochMillis(yield* DateTime.now) - startedAtMs;
        // Two turn-boundary compaction syncs (turn start + turn completion), each bounded at 1,500ms read / 2,000ms sync.
        assert.isAtLeast(turn2ElapsedMs, 2_500);
        assert.isBelow(turn2ElapsedMs, 5_000);
        const turn2Terminal = turn2Events.find((e) => e.type === "turn.terminal");
        assert.isDefined(turn2Terminal);
        if (turn2Terminal?.type === "turn.terminal") {
          assert.equal(turn2Terminal.status, "completed");
        }
        const timeoutCursor = [...turn2Events]
          .reverse()
          .find(
            (e) =>
              e.type === "provider_thread.updated" &&
              e.providerThread.nativeMetadata?.antigravityCompactionCursor?.reason ===
                "read-timeout",
          );
        assert.isDefined(timeoutCursor);
      }).pipe(Effect.provide(layerSession), Effect.scoped),
  );

  it.effect(
    "emits strong root compactions for >250ms active-WAL reads within the 1,500ms/2,000ms turn-boundary bounds and still fails closed on true timeout",
    () =>
      Effect.gen(function* () {
        const fileSystem = yield* FileSystem.FileSystem;
        const workspace = yield* fileSystem.makeTempDirectoryScoped({
          prefix: "t3-ag-compaction-slow-bounds-",
        });
        const pathService = yield* Path.Path;
        const crypto = yield* Crypto.Crypto;
        const host = yield* ProviderHost.ProviderHost;
        const childProcessSpawner = yield* ChildProcessSpawner.ChildProcessSpawner;
        const mockAgentPath = yield* pathService.fromFileUrl(
          new URL("../../../scripts/acp-mock-agent.ts", import.meta.url),
        );
        const nativeUuid = "33333333-4444-4555-8666-777777777777";
        const instanceId = ProviderInstanceId.make("antigravity-compaction-slow-bounds");

        const slowReadStarted1 = yield* Deferred.make<void>();
        const slowReadStarted2 = yield* Deferred.make<void>();
        const hangReadStarted1 = yield* Deferred.make<void>();
        const hangReadStarted2 = yield* Deferred.make<void>();
        let readMode: "slow-ok" | "hang" = "slow-ok";
        let slowReadCalls = 0;
        let hangReadCalls = 0;

        const baseFlavor = makeAntigravityAcpAdapterFlavor({
          instanceId,
          crypto,
          fileSystem,
          path: pathService,
          host,
          selfInvocation: yield* resolveSelfInvocation(),
          makeRuntime: (input) =>
            makeAntigravityAcpRuntime({
              ...input,
              childProcessSpawner,
              spawn: {
                command: process.execPath,
                args: [mockAgentPath],
                cwd: input.cwd,
                env: { T3_ACP_ANTIGRAVITY: "1" },
              },
            }).pipe(
              Effect.provideService(Crypto.Crypto, crypto),
              Effect.map((runtime) => ({
                ...runtime,
                start: () =>
                  runtime.start().pipe(
                    Effect.map((started) => ({
                      ...started,
                      sessionId: nativeUuid,
                    })),
                  ),
                loadSession: () =>
                  runtime.start().pipe(
                    Effect.map((started) => ({
                      ...started,
                      sessionId: nativeUuid,
                    })),
                  ),
                prompt: () =>
                  Effect.succeed({ stopReason: "end_turn" } as EffectAcpSchema.PromptResponse),
              })),
            ),
          withProcess: (_stop, task) => task,
          // @effect-diagnostics-next-line effectSucceedWithVoid:off
          defaultModel: Effect.succeed(undefined),
        });

        const adapter = yield* makeAcpAdapterV2({
          instanceId,
          selfInvocation: yield* resolveSelfInvocation(),
          flavor: {
            ...baseFlavor,
            readNativeCompactions: ({ sessionId, afterStepIndex }) =>
              readMode === "slow-ok"
                ? Effect.gen(function* () {
                    slowReadCalls += 1;
                    yield* Deferred.succeed(
                      slowReadCalls === 1 ? slowReadStarted1 : slowReadStarted2,
                      undefined,
                    );
                    yield* Effect.sleep("600 millis");
                    if (afterStepIndex >= 17) {
                      return {
                        state: "ok" as const,
                        compactions: [],
                        nextTerminalStepIndex: afterStepIndex,
                      };
                    }
                    return {
                      state: "ok" as const,
                      compactions: [
                        {
                          stepIndex: 17,
                          nativeItemId: `${sessionId}:checkpoint:17`,
                          startedAt: DateTime.makeUnsafe(1_770_500_000_000),
                          completedAt: DateTime.makeUnsafe(1_770_500_005_000),
                          beforeTokenCount: 182_000,
                        },
                      ],
                      nextTerminalStepIndex: 17,
                    };
                  })
                : Effect.gen(function* () {
                    hangReadCalls += 1;
                    yield* Deferred.succeed(
                      hangReadCalls === 1 ? hangReadStarted1 : hangReadStarted2,
                      undefined,
                    );
                    return yield* Effect.never;
                  }),
          },
        });

        const threadId = ThreadId.make("thread-ag-slow-bounds");
        const modelSelection = { instanceId, model: "gemini-test-low" } as const;
        const runtimePolicy = ProviderAdapter.ProviderAdapterV2RuntimePolicy.make({
          runtimeMode: "full-access",
          interactionMode: "default",
          cwd: workspace,
        });
        const session = yield* adapter.openSession({
          threadId,
          providerSessionId: ProviderSessionId.make("provider-session-ag-slow-bounds"),
          modelSelection,
          runtimePolicy,
        });
        const providerThread = yield* session.ensureThread({
          threadId,
          modelSelection,
          runtimePolicy,
        });
        const now = yield* DateTime.now;
        const baseAppThread = {
          createdBy: "user" as const,
          creationSource: "web" as const,
          id: threadId,
          projectId: ProjectId.make("project-ag-slow-bounds"),
          title: "Antigravity slow bounds",
          providerInstanceId: instanceId,
          modelSelection,
          runtimeMode: "full-access" as const,
          interactionMode: "default" as const,
          branch: null,
          worktreePath: workspace,
          activeProviderThreadId: providerThread.id,
          lineage: { parentThreadId: null, relationshipToParent: null, rootThreadId: threadId },
          forkedFrom: null,
          createdAt: now,
          updatedAt: now,
          archivedAt: null,
          settledOverride: null,
          settledAt: null,
          lastVisitedAt: null,
          deletedAt: null,
        };

        // Turn 1: 600ms slow read (>250ms old limit, <1,500ms new limit) succeeds and emits strong :root compaction.
        const slowTurnFiber = yield* session
          .startTurn({
            appThread: baseAppThread,
            threadId,
            runId: RunId.make("run-ag-slow-1"),
            runOrdinal: 1,
            providerTurnOrdinal: 1,
            attemptId: RunAttemptId.make("attempt-ag-slow-1"),
            rootNodeId: NodeId.make("node:thread:thread-ag-slow-bounds:root"),
            providerThread,
            message: {
              createdBy: "user",
              creationSource: "web",
              messageId: MessageId.make("msg-ag-slow-1"),
              text: "turn slow ok",
              attachments: [],
            },
            modelSelection,
            runtimePolicy,
          })
          .pipe(Effect.forkScoped);
        const slowEventsFiber = yield* session.events.pipe(
          Stream.takeUntil((event) => event.type === "turn.terminal"),
          Stream.runCollect,
          Effect.forkScoped,
        );
        yield* Deferred.await(slowReadStarted1);
        yield* TestClock.adjust("600 millis");
        yield* Fiber.join(slowTurnFiber);
        yield* Deferred.await(slowReadStarted2);
        yield* TestClock.adjust("600 millis");
        const slowOkEvents = Array.from(yield* Fiber.join(slowEventsFiber));

        const slowOkCompaction = slowOkEvents.find(
          (e) => e.type === "turn_item.updated" && e.turnItem.type === "compaction",
        );
        assert.isDefined(slowOkCompaction);
        if (
          slowOkCompaction?.type === "turn_item.updated" &&
          slowOkCompaction.turnItem.type === "compaction"
        ) {
          assert.equal(slowOkCompaction.turnItem.nativeItemRef?.strength, "strong");
          assert.equal(
            slowOkCompaction.turnItem.nativeItemRef?.nativeId,
            `${nativeUuid}:checkpoint:17`,
          );
          assert.equal(slowOkCompaction.turnItem.beforeTokenCount, 182_000);
        }
        const slowOkVerifiedCursor = [...slowOkEvents]
          .reverse()
          .find(
            (e) =>
              e.type === "provider_thread.updated" &&
              e.providerThread.nativeMetadata?.antigravityCompactionCursor?.coverageState ===
                "verified",
          );
        assert.isDefined(slowOkVerifiedCursor);

        // Turn 2: truly hung read (>1,500ms) fails closed as unknown/read-timeout cleanly.
        readMode = "hang";
        const hangTurnFiber = yield* session
          .startTurn({
            appThread: baseAppThread,
            threadId,
            runId: RunId.make("run-ag-hang-2"),
            runOrdinal: 2,
            providerTurnOrdinal: 2,
            attemptId: RunAttemptId.make("attempt-ag-hang-2"),
            rootNodeId: NodeId.make("node:thread:thread-ag-slow-bounds:root"),
            providerThread,
            message: {
              createdBy: "user",
              creationSource: "web",
              messageId: MessageId.make("msg-ag-hang-2"),
              text: "turn hang",
              attachments: [],
            },
            modelSelection,
            runtimePolicy,
          })
          .pipe(Effect.forkScoped);
        const hangEventsFiber = yield* session.events.pipe(
          Stream.takeUntil((event) => event.type === "turn.terminal"),
          Stream.runCollect,
          Effect.forkScoped,
        );
        yield* Deferred.await(hangReadStarted1);
        yield* TestClock.adjust("1500 millis");
        yield* Fiber.join(hangTurnFiber);
        yield* Deferred.await(hangReadStarted2);
        yield* TestClock.adjust("1500 millis");
        const hangEvents = Array.from(yield* Fiber.join(hangEventsFiber));
        const hangTimeoutCursor = [...hangEvents]
          .reverse()
          .find(
            (e) =>
              e.type === "provider_thread.updated" &&
              e.providerThread.nativeMetadata?.antigravityCompactionCursor?.reason ===
                "read-timeout",
          );
        assert.isDefined(hangTimeoutCursor);
      }).pipe(Effect.provide(layerSession), Effect.scoped),
  );
});
