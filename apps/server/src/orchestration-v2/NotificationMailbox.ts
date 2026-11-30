import {
  latestProviderTurnForAttempt,
  type MessageId,
  type OrchestrationV2ConversationMessage,
  type OrchestrationV2Run,
  type OrchestrationV2ThreadProjection,
} from "@t3tools/contracts";

export function isBufferedProviderNotification(
  message: OrchestrationV2ConversationMessage,
): boolean {
  return (
    message.createdBy === "agent" &&
    message.creationSource === "provider" &&
    message.notification !== undefined &&
    message.delegatedCompletion === undefined
  );
}

/**
 * Resolve the delegated-completion delivery message owned by a dedicated delivery run.
 * Separates immutable delivery ownership from `run.userMessageId`, which `steering_restart`
 * updates to the active steering prompt.
 */
export function ownedDelegatedCompletionMessage(
  projection: Pick<OrchestrationV2ThreadProjection, "messages"> &
    Partial<Pick<OrchestrationV2ThreadProjection, "attempts" | "turnItems">>,
  run: OrchestrationV2Run,
): OrchestrationV2ConversationMessage | undefined {
  if (run.delegatedCompletionDelivery !== undefined) {
    const owned = projection.messages.find(
      (candidate) => candidate.id === run.delegatedCompletionDelivery?.messageId,
    );
    return owned?.delegatedCompletion !== undefined ? owned : undefined;
  }
  const direct = projection.messages.find((candidate) => candidate.id === run.userMessageId);
  if (direct?.delegatedCompletion !== undefined) {
    return direct;
  }
  if (projection.attempts === undefined || projection.turnItems === undefined) {
    return undefined;
  }
  const runAttempts = projection.attempts.filter((attempt) => attempt.runId === run.id);
  const initialAttempt = runAttempts.find(
    (attempt) => attempt.attemptOrdinal === 1 && attempt.reason === "initial",
  );
  if (
    initialAttempt === undefined ||
    !runAttempts.some((attempt) => attempt.reason === "steering_restart")
  ) {
    return undefined;
  }
  const steeredMessageIds = new Set<MessageId>();
  let initialInputMessageId: MessageId | undefined;
  for (const item of projection.turnItems) {
    if (item.type !== "user_message" || item.runId !== run.id) continue;
    if (item.inputIntent === "steer" || item.inputIntent === "promoted_queued_to_steer") {
      steeredMessageIds.add(item.messageId);
    } else if (
      (item.inputIntent === "turn_start" || item.inputIntent === "queued_turn") &&
      (item.nodeId === null || item.nodeId === initialAttempt.rootNodeId) &&
      initialInputMessageId === undefined
    ) {
      initialInputMessageId = item.messageId;
    }
  }
  return projection.messages.find(
    (candidate) =>
      candidate.runId === run.id &&
      candidate.delegatedCompletion !== undefined &&
      candidate.nodeId === initialAttempt.rootNodeId &&
      !steeredMessageIds.has(candidate.id) &&
      (initialInputMessageId === undefined || candidate.id === initialInputMessageId),
  );
}

/** Acceptance and receipts cannot commit atomically; reuse message ids for at-least-once delivery. */
export function isUndeliveredMailboxSteer(
  projection: Pick<OrchestrationV2ThreadProjection, "messages" | "runs" | "providerTurns"> &
    Partial<Pick<OrchestrationV2ThreadProjection, "attempts" | "turnItems">>,
  messageId: MessageId,
): boolean {
  const message = projection.messages.find((candidate) => candidate.id === messageId);
  if (message?.delegatedCompletion === undefined) return false;
  const run = projection.runs.find((candidate) => candidate.id === message.runId);
  if (run === undefined) return false;
  if (ownedDelegatedCompletionMessage(projection, run)?.id === message.id) {
    return false;
  }
  return (
    run.userMessageId !== message.id &&
    (["completed", "failed", "interrupted", "cancelled", "rolled_back"].includes(run.status) ||
      latestProviderTurnForAttempt(projection.providerTurns, run.activeAttemptId)?.status ===
        "completed")
  );
}
