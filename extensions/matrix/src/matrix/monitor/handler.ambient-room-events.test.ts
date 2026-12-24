import { shouldAckReaction } from "openclaw/plugin-sdk/channel-feedback";
import { beforeEach, describe, expect, it, vi } from "vitest";
import {
  formatMatrixInboundEventDeliveryTarget,
  matrixInboundEventDelivery,
} from "../../inbound-event-delivery.js";
import { installMatrixMonitorTestRuntime } from "../../test-runtime.js";
import type { CoreConfig } from "../../types.js";
import {
  createMatrixHandlerTestHarness,
  createMatrixTextMessageEvent,
} from "./handler.test-helpers.js";
import type { MatrixRawEvent } from "./types.js";

const sendMocks = vi.hoisted(() => ({
  editMessageMatrix: vi.fn(async () => "$edited"),
  prepareMatrixSingleText: vi.fn((text: string) => ({
    trimmedText: text.trim(),
    convertedText: text.trim(),
    singleEventLimit: 4000,
    fitsInSingleEvent: true,
  })),
  reactMatrixMessage: vi.fn(async (..._args: unknown[]) => {}),
  resolveMatrixMentionsForBody: vi.fn(async () => ({})),
  sendMessageMatrix: vi.fn(async () => ({ messageId: "$sent", roomId: "!RoomCase:example.org" })),
  sendReadReceiptMatrix: vi.fn(async () => {}),
  sendSingleTextMessageMatrix: vi.fn(async () => ({
    messageId: "$draft",
    roomId: "!RoomCase:example.org",
  })),
  sendTypingMatrix: vi.fn(async () => {}),
}));

// mock-isolation: Verify Matrix monitor ambient room event behavior without network calls.
vi.mock("../send.js", () => sendMocks);

const ROOM_ID = "!RoomCase:example.org";
const SESSION_KEY = "agent:main:matrix:channel:!RoomCase:example.org";

type HarnessOptions = NonNullable<Parameters<typeof createMatrixHandlerTestHarness>[0]>;
type DispatchCallArg = {
  ctx: {
    SessionKey?: string;
    InboundEventKind?: string;
    InboundHistory?: Array<{ body: string }>;
  };
  replyOptions?: {
    sourceReplyDeliveryMode?: string;
    suppressTyping?: boolean;
    disableBlockStreaming?: boolean;
    onPartialReply?: unknown;
    allowProgressCallbacksWhenSourceDeliverySuppressed?: boolean;
    queuedDeliveryCorrelations?: Array<{ begin: () => () => void }>;
  };
};

function ambientConfig(overrides?: {
  unmentionedInbound?: "room_event" | "user_request";
  visibleReplies?: "automatic" | "message_tool";
  agentUnmentionedInbound?: "room_event" | "user_request";
  ackReactionScope?: "all" | "direct" | "group-all" | "group-mentions" | "off" | "none";
  groupAllowFrom?: string[];
}): CoreConfig {
  return {
    messages: {
      ackReaction: "👀",
      ackReactionScope: overrides?.ackReactionScope ?? "group-all",
      groupChat: {
        ...(overrides?.unmentionedInbound
          ? { unmentionedInbound: overrides.unmentionedInbound }
          : {}),
        ...(overrides?.visibleReplies ? { visibleReplies: overrides.visibleReplies } : {}),
      },
    },
    channels: {
      matrix: {
        dm: { allowFrom: ["*"] },
        ...(overrides?.groupAllowFrom ? { groupAllowFrom: overrides.groupAllowFrom } : {}),
      },
    },
    ...(overrides?.agentUnmentionedInbound
      ? {
          agents: {
            list: [
              {
                id: "main",
                groupChat: { unmentionedInbound: overrides.agentUnmentionedInbound },
              },
            ],
          },
        }
      : {}),
  } as CoreConfig;
}

function setupAmbientHarness(options: HarnessOptions = {}) {
  const cfg = options.cfg ?? ambientConfig({ unmentionedInbound: "room_event" });
  const dispatchInboundMessage = vi.fn(
    options.dispatchInboundMessage ??
      (async () => ({
        queuedFinal: false,
        counts: { final: 0, block: 0, tool: 0 },
      })),
  );
  const harness = createMatrixHandlerTestHarness({
    cfg,
    groupPolicy: "open",
    isDirectMessage: false,
    roomsConfig: { [ROOM_ID]: { requireMention: false } },
    historyLimit: 10,
    shouldAckReaction,
    resolveAgentRoute: () => ({
      agentId: "main",
      channel: "matrix",
      accountId: "ops",
      sessionKey: options.isDirectMessage ? "agent:main:main" : SESSION_KEY,
      mainSessionKey: "agent:main:main",
      matchedBy: "binding.account",
    }),
    ...options,
    dispatchInboundMessage,
  });
  const dispatchCall = (index = 0) =>
    dispatchInboundMessage.mock.calls[index]?.[0] as DispatchCallArg | undefined;
  return {
    ...harness,
    dispatchInboundMessage,
    dispatchCall,
  };
}

function createThreadEvent(params: {
  eventId: string;
  body: string;
  threadRootId: string;
  originServerTs?: number;
}): MatrixRawEvent {
  return {
    type: "m.room.message",
    sender: "@user:example.org",
    event_id: params.eventId,
    origin_server_ts: params.originServerTs ?? 1_700_000_000_000,
    content: {
      msgtype: "m.text",
      body: params.body,
      "m.relates_to": {
        rel_type: "m.thread",
        event_id: params.threadRootId,
      },
    },
  };
}

beforeEach(() => {
  installMatrixMonitorTestRuntime();
  sendMocks.reactMatrixMessage.mockClear();
  sendMocks.sendMessageMatrix.mockClear();
  sendMocks.sendReadReceiptMatrix.mockClear();
  sendMocks.sendSingleTextMessageMatrix.mockClear();
  sendMocks.sendTypingMatrix.mockClear();
});

describe("matrix monitor ambient room events", () => {
  it("classifies unmentioned always-on room messages as quiet room events", async () => {
    const harness = setupAmbientHarness({
      streaming: "partial",
      previewToolProgressEnabled: true,
      blockStreamingEnabled: true,
    });

    await harness.handler(
      ROOM_ID,
      createMatrixTextMessageEvent({ eventId: "$e1", body: "anyone around?" }),
    );

    expect(harness.dispatchInboundMessage).toHaveBeenCalledTimes(1);
    const call = harness.dispatchCall(0)!;
    expect(call.ctx.InboundEventKind).toBe("room_event");
    expect(call.replyOptions?.sourceReplyDeliveryMode).toBe("message_tool_only");
    expect(call.replyOptions?.suppressTyping).toBe(true);
    expect(call.replyOptions?.disableBlockStreaming).toBe(true);
    expect(call.replyOptions?.onPartialReply).toBeUndefined();
    expect(call.replyOptions?.allowProgressCallbacksWhenSourceDeliverySuppressed).toBeUndefined();
    expect(sendMocks.reactMatrixMessage).not.toHaveBeenCalled();
    await vi.waitFor(() => {
      expect(sendMocks.sendReadReceiptMatrix).toHaveBeenCalledTimes(1);
    });
    expect(sendMocks.sendSingleTextMessageMatrix).not.toHaveBeenCalled();
  });

  it("keeps mentions, commands, abort requests, and DMs as ordinary user requests", async () => {
    const harness = setupAmbientHarness({
      cfg: ambientConfig({
        unmentionedInbound: "room_event",
        groupAllowFrom: ["@user:example.org"],
      }),
      shouldHandleTextCommands: () => true,
      hasControlCommand: (body) => Boolean(body?.trim().startsWith("/status")),
    });

    await harness.handler(
      ROOM_ID,
      createMatrixTextMessageEvent({
        eventId: "$mention",
        body: "@bot hello",
        mentions: { user_ids: ["@bot:example.org"] },
      }),
    );
    await harness.handler(
      ROOM_ID,
      createMatrixTextMessageEvent({ eventId: "$cmd", body: "/status" }),
    );
    await harness.handler(
      ROOM_ID,
      createMatrixTextMessageEvent({ eventId: "$abort", body: "/stop" }),
    );

    const dmHarness = setupAmbientHarness({ isDirectMessage: true });
    await dmHarness.handler(
      "!dm:example.org",
      createMatrixTextMessageEvent({ eventId: "$dm", body: "just chatting" }),
    );

    const roomCalls = harness.dispatchInboundMessage.mock.calls.map(
      (call) => call[0] as DispatchCallArg,
    );
    expect(roomCalls.map((call) => call.ctx.InboundEventKind)).toEqual([
      "user_request",
      "user_request",
      "user_request",
    ]);
    expect(roomCalls.map((call) => call.replyOptions?.suppressTyping)).toEqual([
      undefined,
      undefined,
      undefined,
    ]);
    const disabledCmdHarness = setupAmbientHarness({
      cfg: ambientConfig({
        unmentionedInbound: "room_event",
        groupAllowFrom: ["@user:example.org"],
      }),
      shouldHandleTextCommands: () => false,
      hasControlCommand: (body) => Boolean(body?.trim().startsWith("/status")),
    });
    await disabledCmdHarness.handler(
      ROOM_ID,
      createMatrixTextMessageEvent({ eventId: "$cmd-disabled", body: "/status" }),
    );
    expect(disabledCmdHarness.dispatchCall(0)?.ctx.InboundEventKind).toBe("user_request");

    expect(dmHarness.dispatchCall(0)?.ctx.InboundEventKind).toBe("user_request");
    expect(sendMocks.sendReadReceiptMatrix).toHaveBeenCalledTimes(5);
  });

  it("applies agent-specific unmentionedInbound override and preserves requireMention gating", async () => {
    const agentOverrideHarness = setupAmbientHarness({
      cfg: ambientConfig({ agentUnmentionedInbound: "room_event" }),
    });
    await agentOverrideHarness.handler(
      ROOM_ID,
      createMatrixTextMessageEvent({ eventId: "$agent-override", body: "ambient chatter" }),
    );
    expect(agentOverrideHarness.dispatchCall(0)?.ctx.InboundEventKind).toBe("room_event");

    const mentionGatedHarness = setupAmbientHarness({
      roomsConfig: { [ROOM_ID]: { requireMention: true } },
    });
    await mentionGatedHarness.handler(
      ROOM_ID,
      createMatrixTextMessageEvent({ eventId: "$skipped", body: "not mentioned" }),
    );
    expect(mentionGatedHarness.dispatchInboundMessage).not.toHaveBeenCalled();
  });

  it("still adds ack reactions for ambient room events when ackReactionScope is all", async () => {
    const harness = setupAmbientHarness({
      cfg: ambientConfig({ unmentionedInbound: "room_event", ackReactionScope: "all" }),
    });

    await harness.handler(
      ROOM_ID,
      createMatrixTextMessageEvent({ eventId: "$ack-all", body: "quiet message" }),
    );

    await vi.waitFor(() => {
      expect(sendMocks.reactMatrixMessage).toHaveBeenCalledWith(ROOM_ID, "$ack-all", "👀", {
        client: expect.anything(),
      });
    });
  });

  it("keeps partial drafts disabled for message_tool_only mentions while allowing progress drafts", async () => {
    const cfg = ambientConfig({
      unmentionedInbound: "room_event",
      visibleReplies: "message_tool",
    });
    const partialHarness = setupAmbientHarness({
      cfg,
      streaming: "partial",
      blockStreamingEnabled: true,
    });
    const progressHarness = setupAmbientHarness({
      cfg,
      streaming: "progress",
      blockStreamingEnabled: true,
    });
    const mentionEvent = createMatrixTextMessageEvent({
      eventId: "$mention-tool-only",
      body: "@bot help",
      mentions: { user_ids: ["@bot:example.org"] },
    });

    await partialHarness.handler(ROOM_ID, mentionEvent);
    await progressHarness.handler(ROOM_ID, mentionEvent);

    const partialCall = partialHarness.dispatchCall(0)!;
    expect(partialCall.ctx.InboundEventKind).toBe("user_request");
    expect(partialCall.replyOptions?.sourceReplyDeliveryMode).toBe("message_tool_only");
    expect(partialCall.replyOptions?.disableBlockStreaming).toBe(true);
    expect(partialCall.replyOptions?.onPartialReply).toBeUndefined();

    const progressCall = progressHarness.dispatchCall(0)!;
    expect(progressCall.replyOptions?.disableBlockStreaming).toBe(true);
    expect(progressCall.replyOptions?.allowProgressCallbacksWhenSourceDeliverySuppressed).toBe(
      true,
    );
  });

  it("suppresses restart-recovery tombstone notices for ambient room events", async () => {
    const tombstoneError = Object.assign(new Error("tombstoned"), {
      code: "SESSION_RESTART_RECOVERY_TOMBSTONE",
    });
    const harness = setupAmbientHarness({
      dispatchInboundMessage: async () => {
        throw tombstoneError;
      },
    });

    await harness.handler(
      ROOM_ID,
      createMatrixTextMessageEvent({ eventId: "$tombstone", body: "ambient" }),
    );

    expect(sendMocks.sendMessageMatrix).not.toHaveBeenCalled();
  });

  it("retains unconsumed room history until an outbound message-tool delivery matches room and thread", async () => {
    let notifyOnDispatch: (() => void) | undefined;
    const harness = setupAmbientHarness({
      dispatchInboundMessage: async () => {
        notifyOnDispatch?.();
        return { queuedFinal: false, counts: { final: 0, block: 0, tool: 0 } };
      },
    });

    await harness.handler(
      ROOM_ID,
      createMatrixTextMessageEvent({ eventId: "$m1", body: "first ambient", originServerTs: 1000 }),
    );
    await harness.handler(
      ROOM_ID,
      createMatrixTextMessageEvent({
        eventId: "$m2",
        body: "second ambient",
        originServerTs: 2000,
      }),
    );

    expect(harness.dispatchCall(1)?.ctx.InboundHistory?.map((entry) => entry.body)).toEqual([
      "first ambient",
    ]);

    notifyOnDispatch = () => {
      matrixInboundEventDelivery.notify({
        sessionKey: SESSION_KEY,
        inboundEventKind: "room_event",
        to: formatMatrixInboundEventDeliveryTarget(ROOM_ID.toLowerCase()),
        accountId: "ops",
      });
    };
    await harness.handler(
      ROOM_ID,
      createMatrixTextMessageEvent({ eventId: "$m3", body: "third ambient", originServerTs: 3000 }),
    );
    expect(harness.dispatchCall(2)?.ctx.InboundHistory?.map((entry) => entry.body)).toEqual([
      "first ambient",
      "second ambient",
    ]);

    notifyOnDispatch = undefined;
    await harness.handler(
      ROOM_ID,
      createMatrixTextMessageEvent({
        eventId: "$m4",
        body: "fourth ambient",
        originServerTs: 4000,
      }),
    );
    expect(harness.dispatchCall(3)?.ctx.InboundHistory?.map((entry) => entry.body)).toEqual([
      "first ambient",
      "second ambient",
      "third ambient",
    ]);

    const queuedBegin =
      harness.dispatchCall(3)?.replyOptions?.queuedDeliveryCorrelations?.[0]?.begin;
    expect(queuedBegin).toBeTypeOf("function");

    const endThreadMismatch = queuedBegin?.();
    matrixInboundEventDelivery.notify({
      sessionKey: SESSION_KEY,
      inboundEventKind: "room_event",
      to: formatMatrixInboundEventDeliveryTarget(`room:${ROOM_ID}`, "$unrelated-thread"),
      accountId: "ops",
    });
    endThreadMismatch?.();

    await harness.handler(
      ROOM_ID,
      createMatrixTextMessageEvent({
        eventId: "$m4b",
        body: "still unconsumed after thread send",
        originServerTs: 4500,
      }),
    );
    expect(harness.dispatchCall(4)?.ctx.InboundHistory?.map((entry) => entry.body)).toEqual([
      "first ambient",
      "second ambient",
      "third ambient",
      "fourth ambient",
    ]);

    const matchingBegin =
      harness.dispatchCall(4)?.replyOptions?.queuedDeliveryCorrelations?.[0]?.begin;
    const end = matchingBegin?.();
    matrixInboundEventDelivery.notify({
      sessionKey: SESSION_KEY,
      inboundEventKind: "room_event",
      to: formatMatrixInboundEventDeliveryTarget(`room:${ROOM_ID}`),
      accountId: "ops",
    });
    end?.();

    await harness.handler(
      ROOM_ID,
      createMatrixTextMessageEvent({
        eventId: "$m5",
        body: "after delivery",
        originServerTs: 5000,
      }),
    );
    expect(harness.dispatchCall(5)?.ctx.InboundHistory).toBeUndefined();
  });

  it("scopes ambient thread delivery correlation to the matching Matrix thread", async () => {
    const harness = setupAmbientHarness();

    await harness.handler(
      ROOM_ID,
      createThreadEvent({
        eventId: "$t1",
        body: "thread note 1",
        threadRootId: "$thread-a",
        originServerTs: 1000,
      }),
    );
    const threadSessionKey = harness.dispatchCall(0)?.ctx.SessionKey;
    expect(threadSessionKey).toContain(":thread:$thread-a");
    const begin = harness.dispatchCall(0)?.replyOptions?.queuedDeliveryCorrelations?.[0]?.begin;

    const endWrongThread = begin?.();
    matrixInboundEventDelivery.notify({
      sessionKey: threadSessionKey,
      inboundEventKind: "room_event",
      to: formatMatrixInboundEventDeliveryTarget(ROOM_ID, "$thread-b"),
      accountId: "ops",
    });
    endWrongThread?.();

    await harness.handler(
      ROOM_ID,
      createThreadEvent({
        eventId: "$t2",
        body: "thread note 2",
        threadRootId: "$thread-a",
        originServerTs: 2000,
      }),
    );
    expect(harness.dispatchCall(1)?.ctx.InboundHistory?.map((entry) => entry.body)).toEqual([
      "thread note 1",
    ]);

    const beginSecond =
      harness.dispatchCall(1)?.replyOptions?.queuedDeliveryCorrelations?.[0]?.begin;
    const endMatchingThread = beginSecond?.();
    matrixInboundEventDelivery.notify({
      sessionKey: threadSessionKey,
      inboundEventKind: "room_event",
      to: formatMatrixInboundEventDeliveryTarget(ROOM_ID, "$thread-a"),
      accountId: "ops",
    });
    endMatchingThread?.();

    await harness.handler(
      ROOM_ID,
      createThreadEvent({
        eventId: "$t3",
        body: "thread note 3",
        threadRootId: "$thread-a",
        originServerTs: 3000,
      }),
    );
    expect(harness.dispatchCall(2)?.ctx.InboundHistory).toBeUndefined();
  });
});
