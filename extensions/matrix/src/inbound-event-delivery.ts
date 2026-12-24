import { createInboundEventDeliveryCorrelation } from "openclaw/plugin-sdk/inbound-event-delivery";
import type { ReplyPayload } from "openclaw/plugin-sdk/reply-payload";
import {
  asOptionalRecord,
  normalizeOptionalString,
} from "openclaw/plugin-sdk/string-coerce-runtime";
import { normalizeMatrixResolvableTarget } from "./matrix/target-ids.js";

const MATRIX_INBOUND_EVENT_DELIVERY_KEY = "__openclawInboundEventDelivery";
const MATRIX_DELIVERY_TARGET_THREAD_SEPARATOR = "\0";

type ParsedMatrixDeliveryTarget = {
  roomId: string;
  threadId?: string;
};

function parseMatrixDeliveryTarget(raw: string): ParsedMatrixDeliveryTarget {
  const separatorIndex = raw.indexOf(MATRIX_DELIVERY_TARGET_THREAD_SEPARATOR);
  if (separatorIndex < 0) {
    return { roomId: normalizeMatrixResolvableTarget(raw) };
  }
  const roomPart = raw.slice(0, separatorIndex);
  const threadPart = raw.slice(separatorIndex + 1).trim();
  return {
    roomId: normalizeMatrixResolvableTarget(roomPart),
    ...(threadPart ? { threadId: threadPart } : {}),
  };
}

export function formatMatrixInboundEventDeliveryTarget(
  roomId: string,
  threadId?: string | null,
): string {
  const normalizedRoomId = normalizeMatrixResolvableTarget(roomId);
  const normalizedThreadId = threadId?.trim();
  return normalizedThreadId
    ? `${normalizedRoomId}${MATRIX_DELIVERY_TARGET_THREAD_SEPARATOR}${normalizedThreadId}`
    : normalizedRoomId;
}

export const matrixInboundEventDelivery = createInboundEventDeliveryCorrelation({
  targetsMatch: (expected, actual) => {
    const want = parseMatrixDeliveryTarget(expected);
    const got = parseMatrixDeliveryTarget(actual);
    return Boolean(want.roomId) && want.roomId === got.roomId && want.threadId === got.threadId;
  },
});

export function withMatrixInboundEventDeliveryMetadata(
  payload: ReplyPayload,
  params: {
    sessionKey?: string | null;
    inboundEventKind?: string;
  },
): ReplyPayload {
  const sessionKey = params.sessionKey?.trim();
  if (!sessionKey || params.inboundEventKind !== "room_event") {
    return payload;
  }
  const channelData = asOptionalRecord(payload.channelData) ?? {};
  const matrixData = asOptionalRecord(channelData.matrix) ?? {};
  return {
    ...payload,
    channelData: {
      ...channelData,
      matrix: {
        ...matrixData,
        [MATRIX_INBOUND_EVENT_DELIVERY_KEY]: {
          sessionKey,
          inboundEventKind: params.inboundEventKind,
        },
      },
    },
  };
}

export function notifyMatrixInboundEventOutboundPayloadSuccess(params: {
  payload: ReplyPayload;
  to: string;
  threadId?: string | null;
  accountId?: string | null;
}): void {
  const channelData = asOptionalRecord(params.payload.channelData);
  const matrixData = asOptionalRecord(channelData?.matrix);
  const metadata = asOptionalRecord(matrixData?.[MATRIX_INBOUND_EVENT_DELIVERY_KEY]);
  if (!metadata) {
    return;
  }
  matrixInboundEventDelivery.notify({
    sessionKey: normalizeOptionalString(metadata.sessionKey),
    inboundEventKind: normalizeOptionalString(metadata.inboundEventKind),
    to: formatMatrixInboundEventDeliveryTarget(params.to, params.threadId),
    accountId: params.accountId,
  });
}
