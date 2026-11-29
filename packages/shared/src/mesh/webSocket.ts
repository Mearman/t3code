import { sha1 } from "@noble/hashes/legacy";
import * as Base64 from "effect/encoding/Base64";
import * as Schema from "effect/Schema";

import { httpHeaderValues, type HttpResponseHead } from "./http1.ts";

// RFC 6455 framing and the opening handshake's checks, for a client over a `ByteStream`. No extension is ever offered, so every RSV bit must be clear and nothing is compressed.

/** A control frame's payload bound (RFC 6455 section 5.5). */
export const WEBSOCKET_MAX_CONTROL_PAYLOAD_BYTES = 125;
/** A close reason's bound: a control payload less its two-byte code. */
export const WEBSOCKET_MAX_CLOSE_REASON_BYTES = WEBSOCKET_MAX_CONTROL_PAYLOAD_BYTES - 2;
/** The frame bound a reader applies unless the caller sets its own. */
const WEBSOCKET_DEFAULT_MAX_FRAME_BYTES = 64 * 1024 * 1024;
/** The bound on one message across its fragments, unless the caller sets its own. */
const WEBSOCKET_DEFAULT_MAX_MESSAGE_BYTES = 64 * 1024 * 1024;
/** The masking key's length (RFC 6455 section 5.3). */
export const WEBSOCKET_MASK_BYTES = 4;
/** The nonce in `Sec-WebSocket-Key` (RFC 6455 section 4.1). */
const WEBSOCKET_KEY_BYTES = 16;
const ACCEPT_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";

/** Close codes (RFC 6455 section 7.4.1) this client sends or reports. */
export const WebSocketCloseCode = {
  normal: 1000,
  protocolError: 1002,
  /** Reported, never sent: the close had no status code. */
  noStatus: 1005,
  /** Reported, never sent: the stream ended without a close. */
  abnormal: 1006,
  invalidPayload: 1007,
  messageTooBig: 1009,
} as const;

const MeshWebSocketErrorReason = Schema.Literals([
  /** The server's answer to the upgrade was not a valid WebSocket handshake. */
  "handshake_failed",
  /** The peer broke RFC 6455 framing; the connection fails with 1002. */
  "protocol_error",
  /** A text message or close reason was not UTF-8; the connection fails with 1007. */
  "invalid_payload",
  /** A frame or message exceeded its bound; the connection fails with 1009. */
  "message_too_big",
  /** A local call was refused; nothing was sent. */
  "invalid_input",
  /** The stream under the connection was reset or failed. */
  "stream_failed",
]);
export type MeshWebSocketErrorReason = typeof MeshWebSocketErrorReason.Type;

/** A WebSocket handshake, frame or call failed; `closeCode` is what the connection fails with. */
export class MeshWebSocketError extends Schema.TaggedError<MeshWebSocketError>()(
  "MeshWebSocketError",
  {
    reason: MeshWebSocketErrorReason,
    detail: Schema.String,
    closeCode: Schema.optional(Schema.Number),
  },
) {
  override get message(): string {
    return `${this.detail} (${this.reason})`;
  }
}

const protocolError = (detail: string) =>
  new MeshWebSocketError({
    reason: "protocol_error",
    detail,
    closeCode: WebSocketCloseCode.protocolError,
  });
const invalidPayload = (detail: string) =>
  new MeshWebSocketError({
    reason: "invalid_payload",
    detail,
    closeCode: WebSocketCloseCode.invalidPayload,
  });
const tooBig = (detail: string) =>
  new MeshWebSocketError({
    reason: "message_too_big",
    detail,
    closeCode: WebSocketCloseCode.messageTooBig,
  });
const invalidInput = (detail: string) =>
  new MeshWebSocketError({ reason: "invalid_input", detail });
const handshakeFailed = (detail: string) =>
  new MeshWebSocketError({ reason: "handshake_failed", detail });

export type WebSocketOpcode = "continuation" | "text" | "binary" | "close" | "ping" | "pong";
const OPCODES: Record<WebSocketOpcode, number> = {
  continuation: 0,
  text: 1,
  binary: 2,
  close: 8,
  ping: 9,
  pong: 10,
};
const isControl = (opcode: number) => opcode >= 8;

/**
 * One frame. A client masks every frame with a fresh `mask` from a secure random source (RFC 6455 section 5.3); only a server leaves `mask` out. Lengths use the shortest form.
 */
export function encodeWebSocketFrame(frame: {
  readonly fin: boolean;
  readonly opcode: WebSocketOpcode;
  readonly payload: Uint8Array;
  readonly mask?: Uint8Array;
}): Uint8Array {
  const { payload, mask } = frame;
  const opcode = OPCODES[frame.opcode];
  if (mask !== undefined && mask.length !== WEBSOCKET_MASK_BYTES) {
    throw invalidInput("A masking key is four bytes.");
  }
  if (isControl(opcode) && (!frame.fin || payload.length > WEBSOCKET_MAX_CONTROL_PAYLOAD_BYTES)) {
    throw invalidInput("A control frame is unfragmented and carries at most 125 bytes.");
  }
  const lengthBytes = payload.length < 126 ? 0 : payload.length < 65536 ? 2 : 8;
  const headerBytes = 2 + lengthBytes + (mask === undefined ? 0 : WEBSOCKET_MASK_BYTES);
  const out = new Uint8Array(headerBytes + payload.length);
  const view = new DataView(out.buffer);
  out[0] = (frame.fin ? 0x80 : 0) | opcode;
  const maskBit = mask === undefined ? 0 : 0x80;
  if (lengthBytes === 0) {
    out[1] = maskBit | payload.length;
  } else if (lengthBytes === 2) {
    out[1] = maskBit | 126;
    view.setUint16(2, payload.length);
  } else {
    out[1] = maskBit | 127;
    view.setBigUint64(2, BigInt(payload.length));
  }
  if (mask === undefined) {
    out.set(payload, headerBytes);
    return out;
  }
  out.set(mask, 2 + lengthBytes);
  for (let index = 0; index < payload.length; index += 1) {
    out[headerBytes + index] = (payload[index] ?? 0) ^ (mask[index % WEBSOCKET_MASK_BYTES] ?? 0);
  }
  return out;
}

export type WebSocketEvent =
  | { readonly type: "text"; readonly data: string }
  | { readonly type: "binary"; readonly data: Uint8Array }
  | { readonly type: "ping"; readonly data: Uint8Array }
  | { readonly type: "pong"; readonly data: Uint8Array }
  /** `code` is undefined for a close that carried no status. */
  | { readonly type: "close"; readonly code: number | undefined; readonly reason: string };

/** Whether a peer may send `code` in a close frame: 1000 to 1014 less the reserved ones, and 3000 to 4999. */
function isWebSocketCloseCode(code: number): boolean {
  return (
    (code >= 1000 && code <= 1014 && code !== 1004 && code !== 1005 && code !== 1006) ||
    (code >= 3000 && code <= 4999)
  );
}

const utf8 = new TextDecoder("utf-8", { fatal: true });
function decodeUtf8(bytes: Uint8Array, what: string): string {
  try {
    return utf8.decode(bytes);
  } catch {
    throw invalidPayload(`The ${what} is not UTF-8.`);
  }
}

/**
 * Reads frames from bytes in any split, reassembling fragmented messages and passing control frames through as they come. `role` is the reader's side: a client refuses masked frames and a server unmasked ones. A frame over `maxFrameBytes` is refused from its header, before its payload is held. Throws `MeshWebSocketError` with the close code the connection fails with; once it has thrown or read a close, the reader takes nothing more.
 */
export function createWebSocketFrameReader(options: {
  readonly role: "client" | "server";
  readonly maxFrameBytes?: number;
  readonly maxMessageBytes?: number;
}) {
  const maxFrameBytes = options.maxFrameBytes ?? WEBSOCKET_DEFAULT_MAX_FRAME_BYTES;
  const maxMessageBytes = options.maxMessageBytes ?? WEBSOCKET_DEFAULT_MAX_MESSAGE_BYTES;
  const expectMasked = options.role === "server";
  // At most 2 + 8 + 4 bytes of header.
  const header = new Uint8Array(14);
  let headerFilled = 0;
  let frame:
    | {
        readonly fin: boolean;
        readonly opcode: number;
        readonly mask: Uint8Array | undefined;
        readonly payload: Uint8Array;
        filled: number;
      }
    | undefined;
  let message:
    | { readonly opcode: number; readonly parts: Array<Uint8Array>; bytes: number }
    | undefined;
  let over = false;

  /** The header's length once `headerFilled` bytes say enough to know it, else undefined. */
  const headerLength = () => {
    if (headerFilled < 2) return undefined;
    const lengthCode = (header[1] ?? 0) & 0x7f;
    const lengthBytes = lengthCode === 126 ? 2 : lengthCode === 127 ? 8 : 0;
    const masked = ((header[1] ?? 0) & 0x80) !== 0;
    return 2 + lengthBytes + (masked ? WEBSOCKET_MASK_BYTES : 0);
  };

  const startFrame = () => {
    const first = header[0] ?? 0;
    const second = header[1] ?? 0;
    const view = new DataView(header.buffer);
    const fin = (first & 0x80) !== 0;
    if ((first & 0x70) !== 0)
      throw protocolError("A reserved bit is set, and no extension was agreed.");
    const opcode = first & 0x0f;
    if (!Object.values(OPCODES).includes(opcode))
      throw protocolError(`Opcode ${opcode} is reserved.`);
    const masked = (second & 0x80) !== 0;
    if (masked !== expectMasked) {
      throw protocolError(
        expectMasked ? "A client frame is unmasked." : "A server frame is masked.",
      );
    }
    const lengthCode = second & 0x7f;
    let length = lengthCode;
    if (lengthCode === 126) {
      length = view.getUint16(2);
      if (length < 126) throw protocolError("A 16-bit length is not the shortest form.");
    } else if (lengthCode === 127) {
      const wide = view.getBigUint64(2);
      if (wide >> 63n !== 0n) throw protocolError("A 64-bit length has its top bit set.");
      if (wide < 65536n) throw protocolError("A 64-bit length is not the shortest form.");
      if (wide > BigInt(maxFrameBytes)) throw tooBig("A frame exceeds the frame bound.");
      length = Number(wide);
    }
    if (isControl(opcode)) {
      if (!fin) throw protocolError("A control frame is fragmented.");
      if (length > WEBSOCKET_MAX_CONTROL_PAYLOAD_BYTES) {
        throw protocolError("A control frame carries more than 125 bytes.");
      }
    } else if (opcode === OPCODES.continuation) {
      if (message === undefined) throw protocolError("A continuation has no message to continue.");
    } else if (message !== undefined) {
      throw protocolError("A new message began inside a fragmented one.");
    }
    if (length > maxFrameBytes) throw tooBig("A frame exceeds the frame bound.");
    if (!isControl(opcode) && (message?.bytes ?? 0) + length > maxMessageBytes) {
      throw tooBig("A message exceeds the message bound.");
    }
    const maskAt = 2 + (lengthCode === 126 ? 2 : lengthCode === 127 ? 8 : 0);
    frame = {
      fin,
      opcode,
      mask: masked ? header.slice(maskAt, maskAt + WEBSOCKET_MASK_BYTES) : undefined,
      payload: new Uint8Array(length),
      filled: 0,
    };
    headerFilled = 0;
  };

  const finishFrame = (events: Array<WebSocketEvent>) => {
    const current = frame;
    if (current === undefined) return;
    frame = undefined;
    const { payload, mask } = current;
    if (mask !== undefined) {
      for (let index = 0; index < payload.length; index += 1) {
        payload[index] = (payload[index] ?? 0) ^ (mask[index % WEBSOCKET_MASK_BYTES] ?? 0);
      }
    }
    switch (current.opcode) {
      case OPCODES.ping:
        return events.push({ type: "ping", data: payload });
      case OPCODES.pong:
        return events.push({ type: "pong", data: payload });
      case OPCODES.close: {
        if (payload.length === 1)
          throw protocolError("A close payload of one byte has half a code.");
        over = true;
        if (payload.length === 0)
          return events.push({ type: "close", code: undefined, reason: "" });
        const code = new DataView(payload.buffer).getUint16(0);
        if (!isWebSocketCloseCode(code)) throw protocolError(`Close code ${code} may not be sent.`);
        return events.push({
          type: "close",
          code,
          reason: decodeUtf8(payload.subarray(2), "close reason"),
        });
      }
    }
    const whole = message ?? { opcode: current.opcode, parts: [], bytes: 0 };
    whole.parts.push(payload);
    whole.bytes += payload.length;
    if (!current.fin) {
      message = whole;
      return;
    }
    message = undefined;
    const data = new Uint8Array(whole.bytes);
    let offset = 0;
    for (const part of whole.parts) {
      data.set(part, offset);
      offset += part.length;
    }
    events.push(
      whole.opcode === OPCODES.text
        ? { type: "text", data: decodeUtf8(data, "text message") }
        : { type: "binary", data },
    );
  };

  const step = (chunk: Uint8Array): Array<WebSocketEvent> => {
    const events: Array<WebSocketEvent> = [];
    let offset = 0;
    while (offset < chunk.length) {
      // A close ends the connection's frames; whatever follows it is never read.
      if (over) break;
      if (frame === undefined) {
        header[headerFilled] = chunk[offset] ?? 0;
        headerFilled += 1;
        offset += 1;
        const length = headerLength();
        if (length === undefined || headerFilled < length) continue;
        startFrame();
      } else {
        const take = Math.min(frame.payload.length - frame.filled, chunk.length - offset);
        frame.payload.set(chunk.subarray(offset, offset + take), frame.filled);
        frame.filled += take;
        offset += take;
      }
      if (frame !== undefined && frame.filled === frame.payload.length) finishFrame(events);
    }
    return events;
  };

  return {
    push(chunk: Uint8Array): ReadonlyArray<WebSocketEvent> {
      if (over) return [];
      try {
        return step(chunk);
      } catch (error) {
        over = true;
        throw error;
      }
    },
  };
}

/** `Sec-WebSocket-Accept` for `key` (RFC 6455 section 4.2.2). */
export function webSocketAccept(key: string): string {
  return Base64.encode(sha1(new TextEncoder().encode(`${key}${ACCEPT_GUID}`)));
}

/** A fresh `Sec-WebSocket-Key` from `random`, which must be a secure source. */
export function createWebSocketKey(random: (length: number) => Uint8Array): string {
  const nonce = random(WEBSOCKET_KEY_BYTES);
  if (nonce.length !== WEBSOCKET_KEY_BYTES)
    throw invalidInput("The random source gave the wrong length.");
  return Base64.encode(nonce);
}

const tokens = (values: ReadonlyArray<string>) =>
  values.flatMap((value) => value.split(",")).map((token) => token.trim().toLowerCase());

/**
 * Checks the server's answer to an opening handshake (RFC 6455 section 4.1): a 101 that upgrades to websocket, accepts `key`, agrees no extension, and picks at most one protocol of `offered`.
 */
export function checkWebSocketHandshake(
  head: HttpResponseHead,
  key: string,
  offered: ReadonlyArray<string>,
): { readonly protocol: string | undefined } {
  const { headers } = head;
  if (head.status !== 101) throw handshakeFailed(`The server answered ${head.status}.`);
  if (!tokens(httpHeaderValues(headers, "upgrade")).includes("websocket")) {
    throw handshakeFailed("The server did not upgrade to websocket.");
  }
  if (!tokens(httpHeaderValues(headers, "connection")).includes("upgrade")) {
    throw handshakeFailed("The server's connection field has no upgrade.");
  }
  const accepts = httpHeaderValues(headers, "sec-websocket-accept");
  if (accepts.length !== 1 || accepts[0] !== webSocketAccept(key)) {
    throw handshakeFailed("The server did not accept this handshake's key.");
  }
  if (httpHeaderValues(headers, "sec-websocket-extensions").length > 0) {
    throw handshakeFailed("The server agreed an extension nobody offered.");
  }
  const protocols = httpHeaderValues(headers, "sec-websocket-protocol");
  if (protocols.length === 0) return { protocol: undefined };
  const picked = protocols.length === 1 ? protocols[0] : undefined;
  if (picked === undefined || !offered.includes(picked)) {
    throw handshakeFailed("The server picked a protocol that was not offered.");
  }
  return { protocol: picked };
}
