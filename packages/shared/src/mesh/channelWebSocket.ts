import * as Schema from "effect/Schema";

import { NOISE_MAX_MESSAGE_BYTES } from "./noise.ts";
import type { MeshRecordTransport } from "./transport.ts";

/** One whole record, the most a channel message may carry: a length header and a Noise message. */
export const MESH_WEBSOCKET_MAX_MESSAGE_BYTES = 2 + NOISE_MAX_MESSAGE_BYTES;

/**
 * The codes the initiator closes a channel WebSocket with. A page may close only with 1000 or 3000 to 4999, so the responder's 1003, 1009 and 1008 become 4003, 4009 and 4008 here; RFC 6455 framing failures belong to the WebSocket below, never to this layer.
 */
export const MeshWebSocketCloseCode = {
  normal: 1000,
  textMessage: 4003,
  messageTooLarge: 4009,
  violation: 4008,
} as const;

const MeshWebSocketTransportReason = Schema.Literals([
  "text_message",
  "message_too_large",
  "reset",
  "closed",
]);

/** The WebSocket under a channel was closed by this layer, or ended. */
export class MeshWebSocketTransportError extends Schema.TaggedError<MeshWebSocketTransportError>()(
  "MeshWebSocketTransportError",
  { reason: MeshWebSocketTransportReason, detail: Schema.String },
) {}

// An ordinary browser page (one not cross-origin isolated) and Hermes have no SharedArrayBuffer global, so naming it unguarded throws.
const isSharedArrayBuffer = (data: unknown): data is SharedArrayBuffer =>
  typeof SharedArrayBuffer !== "undefined" && data instanceof SharedArrayBuffer;

/** What the transport needs of a WebSocket; the DOM's and React Native's both have it. */
export interface MeshWebSocketPort {
  /** Set to `"arraybuffer"` by the transport: a Blob, the browser default, can be read only asynchronously, out of order with later messages. */
  binaryType: "blob" | "arraybuffer";
  send(data: Uint8Array<ArrayBuffer>): void;
  close(code: number, reason: string): void;
}

/**
 * The channel's records over a WebSocket opened with the `t3-mesh` subprotocol; the transport sets its `binaryType` to `"arraybuffer"`. The platform layer forwards the socket's message events to `message` and its close or error to `closed`. The bytes of the binary messages, concatenated, are the records, whatever the cuts. Data in any buffer form (an ArrayBuffer, a SharedArrayBuffer or a view of either) is read; a text message, or data in any other form such as a Blob, closes with 4003, a message over one whole record with 4009, and a channel violation with 4008.
 */
export function meshWebSocketTransport(socket: MeshWebSocketPort): {
  readonly transport: MeshRecordTransport;
  readonly message: (data: unknown) => void;
  readonly closed: () => void;
} {
  socket.binaryType = "arraybuffer";
  const received: Array<Uint8Array> = [];
  let ended = false;
  let failure: MeshWebSocketTransportError | undefined;
  let reader:
    | {
        readonly resolve: (bytes: Uint8Array | undefined) => void;
        readonly reject: (error: MeshWebSocketTransportError) => void;
      }
    | undefined;

  const deliver = () => {
    if (reader === undefined) return;
    const pending = reader;
    if (failure !== undefined) {
      reader = undefined;
      return pending.reject(failure);
    }
    const chunk = received.shift();
    if (chunk !== undefined || ended) {
      reader = undefined;
      pending.resolve(chunk);
    }
  };

  const close = (code: number, reason: MeshWebSocketTransportError["reason"], detail: string) => {
    if (failure !== undefined || ended) return;
    failure = new MeshWebSocketTransportError({ reason, detail });
    received.length = 0;
    socket.close(code, detail);
    deliver();
  };

  const transport: MeshRecordTransport = {
    read() {
      if (failure !== undefined) return Promise.reject(failure);
      return new Promise((resolve, reject) => {
        reader = { resolve, reject };
        deliver();
      });
    },
    write(data) {
      if (failure !== undefined) return Promise.reject(failure);
      if (ended) {
        return Promise.reject(
          new MeshWebSocketTransportError({ reason: "closed", detail: "The WebSocket closed." }),
        );
      }
      socket.send(data);
      return Promise.resolve();
    },
    reset(reason) {
      if (reason === "violation") {
        return close(MeshWebSocketCloseCode.violation, "reset", "channel violation");
      }
      close(MeshWebSocketCloseCode.normal, "reset", "");
    },
  };

  return {
    transport,
    message(data) {
      if (failure !== undefined || ended) return;
      const bytes =
        data instanceof ArrayBuffer || isSharedArrayBuffer(data)
          ? new Uint8Array(data)
          : ArrayBuffer.isView(data)
            ? new Uint8Array(data.buffer, data.byteOffset, data.byteLength)
            : undefined;
      if (bytes === undefined) {
        return close(
          MeshWebSocketCloseCode.textMessage,
          "text_message",
          "binary messages as buffers only",
        );
      }
      if (bytes.length > MESH_WEBSOCKET_MAX_MESSAGE_BYTES) {
        return close(
          MeshWebSocketCloseCode.messageTooLarge,
          "message_too_large",
          "a message holds at most one record",
        );
      }
      received.push(bytes);
      deliver();
    },
    closed() {
      ended = true;
      deliver();
    },
  };
}
