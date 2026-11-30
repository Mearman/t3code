// @effect-diagnostics nodeBuiltinImport:off - The channel's WebSocket rides this server's Node sockets.
import type * as NodeHttp from "node:http";
import type * as NodeStream from "node:stream";

import { MESH_CHANNEL_PROTOCOL } from "@t3tools/contracts";
import { createMeshRecordReader, MESH_MAX_RECORD_BYTES } from "@t3tools/shared/mesh/channel";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import type * as HttpServerError from "effect/http/HttpServerError";
import type * as Socket from "effect/socket/Socket";
import { type RawData, WebSocket, WebSocketServer } from "ws";

/** The connection a channel runs on ended, or never opened. */
export class MeshConnectionClosed extends Schema.TaggedError<MeshConnectionClosed>()(
  "MeshConnectionClosed",
  {},
) {}

/** How a channel ended, which the WebSocket transport reports as its close code. */
export type MeshChannelEnd = "closed" | "violation" | "abandoned";

/** Why a channel's connection could not be opened, read or written. */
export type MeshRecordPipeError =
  | MeshConnectionClosed
  | Socket.SocketError
  | HttpServerError.HttpServerError;

/**
 * The connection under one channel, whichever upgrade opened it: whole records in, records out. Message boundaries on the WebSocket mean nothing, so both transports read through one record reader.
 */
export interface MeshRecordPipe {
  /** The next whole record; fails once the connection has ended. */
  readonly nextRecord: Effect.Effect<Uint8Array, MeshRecordPipeError>;
  /** Writes one record, succeeding once it has left this process's buffers. */
  readonly write: (record: Uint8Array) => Effect.Effect<void, MeshRecordPipeError>;
  /** Ends the connection: `abandoned` for a peer that stopped reading, which would never see a close. */
  readonly end: (how: MeshChannelEnd) => void;
}

/** Close codes the responder sends; framing violations (1002) and oversized messages (1009) are `ws`'s. */
const MESH_WEBSOCKET_CLOSE = {
  normal: 1000,
  textMessage: 1003,
  channelViolation: 1008,
} as const;

/** The second subprotocol a page offers to carry an early first message, as `t3-mesh-ticket.<field>`. */
const MESH_WEBSOCKET_TICKET_PREFIX = "t3-mesh-ticket.";
const TICKET = /^[A-Za-z0-9_-]+$/u;

/**
 * What `header` (`Sec-WebSocket-Protocol`) offers when it is exactly `t3-mesh`, optionally with one `t3-mesh-ticket.<ticket>`: the field, if any, which a page cannot send as a header: an early first message, or an earlier build's clear ticket, which the route ignores. Any other set has no offer and is refused. The responder selects only `t3-mesh`, so a ticket is never echoed.
 */
export function meshWebSocketOffer(
  header: string | undefined,
): { readonly ticket: string | undefined } | undefined {
  if (header === undefined) return undefined;
  let mesh = false;
  let ticket: string | undefined;
  for (const offered of header.split(",").map((protocol) => protocol.trim())) {
    if (offered === MESH_CHANNEL_PROTOCOL && !mesh) mesh = true;
    else if (
      offered.startsWith(MESH_WEBSOCKET_TICKET_PREFIX) &&
      ticket === undefined &&
      TICKET.test(offered.slice(MESH_WEBSOCKET_TICKET_PREFIX.length))
    ) {
      ticket = offered.slice(MESH_WEBSOCKET_TICKET_PREFIX.length);
    } else return undefined;
  }
  return mesh ? { ticket } : undefined;
}

// One whole record per message at most, never `permessage-deflate` (ciphertext does not compress), and text delivered unchecked so every text message is refused the same way, with 1003.
const server = new WebSocketServer({
  noServer: true,
  clientTracking: false,
  perMessageDeflate: false,
  maxPayload: MESH_MAX_RECORD_BYTES,
  skipUTF8Validation: true,
  handleProtocols: () => MESH_CHANNEL_PROTOCOL,
});

// Records waiting for the channel past this pause the socket, as the custom upgrade's reader does.
const READ_HIGH_WATER_BYTES = 64 * 1024;
const NO_HEAD = Buffer.alloc(0);

const bytesOf = (data: RawData): Uint8Array =>
  Array.isArray(data)
    ? new Uint8Array(Buffer.concat(data))
    : data instanceof ArrayBuffer
      ? new Uint8Array(data)
      : new Uint8Array(data.buffer, data.byteOffset, data.byteLength);

/**
 * The record pipe over an open WebSocket. Records waiting to be read past the high-water mark pause the socket, and reading them back under it resumes it, so a channel that reads slowly holds a bounded number of inbound bytes.
 */
export const meshWebSocketRecordPipe = (socket: WebSocket): MeshRecordPipe => {
  const split = createMeshRecordReader();
  const ready: Array<Uint8Array> = [];
  let readyBytes = 0;
  let ended = false;
  let wake: (() => void) | undefined;
  const notify = () => {
    const waiting = wake;
    wake = undefined;
    waiting?.();
  };
  socket.on("message", (data, isBinary) => {
    if (socket.readyState !== WebSocket.OPEN) return;
    if (!isBinary) return socket.close(MESH_WEBSOCKET_CLOSE.textMessage, "text message");
    for (const record of split.push(bytesOf(data))) {
      ready.push(record);
      readyBytes += record.length;
    }
    if (readyBytes > READ_HIGH_WATER_BYTES) socket.pause();
    notify();
  });
  socket.on("error", () => {});
  socket.on("close", () => {
    ended = true;
    notify();
  });
  const take = (): Effect.Effect<Uint8Array, MeshConnectionClosed> | undefined => {
    const record = ready.shift();
    if (record !== undefined) {
      readyBytes -= record.length;
      if (socket.isPaused && readyBytes <= READ_HIGH_WATER_BYTES) socket.resume();
      return Effect.succeed(record);
    }
    return ended ? Effect.fail(new MeshConnectionClosed()) : undefined;
  };
  return {
    nextRecord: Effect.callback<Uint8Array, MeshConnectionClosed>((resume) => {
      const attempt = () => {
        const next = take();
        if (next === undefined) wake = attempt;
        else resume(next);
      };
      attempt();
      return Effect.sync(() => {
        wake = undefined;
      });
    }),
    write: (record) =>
      Effect.callback<void, MeshConnectionClosed>((resume) => {
        if (socket.readyState !== WebSocket.OPEN) {
          return resume(Effect.fail(new MeshConnectionClosed()));
        }
        socket.send(record, { binary: true }, (error) =>
          resume(
            error === undefined || error === null
              ? Effect.void
              : Effect.fail(new MeshConnectionClosed()),
          ),
        );
      }),
    end: (how) => {
      if (how === "abandoned") return socket.terminate();
      socket.close(
        how === "violation" ? MESH_WEBSOCKET_CLOSE.channelViolation : MESH_WEBSOCKET_CLOSE.normal,
      );
    },
  };
};

/**
 * Completes the WebSocket handshake on `socket` and gives the channel's record pipe. Bytes a client sent before the 101 are dropped, as no WebSocket client sends any; a handshake `ws` refuses (a bad key or version) closes the socket and fails.
 */
export const acceptMeshWebSocket = (request: NodeHttp.IncomingMessage, socket: NodeStream.Duplex) =>
  Effect.callback<MeshRecordPipe, MeshConnectionClosed>((resume) => {
    if (socket.destroyed) return resume(Effect.fail(new MeshConnectionClosed()));
    const refused = () => resume(Effect.fail(new MeshConnectionClosed()));
    socket.once("close", refused);
    server.handleUpgrade(request, socket, NO_HEAD, (upgraded) => {
      socket.off("close", refused);
      resume(Effect.succeed(meshWebSocketRecordPipe(upgraded)));
    });
  });

/** Settles once `socket` has closed, so nothing answers on it after the WebSocket. */
export const socketClosed = (socket: NodeStream.Duplex) =>
  Effect.callback<void>((resume) => {
    if (socket.destroyed) return resume(Effect.void);
    socket.once("close", () => resume(Effect.void));
  });
