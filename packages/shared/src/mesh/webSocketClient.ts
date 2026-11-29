import * as Schema from "effect/Schema";

import type { ByteStream } from "./byteStream.ts";
import { type HttpHeaders, MeshHttpError } from "./http1.ts";
import { type MeshAbortSignal, upgradeMeshHttp } from "./httpClient.ts";
import {
  checkWebSocketHandshake,
  createWebSocketFrameReader,
  createWebSocketKey,
  encodeWebSocketFrame,
  MeshWebSocketError,
  WEBSOCKET_MASK_BYTES,
  WEBSOCKET_MAX_CLOSE_REASON_BYTES,
  WebSocketCloseCode,
  type WebSocketEvent,
  type WebSocketOpcode,
} from "./webSocket.ts";

export interface MeshWebSocketOptions {
  /** The `http:` or `https:` URL to upgrade: its host goes as `Host`, its path and query as the target. */
  readonly url: string;
  /** A secure random source: it makes the handshake key and every frame's masking key. */
  readonly random: (length: number) => Uint8Array;
  /** End-to-end fields for the upgrade request, such as authorization; never `sec-websocket-*`. */
  readonly headers?: HttpHeaders;
  /** Subprotocols offered, in preference order. */
  readonly protocols?: ReadonlyArray<string>;
  /** Bounds on what the server sends, in place of the reader's default bounds. */
  readonly maxFrameBytes?: number;
  readonly maxMessageBytes?: number;
  /** Messages longer than this go as fragments of at most this many bytes; unset, one frame each. */
  readonly fragmentBytes?: number;
  /** Aborts the opening handshake. */
  readonly signal?: MeshAbortSignal;
}

/** How the connection ended. `clean` is a completed close handshake; 1006 means none came. */
export interface MeshWebSocketClose {
  readonly type: "close";
  readonly code: number;
  readonly reason: string;
  readonly clean: boolean;
}

export type MeshWebSocketEvent =
  | { readonly type: "text"; readonly data: string }
  | { readonly type: "binary"; readonly data: Uint8Array }
  | { readonly type: "pong"; readonly data: Uint8Array }
  | MeshWebSocketClose;

/**
 * An open WebSocket over a byte stream. Reading is pulled: `receive` (or `close`) reads the stream, answering pings as it goes, so a caller that stops receiving stops the server through flow control. A peer that breaks the protocol fails the connection: the matching close code is sent, the stream is reset, and every later `receive` throws that `MeshWebSocketError`.
 */
export interface MeshWebSocket {
  /** The subprotocol the server picked, if any. */
  readonly protocol: string | undefined;
  /** Sends one message: a string as text, bytes as binary. Refused once a close is sent. */
  send(data: string | Uint8Array): Promise<void>;
  ping(data?: Uint8Array): Promise<void>;
  /** The next message or pong, or how the connection closed (repeated once closed). */
  receive(): Promise<MeshWebSocketEvent>;
  /**
   * Starts the closing handshake with `code` (1000, or 3000 to 4999 as the WebSocket API allows) and resolves once the server's close arrives and the stream has ended. Messages still arriving meanwhile are passed over.
   */
  close(code?: number, reason?: string): Promise<MeshWebSocketClose>;
}

const isMeshHttpError = Schema.is(MeshHttpError);
const isMeshWebSocketError = Schema.is(MeshWebSocketError);
const TOKEN = /^[!#$%&'*+\-.^_`|~0-9A-Za-z]+$/u;
const EMPTY = new Uint8Array(0);
const encoder = new TextEncoder();

const invalidInput = (detail: string) =>
  new MeshWebSocketError({ reason: "invalid_input", detail });

function closePayload(code: number, reason: Uint8Array = EMPTY): Uint8Array {
  const out = new Uint8Array(2 + reason.length);
  new DataView(out.buffer).setUint16(0, code);
  out.set(reason, 2);
  return out;
}

/** Opens a WebSocket over `stream` with the RFC 6455 handshake; any failure resets the stream. */
export async function connectMeshWebSocket(
  stream: ByteStream,
  options: MeshWebSocketOptions,
): Promise<MeshWebSocket> {
  const headers = options.headers ?? [];
  const protocols = options.protocols ?? [];
  for (const [name] of headers) {
    if (name.toLowerCase().startsWith("sec-websocket-")) {
      throw invalidInput(`The ${name.toLowerCase()} field is the client's to set.`);
    }
  }
  if (
    protocols.some((protocol) => !TOKEN.test(protocol)) ||
    new Set(protocols).size !== protocols.length
  ) {
    throw invalidInput("Subprotocols are distinct tokens.");
  }
  const fragmentBytes = options.fragmentBytes;
  if (fragmentBytes !== undefined && (!Number.isSafeInteger(fragmentBytes) || fragmentBytes < 1)) {
    throw invalidInput("fragmentBytes is a whole number of at least 1.");
  }
  const key = createWebSocketKey(options.random);
  const upgraded = await upgradeMeshHttp(stream, {
    url: options.url,
    protocol: "websocket",
    headers: [
      ...headers,
      ["sec-websocket-key", key],
      ["sec-websocket-version", "13"],
      ...(protocols.length === 0
        ? []
        : [["sec-websocket-protocol", protocols.join(", ")] as const]),
    ],
    ...(options.signal === undefined ? {} : { signal: options.signal }),
  }).catch((error: unknown) => {
    throw isMeshHttpError(error)
      ? new MeshWebSocketError({
          reason: error.reason === "invalid_input" ? "invalid_input" : "handshake_failed",
          detail: error.message,
        })
      : error;
  });
  if (!upgraded.upgraded) {
    stream.reset();
    throw new MeshWebSocketError({
      reason: "handshake_failed",
      detail: `The server answered ${upgraded.response.status}.`,
    });
  }
  let protocol: string | undefined;
  try {
    protocol = checkWebSocketHandshake(upgraded.head, key, protocols).protocol;
  } catch (error) {
    upgraded.stream.reset();
    throw error;
  }
  return openSocket(upgraded.stream, protocol, options);
}

function openSocket(
  stream: ByteStream,
  protocol: string | undefined,
  options: MeshWebSocketOptions,
): MeshWebSocket {
  const reader = createWebSocketFrameReader({
    role: "client",
    ...(options.maxFrameBytes === undefined ? {} : { maxFrameBytes: options.maxFrameBytes }),
    ...(options.maxMessageBytes === undefined ? {} : { maxMessageBytes: options.maxMessageBytes }),
  });
  const queue: Array<WebSocketEvent> = [];
  let closeSent = false;
  let closed: MeshWebSocketClose | undefined;
  let failure: MeshWebSocketError | undefined;
  // Frames go out whole and in the order they were made, whoever writes them.
  let writes: Promise<void> = Promise.resolve();
  // One pull at a time, so `receive` and `close` never read the stream at once.
  let reading: Promise<unknown> = Promise.resolve();

  const frame = (opcode: WebSocketOpcode, payload: Uint8Array, fin = true) => {
    const mask = options.random(WEBSOCKET_MASK_BYTES);
    if (mask.length !== WEBSOCKET_MASK_BYTES)
      throw invalidInput("The random source gave the wrong length.");
    const bytes = encodeWebSocketFrame({ fin, opcode, payload, mask });
    const written = writes.then(() => stream.write(bytes));
    writes = written.catch(() => {});
    return written.catch((error: unknown) => {
      throw new MeshWebSocketError({ reason: "stream_failed", detail: String(error) });
    });
  };

  const finish = (close: MeshWebSocketClose) => {
    closed = close;
    void writes.then(() => stream.end()).catch(() => {});
    return close;
  };

  const fail = (error: MeshWebSocketError): never => {
    failure = error;
    if (!closeSent && error.closeCode !== undefined) {
      closeSent = true;
      void frame("close", closePayload(error.closeCode)).catch(() => {});
    }
    void writes.then(() => stream.reset());
    throw error;
  };

  const pull = async (): Promise<MeshWebSocketEvent> => {
    while (true) {
      if (failure !== undefined) throw failure;
      if (closed !== undefined) return closed;
      const event = queue.shift();
      if (event === undefined) {
        let chunk: Uint8Array | undefined;
        try {
          chunk = await stream.read();
        } catch {
          return finish({
            type: "close",
            code: WebSocketCloseCode.abnormal,
            reason: "",
            clean: false,
          });
        }
        if (chunk === undefined) {
          return finish({
            type: "close",
            code: WebSocketCloseCode.abnormal,
            reason: "",
            clean: false,
          });
        }
        try {
          queue.push(...reader.push(chunk));
        } catch (error) {
          if (isMeshWebSocketError(error)) fail(error);
          throw error;
        }
        continue;
      }
      switch (event.type) {
        case "ping":
          // A failed pong is the stream failing, which the next read reports.
          if (!closeSent) await frame("pong", event.data).catch(() => {});
          continue;
        case "text":
        case "binary":
        case "pong":
          return event;
        case "close":
          if (!closeSent) {
            closeSent = true;
            await frame("close", event.code === undefined ? EMPTY : closePayload(event.code)).catch(
              () => {},
            );
          }
          return finish({
            type: "close",
            code: event.code ?? WebSocketCloseCode.noStatus,
            reason: event.reason,
            clean: true,
          });
      }
    }
  };

  const next = () => {
    const pulled = reading.then(pull);
    reading = pulled.catch(() => {});
    return pulled;
  };

  const writable = () => {
    if (closeSent || closed !== undefined || failure !== undefined) {
      throw invalidInput("The connection is closing or closed.");
    }
  };

  return {
    protocol,
    async send(data) {
      writable();
      const text = typeof data === "string";
      const payload = text ? encoder.encode(data) : data;
      const size = options.fragmentBytes ?? Math.max(payload.length, 1);
      // Every fragment is queued now, so another message cannot land between them.
      const written: Array<Promise<void>> = [];
      for (let offset = 0; offset === 0 || offset < payload.length; offset += size) {
        written.push(
          frame(
            offset === 0 ? (text ? "text" : "binary") : "continuation",
            payload.subarray(offset, offset + size),
            offset + size >= payload.length,
          ),
        );
      }
      await Promise.all(written);
    },
    async ping(data = EMPTY) {
      writable();
      await frame("ping", data);
    },
    receive: next,
    async close(code = WebSocketCloseCode.normal, reason = "") {
      const reasonBytes = encoder.encode(reason);
      if (code !== WebSocketCloseCode.normal && (code < 3000 || code > 4999)) {
        throw invalidInput("A client closes with 1000 or a code from 3000 to 4999.");
      }
      if (reasonBytes.length > WEBSOCKET_MAX_CLOSE_REASON_BYTES) {
        throw invalidInput("A close reason is at most 123 bytes.");
      }
      if (!closeSent && closed === undefined && failure === undefined) {
        closeSent = true;
        await frame("close", closePayload(code, reasonBytes));
      }
      while (true) {
        const event = await next();
        if (event.type === "close") return event;
      }
    },
  };
}
