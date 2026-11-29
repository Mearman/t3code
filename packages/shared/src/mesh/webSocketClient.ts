import * as Schema from "effect/Schema";

import type { ByteStream } from "./byteStream.ts";
import { type HttpHeaders, MeshHttpError, type MeshHttpErrorReason } from "./http1.ts";
import { type MeshAbortSignal, upgradeMeshHttp } from "./httpClient.ts";
import {
  checkWebSocketHandshake,
  createWebSocketFrameReader,
  createWebSocketKey,
  encodeWebSocketFrame,
  MeshWebSocketError,
  type MeshWebSocketErrorReason,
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
  /** Bounds on what the server sends, in place of the reader's default bounds; whole numbers of bytes. */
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
   * Starts the closing handshake with `code` (1000, or 3000 to 4999 as the WebSocket API allows) and resolves when the server's close arrives (`clean`) or the stream ends without one (1006). Messages still arriving meanwhile are passed over. A server that is alive but never answers is bounded only by `signal`, so a caller always passes one that its platform clock aborts after a close-handshake deadline (the client runtime does): aborting resets the stream with `cancel` and resolves `{ code: 1006, clean: false }`. No shared module holds a timer; without a signal, `close` waits until the server answers or the stream ends.
   */
  close(
    code?: number,
    reason?: string,
    options?: { readonly signal?: MeshAbortSignal },
  ): Promise<MeshWebSocketClose>;
}

const isMeshHttpError = Schema.is(MeshHttpError);

/**
 * Why the HTTP upgrade failed, kept as the cause it was: a stream that went away (refused, reset, a channel closing, an end before any answer) is `stream_failed`, which a caller retries, and only an answer that is not a valid handshake is `handshake_failed`: a status other than 101 (its status and headers then in the error's `answer`, to tell a refused credential, a fault or a busy machine apart) or a 101 that fails the handshake's checks, which says the peer cannot speak WebSocket. An upgrade carries no body, so `body_failed` never arises from one.
 */
const UPGRADE_FAILURE: Record<MeshHttpErrorReason, MeshWebSocketErrorReason> = {
  invalid_input: "invalid_input",
  aborted: "aborted",
  stream_failed: "stream_failed",
  truncated: "stream_failed",
  body_failed: "invalid_input",
  malformed: "handshake_failed",
  too_large: "handshake_failed",
};
const isMeshWebSocketError = Schema.is(MeshWebSocketError);
const TOKEN = /^[!#$%&'*+\-.^_`|~0-9A-Za-z]+$/u;
const EMPTY = new Uint8Array(0);
const encoder = new TextEncoder();

const invalidInput = (detail: string) =>
  new MeshWebSocketError({ reason: "invalid_input", detail });

/** The reader bounds the caller set, and only those. */
function bounds(options: MeshWebSocketOptions) {
  return {
    ...(options.maxFrameBytes === undefined ? {} : { maxFrameBytes: options.maxFrameBytes }),
    ...(options.maxMessageBytes === undefined ? {} : { maxMessageBytes: options.maxMessageBytes }),
  };
}

function closePayload(code: number, reason: Uint8Array = EMPTY): Uint8Array {
  const out = new Uint8Array(2 + reason.length);
  new DataView(out.buffer).setUint16(0, code);
  out.set(reason, 2);
  return out;
}

/**
 * Opens a WebSocket over `stream` with the RFC 6455 handshake. A refusal of the caller's own options (`invalid_input`) comes before anything is sent and leaves the stream the caller's, as `sendMeshHttpRequest` does; every other failure resets it. A failure says why: `handshake_failed` only when the server answered with something other than a valid WebSocket handshake (with the status and headers in `answer` when it answered with a final status other than 101), `stream_failed` when the stream went away first, and `aborted` when the caller's signal ended it.
 */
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
  // The reader checks its bounds when it is made, so making one here refuses bad ones up front.
  createWebSocketFrameReader({ role: "client", ...bounds(options) });
  let key: string;
  try {
    key = createWebSocketKey(options.random);
  } catch (error) {
    throw isMeshWebSocketError(error)
      ? error
      : new MeshWebSocketError({ reason: "random_failed", detail: String(error) });
  }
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
    if (!isMeshHttpError(error)) throw error;
    // The parser carries a final head it read before refusing that response's framing or body; any status but 101 is still a refusal with a known answer.
    const answer =
      error.head !== undefined && error.head.status !== 101
        ? { status: error.head.status, headers: error.head.headers }
        : undefined;
    throw new MeshWebSocketError({
      reason: UPGRADE_FAILURE[error.reason],
      detail: error.message,
      ...(answer === undefined ? {} : { answer }),
    });
  });
  if (!upgraded.upgraded) {
    // Cancelling the refusal resets the stream and takes the abort listener off the signal.
    upgraded.response.cancel();
    throw new MeshWebSocketError({
      reason: "handshake_failed",
      detail: `The server answered ${upgraded.response.status}.`,
      answer: { status: upgraded.response.status, headers: upgraded.response.headers },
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
  const reader = createWebSocketFrameReader({ role: "client", ...bounds(options) });
  const queue: Array<WebSocketEvent> = [];
  let closeSent = false;
  let closed: MeshWebSocketClose | undefined;
  let failure: MeshWebSocketError | undefined;
  // Frames go out whole and in the order they were made, whoever writes them.
  let writes: Promise<void> = Promise.resolve();
  // One pull at a time, so `receive` and `close` never read the stream at once.
  let reading: Promise<unknown> = Promise.resolve();

  /** A fresh mask per frame; a source that throws or gives the wrong length is `random_failed`. */
  const drawMask = (): Uint8Array => {
    let mask: Uint8Array;
    try {
      mask = options.random(WEBSOCKET_MASK_BYTES);
    } catch (error) {
      throw new MeshWebSocketError({ reason: "random_failed", detail: String(error) });
    }
    if (mask.length !== WEBSOCKET_MASK_BYTES) {
      throw new MeshWebSocketError({
        reason: "random_failed",
        detail: "The random source gave the wrong length.",
      });
    }
    return mask;
  };

  /** Queues frames already built, in order and whole, whoever writes them. */
  const enqueue = (frames: ReadonlyArray<Uint8Array>) => {
    const written = writes.then(async () => {
      for (const bytes of frames) await stream.write(bytes);
    });
    writes = written.catch(() => {});
    return written.catch((error: unknown) => {
      throw new MeshWebSocketError({ reason: "stream_failed", detail: String(error) });
    });
  };

  /** Masks every frame first, so a failing source leaves nothing of them on the wire. */
  const frames = (
    parts: ReadonlyArray<{
      readonly opcode: WebSocketOpcode;
      readonly payload: Uint8Array;
      readonly fin: boolean;
    }>,
  ) => {
    const masked = parts.map((part) => ({ ...part, mask: drawMask() }));
    return enqueue(masked.map(encodeWebSocketFrame));
  };

  const finish = (close: MeshWebSocketClose) => {
    closed = close;
    void writes.then(() => stream.end()).catch(() => {});
    return close;
  };

  /**
   * Fails the connection and resets the stream now. The close frame with its code is handed to the stream first, behind any frame already there, never behind frames still queued here: a server withholding credit cannot hold the reset back.
   */
  const fail = (error: MeshWebSocketError): never => {
    failure = error;
    if (!closeSent && error.closeCode !== undefined) {
      closeSent = true;
      try {
        const payload = closePayload(error.closeCode);
        void stream
          .write(encodeWebSocketFrame({ fin: true, opcode: "close", payload, mask: drawMask() }))
          .catch(() => {});
      } catch {
        // No mask for the close frame: the reset alone ends the connection.
      }
    }
    stream.reset();
    throw error;
  };

  /** Runs a send of the caller's; a random source failing there fails the connection. */
  const sending = async (run: () => Promise<void>): Promise<void> => {
    try {
      await run();
    } catch (error) {
      if (isMeshWebSocketError(error) && error.reason === "random_failed") fail(error);
      throw error;
    }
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
          // The reader throws only `MeshWebSocketError`; anything else is a bug, and surfaces as one.
          if (!isMeshWebSocketError(error)) throw error;
          fail(error);
        }
        continue;
      }
      switch (event.type) {
        case "ping":
          if (closeSent) continue;
          try {
            // A failed write is the stream failing, which the next read reports.
            await frames([{ opcode: "pong", payload: event.data, fin: true }]).catch(() => {});
          } catch (error) {
            if (isMeshWebSocketError(error)) fail(error);
            throw error;
          }
          continue;
        case "text":
        case "binary":
        case "pong":
          return event;
        case "close":
          if (!closeSent) {
            closeSent = true;
            try {
              await frames([
                {
                  opcode: "close",
                  payload: event.code === undefined ? EMPTY : closePayload(event.code),
                  fin: true,
                },
              ]).catch(() => {});
            } catch {
              // No mask for the echo: the server's close stands, and the stream ends below.
            }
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
    send(data) {
      return sending(async () => {
        writable();
        const text = typeof data === "string";
        const payload = text ? encoder.encode(data) : data;
        const size = options.fragmentBytes ?? Math.max(payload.length, 1);
        const parts: Array<{ opcode: WebSocketOpcode; payload: Uint8Array; fin: boolean }> = [];
        for (let offset = 0; offset === 0 || offset < payload.length; offset += size) {
          parts.push({
            opcode: offset === 0 ? (text ? "text" : "binary") : "continuation",
            payload: payload.subarray(offset, offset + size),
            fin: offset + size >= payload.length,
          });
        }
        // Every fragment is queued at once, so another message cannot land between them.
        await frames(parts);
      });
    },
    ping(data = EMPTY) {
      return sending(async () => {
        writable();
        await frames([{ opcode: "ping", payload: data, fin: true }]);
      });
    },
    receive: next,
    async close(code = WebSocketCloseCode.normal, reason = "", closeOptions = {}) {
      const reasonBytes = encoder.encode(reason);
      if (code !== WebSocketCloseCode.normal && (code < 3000 || code > 4999)) {
        throw invalidInput("A client closes with 1000 or a code from 3000 to 4999.");
      }
      if (reasonBytes.length > WEBSOCKET_MAX_CLOSE_REASON_BYTES) {
        throw invalidInput("A close reason is at most 123 bytes.");
      }
      const { signal } = closeOptions;
      let abandon: () => void = () => {};
      const abandoned = new Promise<MeshWebSocketClose>((resolve) => {
        abandon = () => {
          if (closed !== undefined) return resolve(closed);
          stream.reset();
          resolve(
            finish({ type: "close", code: WebSocketCloseCode.abnormal, reason: "", clean: false }),
          );
        };
      });
      // Listening before the close frame is written, so an abort at any point after the call counts.
      if (signal?.aborted === true) abandon();
      signal?.addEventListener("abort", abandon);
      try {
        if (!closeSent && closed === undefined && failure === undefined) {
          const sent = sending(() =>
            frames([{ opcode: "close", payload: closePayload(code, reasonBytes), fin: true }]),
          );
          // Set before the write settles, so no message is sent after the close.
          closeSent = true;
          // An abort while the frame waits for credit ends the close there.
          const gaveUp = await Promise.race([sent.then(() => undefined), abandoned]);
          if (gaveUp !== undefined) return gaveUp;
        }
        const answered = (async () => {
          while (true) {
            const event = await next();
            if (event.type === "close") return event;
          }
        })();
        return await Promise.race([answered, abandoned]);
      } finally {
        signal?.removeEventListener("abort", abandon);
      }
    },
  };
}
