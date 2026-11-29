// @effect-diagnostics nodeBuiltinImport:off - A raw WebSocket client writes frames to the route itself.
import * as NodeCrypto from "node:crypto";
import * as NodeNet from "node:net";
import * as NodeTimers from "node:timers";

import { MESH_MAX_RECORD_BYTES } from "@t3tools/shared/mesh/channel";

import { ANSWER_WITHIN_MS } from "./MeshChannel.testkit.ts";

// RFC 6455, section 1.3.
const WEBSOCKET_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";
export const OPCODE = { continuation: 0, text: 1, binary: 2, close: 8, ping: 9, pong: 10 } as const;

const webSocketAcceptKey = (key: string) =>
  NodeCrypto.createHash("sha1")
    .update(key + WEBSOCKET_GUID)
    .digest("base64");

const frameHeader = (first: number, length: number, masked: boolean) => {
  const mask = masked ? 0x80 : 0;
  if (length < 126) return Buffer.from([first, mask | length]);
  if (length < 65_536) return Buffer.from([first, mask | 126, length >> 8, length & 0xff]);
  const header = Buffer.alloc(10);
  header[0] = first;
  header[1] = mask | 127;
  header.writeBigUInt64BE(BigInt(length), 2);
  return header;
};

/** One client frame: `first` is the FIN, RSV and opcode byte; masked as RFC 6455 requires unless told not to. */
export function clientFrame(first: number, payload: Uint8Array, masked = true) {
  if (!masked) return Buffer.concat([frameHeader(first, payload.length, false), payload]);
  const mask = NodeCrypto.randomBytes(4);
  const body = Buffer.from(payload);
  for (let index = 0; index < body.length; index += 1) {
    body[index] = (body[index] ?? 0) ^ (mask[index % 4] ?? 0);
  }
  return Buffer.concat([frameHeader(first, body.length, true), mask, body]);
}

/** A whole binary message in one frame. */
export const binaryMessage = (payload: Uint8Array) => clientFrame(0x80 | OPCODE.binary, payload);

/** A close frame carrying `code`. */
export const closeFrame = (code: number) => {
  const body = Buffer.alloc(2);
  body.writeUInt16BE(code);
  return clientFrame(0x80 | OPCODE.close, body);
};

export interface ServerFrame {
  readonly fin: boolean;
  readonly opcode: number;
  readonly payload: Buffer;
}

/** Splits the server's bytes into frames; a server's frames are never masked. */
export function createServerFrameReader() {
  let pending = Buffer.alloc(0);
  return {
    push(chunk: Uint8Array): Array<ServerFrame> {
      pending = Buffer.concat([pending, chunk]);
      const frames: Array<ServerFrame> = [];
      while (pending.length >= 2) {
        const first = pending[0] ?? 0;
        const short = (pending[1] ?? 0) & 0x7f;
        const offset = short === 126 ? 4 : short === 127 ? 10 : 2;
        if (pending.length < offset) break;
        const length =
          short === 126
            ? pending.readUInt16BE(2)
            : short === 127
              ? Number(pending.readBigUInt64BE(2))
              : short;
        if (pending.length < offset + length) break;
        frames.push({
          fin: (first & 0x80) !== 0,
          opcode: first & 0x0f,
          payload: Buffer.from(pending.subarray(offset, offset + length)),
        });
        pending = pending.subarray(offset + length);
      }
      return frames;
    },
  };
}

/**
 * Cuts one turn's records into messages, as the browser proof's initiator does: odd-indexed records (and a lone record) have their length header split across two messages, the rest go whole, starting a new message when one would pass a whole record, so the responder reads headers split and whole and several records in one message.
 */
export function meshMessageCuts(records: ReadonlyArray<Uint8Array>): Array<Uint8Array> {
  const messages: Array<Uint8Array> = [];
  let current: Array<Uint8Array> = [];
  let currentBytes = 0;
  const flush = () => {
    if (currentBytes === 0) return;
    messages.push(Buffer.concat(current));
    current = [];
    currentBytes = 0;
  };
  const append = (part: Uint8Array) => {
    if (currentBytes + part.length > MESH_MAX_RECORD_BYTES) flush();
    current.push(part);
    currentBytes += part.length;
  };
  records.forEach((record, index) => {
    if ((index % 2 === 1 || records.length === 1) && record.length > 1) {
      append(record.subarray(0, 1));
      flush();
      append(record.subarray(1));
    } else {
      append(record);
    }
  });
  flush();
  return messages;
}

/** The request head of a WebSocket handshake to the channel route. */
export const webSocketHandshake = (options: {
  readonly path: string;
  readonly host: string;
  readonly key: string;
  /** `Sec-WebSocket-Protocol`, or none at all. */
  readonly protocols: string | undefined;
  readonly headers: string;
}) =>
  `GET ${options.path} HTTP/1.1\r\nHost: ${options.host}\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n` +
  `Sec-WebSocket-Version: 13\r\nSec-WebSocket-Key: ${options.key}\r\n` +
  (options.protocols === undefined ? "" : `Sec-WebSocket-Protocol: ${options.protocols}\r\n`) +
  `${options.headers}\r\n`;

export interface WebSocketProbe {
  /** The status the route answered the handshake with. */
  readonly status: number;
  readonly head: string;
  /** The code of the close frame the route sent after the 101, or nothing if it sent none. */
  readonly closeCode: number | undefined;
}

/**
 * Upgrades a raw TCP connection to the channel route, writes `frames` after the 101 (frames no browser sends among them), and resolves with how the route answered: its status, and the close code it then sent.
 */
export const probeWebSocket = (
  url: string,
  options: {
    readonly path: string;
    readonly protocols?: string | undefined;
    readonly headers?: string;
    readonly host?: string;
    readonly frames?: ReadonlyArray<Uint8Array>;
  },
) =>
  new Promise<WebSocketProbe>((resolve, reject) => {
    const target = new URL(url);
    const socket = NodeNet.connect(Number(target.port), target.hostname);
    const key = NodeCrypto.randomBytes(16).toString("base64");
    let received = Buffer.alloc(0);
    let head: string | undefined;
    let status = 0;
    const frames = createServerFrameReader();
    const settle = (closeCode: number | undefined) => {
      socket.destroy();
      resolve({ status, head: head ?? "", closeCode });
    };
    socket.on("error", reject);
    socket.on("close", () => settle(undefined));
    socket.on("data", (chunk: Buffer) => {
      let rest: Uint8Array = chunk;
      if (head === undefined) {
        received = Buffer.concat([received, chunk]);
        const end = received.indexOf("\r\n\r\n");
        if (end < 0) return;
        head = received.subarray(0, end).toString();
        status = Number(head.split(" ")[1]);
        if (status !== 101) return settle(undefined);
        if (!head.includes(webSocketAcceptKey(key))) return reject(new Error("A bad accept key."));
        // With nothing to write, the head is the whole answer: never wait for a close that may not come.
        if (options.frames === undefined || options.frames.length === 0) return settle(undefined);
        rest = received.subarray(end + 4);
        for (const frame of options.frames ?? []) socket.write(frame);
        // A responder that never closes after the frames answers with no code.
        // @effect-diagnostics-next-line globalTimers:off - real time while the test clock is held.
        NodeTimers.setTimeout(() => settle(undefined), ANSWER_WITHIN_MS).unref();
      }
      for (const frame of frames.push(rest)) {
        if (frame.opcode === OPCODE.close) {
          return settle(frame.payload.length >= 2 ? frame.payload.readUInt16BE(0) : undefined);
        }
      }
    });
    socket.write(
      webSocketHandshake({
        path: options.path,
        host: options.host ?? "x",
        key,
        protocols: "protocols" in options ? options.protocols : "t3-mesh",
        headers: options.headers ?? "",
      }),
    );
  });
