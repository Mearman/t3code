// @effect-diagnostics nodeBuiltinImport:off - A Node responder the browser tests dial.
import * as NodeCrypto from "node:crypto";
import * as NodeHttp from "node:http";
import * as NodeNet from "node:net";

import { EnvironmentId, MESH_CHANNEL_PROTOCOL, MESH_CHANNEL_ROUTE } from "@t3tools/contracts";
import {
  acceptMeshInitiator,
  createMeshChannel,
  createMeshRecordReader,
  MESH_SUPPORTED_FEATURES,
  meshCertificateRecord,
  type MeshChannel,
} from "@t3tools/shared/mesh/channel";
import {
  generateMeshIdentityKeyPair,
  signMeshStaticKeyCertificate,
} from "@t3tools/shared/mesh/identity";
import { generateNoiseKeyPair } from "@t3tools/shared/mesh/noise";
import * as Base64Url from "effect/encoding/Base64Url";

import { MESH_MAX_MESSAGE_BYTES, meshMessageCuts } from "./meshMessageCuts.ts";

/** What a browser test needs to dial the responder: where it is and the identity to pin. */
export interface MeshResponderAddress {
  /** Names this responder in the other commands, so one test never stops another's. */
  readonly id: string;
  readonly url: string;
  readonly identityKey: string;
  readonly environmentId: string;
  /** The responder's clock when it signed, so the browser checks expiry without reading its own. */
  readonly nowSeconds: number;
}

export interface MeshResponderOptions {
  /** Sends a text message in place of the certificate, which the initiator must refuse. */
  readonly textFirst?: boolean;
  /** Sends a binary message one byte over one whole record first, which the initiator must refuse. */
  readonly oversizedFirst?: boolean;
  /** Answers each `http` stream's request, once its head has arrived, with a 200 whose body names the request's target and host, then ends it. */
  readonly http?: boolean;
}

/** A frame the tests' page never sends, written by a raw client to check the responder refuses it. */
export type MeshResponderProbe =
  | "no-subprotocol"
  | "unmasked"
  | "text-message"
  | "reserved-bits"
  | "unknown-opcode"
  | "fragmented-control"
  | "long-control"
  | "orphan-continuation"
  | "interleaved-message"
  | "oversized-message";

const environmentId = EnvironmentId.make("environment-mesh-browser");
const CERTIFICATE_LIFETIME_SECONDS = 600;

interface Running {
  readonly close: () => Promise<void>;
  readonly port: number;
  readonly closeCodes: number[];
}
const running = new Map<string, Running>();
const runningResponder = (id: string) => {
  const responder = running.get(id);
  if (responder === undefined) throw new Error(`No responder ${id} is running.`);
  return responder;
};

// RFC 6455, section 1.3.
const WEBSOCKET_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";
const OPCODE = { continuation: 0, text: 1, binary: 2, close: 8, ping: 9, pong: 10 } as const;
const CLOSE = { protocol: 1002, unsupported: 1003, tooBig: 1009 } as const;

const acceptKey = (key: string) =>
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

/**
 * The server half of RFC 6455 for one subprotocol and no extensions, strict where a lax reader could only let the test pass: reserved bits, unknown opcodes, unmasked or fragmented or long control frames, a continuation with no message, a new message mid-fragmentation and a message over one record each close with 1002 or 1009, and a text message with 1003.
 */
function acceptWebSocket(
  request: NodeHttp.IncomingMessage,
  socket: NodeNet.Socket,
  head: Buffer,
  handlers: {
    readonly message: (data: Uint8Array) => void;
    readonly closed: (code: number) => void;
  },
) {
  const key = request.headers["sec-websocket-key"];
  const offered = (request.headers["sec-websocket-protocol"] ?? "")
    .split(",")
    .map((protocol) => protocol.trim());
  if (typeof key !== "string" || !offered.includes(MESH_CHANNEL_PROTOCOL)) {
    socket.end("HTTP/1.1 400 Bad Request\r\n\r\n");
    return undefined;
  }
  socket.write(
    "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n" +
      `Sec-WebSocket-Accept: ${acceptKey(key)}\r\nSec-WebSocket-Protocol: ${MESH_CHANNEL_PROTOCOL}\r\n\r\n`,
  );
  let ended = false;
  const frame = (opcode: number, payload: Uint8Array) => {
    if (!ended)
      socket.write(Buffer.concat([frameHeader(0x80 | opcode, payload.length, false), payload]));
  };
  const close = (code: number) => {
    const body = Buffer.alloc(2);
    body.writeUInt16BE(code);
    frame(OPCODE.close, body);
    ended = true;
    socket.end();
  };
  let pending = Buffer.alloc(0);
  let message: Array<Buffer> | undefined;
  let messageBytes = 0;
  const read = (chunk: Buffer) => {
    pending = Buffer.concat([pending, chunk]);
    while (!ended && pending.length >= 2) {
      const first = pending[0] ?? 0;
      const second = pending[1] ?? 0;
      let offset = 2;
      let length = second & 0x7f;
      if (length === 126) {
        if (pending.length < 4) return;
        length = pending.readUInt16BE(2);
        offset = 4;
      } else if (length === 127) {
        if (pending.length < 10) return;
        length = Number(pending.readBigUInt64BE(2));
        offset = 10;
      }
      const fin = (first & 0x80) !== 0;
      const opcode = first & 0x0f;
      const control = opcode >= OPCODE.close;
      if ((first & 0x70) !== 0 || (second & 0x80) === 0) return close(CLOSE.protocol);
      if (![0, 1, 2, 8, 9, 10].includes(opcode)) return close(CLOSE.protocol);
      if (control && (!fin || length > 125)) return close(CLOSE.protocol);
      if (opcode === OPCODE.text) return close(CLOSE.unsupported);
      if (opcode === OPCODE.continuation && message === undefined) return close(CLOSE.protocol);
      if (opcode === OPCODE.binary && message !== undefined) return close(CLOSE.protocol);
      if (!control && messageBytes + length > MESH_MAX_MESSAGE_BYTES) return close(CLOSE.tooBig);
      if (pending.length < offset + 4 + length) return;
      const mask = pending.subarray(offset, offset + 4);
      const payload = Buffer.from(pending.subarray(offset + 4, offset + 4 + length));
      for (let index = 0; index < payload.length; index += 1) {
        payload[index] = (payload[index] ?? 0) ^ (mask[index % 4] ?? 0);
      }
      pending = pending.subarray(offset + 4 + length);
      if (opcode === OPCODE.ping) {
        frame(OPCODE.pong, payload);
      } else if (opcode === OPCODE.close) {
        handlers.closed(payload.length >= 2 ? payload.readUInt16BE(0) : 1005);
        frame(OPCODE.close, payload.subarray(0, 2));
        ended = true;
        return socket.end();
      } else if (opcode !== OPCODE.pong) {
        message = [...(message ?? []), payload];
        messageBytes += payload.length;
        if (fin) {
          const whole = new Uint8Array(Buffer.concat(message));
          message = undefined;
          messageBytes = 0;
          handlers.message(whole);
        }
      }
    }
  };
  socket.on("data", read);
  socket.on("error", () => socket.destroy());
  if (head.length > 0) read(head);
  // Writes in one turn go out together, cut as `meshMessageCuts` describes.
  let queued: Array<Uint8Array> = [];
  const flush = () => {
    const records = queued;
    queued = [];
    for (const message of meshMessageCuts(records)) frame(OPCODE.binary, message);
  };
  return {
    send(data: Uint8Array) {
      if (queued.length === 0) queueMicrotask(flush);
      queued.push(data);
    },
    sendText: (text: string) => frame(OPCODE.text, Buffer.from(text)),
    sendRaw: (data: Uint8Array) => frame(OPCODE.binary, data),
    close: () => close(1008),
  };
}

/**
 * Serves the mesh channel's records inside a standard WebSocket (subprotocol `t3-mesh`) with the shared responder code, and echoes each `http` stream's bytes back reversed, then ends it; with `http`, answers each stream's request instead.
 */
export async function startMeshResponder(
  options: MeshResponderOptions = {},
): Promise<MeshResponderAddress> {
  const identity = generateMeshIdentityKeyPair();
  const staticKey = generateNoiseKeyPair();
  const nowSeconds = Math.floor(Date.now() / 1000);
  const certificate = meshCertificateRecord(
    signMeshStaticKeyCertificate({
      identityPrivateKey: identity.privateKey,
      environmentId,
      staticPublicKey: staticKey.publicKey,
      notAfter: nowSeconds + CERTIFICATE_LIFETIME_SECONDS,
    }),
  );
  const closeCodes: number[] = [];
  const server = NodeHttp.createServer((_request, response) => {
    response.writeHead(404).end();
  });
  const open = new Set<NodeNet.Socket>();
  server.on("upgrade", (request, socket: NodeNet.Socket, head: Buffer) => {
    if (request.url !== MESH_CHANNEL_ROUTE || request.headers.upgrade !== "websocket") {
      return socket.end("HTTP/1.1 404 Not Found\r\n\r\n");
    }
    open.add(socket);
    socket.on("close", () => open.delete(socket));
    const split = createMeshRecordReader();
    let channel: MeshChannel | undefined;
    const peer = acceptWebSocket(request, socket, head, {
      closed: (code) => closeCodes.push(code),
      message: (data) => {
        for (const record of split.push(data)) {
          if (channel !== undefined) {
            channel.receive(record);
            continue;
          }
          let accepted: ReturnType<typeof acceptMeshInitiator>;
          try {
            accepted = acceptMeshInitiator({
              staticKey,
              first: record,
              features: MESH_SUPPORTED_FEATURES,
            });
          } catch {
            // As the real responder does: a first message it cannot answer ends the connection.
            return peer?.close();
          }
          peer?.send(accepted.reply);
          const live: MeshChannel = createMeshChannel({
            transport: accepted.transport,
            features: accepted.features,
            role: "responder",
            write: (bytes) => peer?.send(bytes),
            accept: (streamId, kind) => {
              if (kind !== "http") return undefined;
              const received: Array<Uint8Array> = [];
              let answered = false;
              return {
                data: (bytes) => {
                  received.push(bytes);
                  live.consume(streamId, bytes.length);
                  const head = Buffer.concat(received).toString("latin1");
                  if (options.http !== true || answered || !head.includes("\r\n\r\n")) return;
                  answered = true;
                  const target = /^[A-Z]+ (\S+) HTTP\/1\.1\r\n/u.exec(head)?.[1];
                  const host = /^host: ([^\r]*)\r$/imu.exec(head)?.[1];
                  if (target === undefined || host === undefined) {
                    throw new Error(`Not an HTTP/1.1 request head: ${JSON.stringify(head)}`);
                  }
                  const body = Buffer.from(`${target} ${host}`);
                  live.send(
                    streamId,
                    Buffer.concat([
                      Buffer.from(`HTTP/1.1 200 OK\r\ncontent-length: ${body.length}\r\n\r\n`),
                      body,
                    ]),
                  );
                  live.end(streamId);
                },
                end: () => {
                  if (options.http === true) return;
                  live.send(streamId, Buffer.concat(received).reverse());
                  live.end(streamId);
                },
                reset: () => {},
                credit: () => {},
              };
            },
            onClose: () => peer?.close(),
          });
          channel = live;
        }
      },
    });
    if (peer === undefined) return;
    if (options.textFirst === true) peer.sendText("hello");
    else if (options.oversizedFirst === true)
      peer.sendRaw(new Uint8Array(MESH_MAX_MESSAGE_BYTES + 1));
    else peer.send(certificate);
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const address = server.address();
  if (address === null || typeof address === "string") throw new Error("Expected a TCP address.");
  const id = NodeCrypto.randomUUID();
  running.set(id, {
    port: address.port,
    closeCodes,
    close: () =>
      new Promise<void>((resolve) => {
        for (const socket of open) socket.destroy();
        server.close(() => resolve());
      }),
  });
  return {
    id,
    url: `ws://127.0.0.1:${address.port}${MESH_CHANNEL_ROUTE}`,
    identityKey: Base64Url.encode(identity.publicKey),
    environmentId,
    nowSeconds,
  };
}

/** Close codes the running responder received from its clients, in order. */
export function meshResponderCloseCodes(id: string): ReadonlyArray<number> {
  return [...runningResponder(id).closeCodes];
}

const probeFrames: Record<Exclude<MeshResponderProbe, "no-subprotocol">, () => Buffer> = {
  unmasked: () => Buffer.concat([frameHeader(0x82, 1, false), Buffer.of(0)]),
  "text-message": () => masked(0x81, Buffer.from("hello")),
  "reserved-bits": () => masked(0xc2, Buffer.of(0)),
  "unknown-opcode": () => masked(0x83, Buffer.of(0)),
  "fragmented-control": () => masked(0x09, Buffer.of(0)),
  "long-control": () => masked(0x89, Buffer.alloc(126)),
  "orphan-continuation": () => masked(0x80, Buffer.of(0)),
  "interleaved-message": () =>
    Buffer.concat([masked(0x02, Buffer.of(0)), masked(0x82, Buffer.of(0))]),
  "oversized-message": () => masked(0x82, Buffer.alloc(MESH_MAX_MESSAGE_BYTES + 1)),
};

function masked(first: number, payload: Buffer) {
  const mask = NodeCrypto.randomBytes(4);
  const body = Buffer.from(payload);
  for (let index = 0; index < body.length; index += 1) {
    body[index] = (body[index] ?? 0) ^ (mask[index % 4] ?? 0);
  }
  return Buffer.concat([frameHeader(first, body.length, true), mask, body]);
}

/**
 * Upgrades a raw TCP connection to the running responder, writes one frame a browser never sends, and resolves with the close code the responder answers with, or 0 if it closes without one.
 */
export function probeMeshResponder(id: string, probe: MeshResponderProbe): Promise<number> {
  const { port } = runningResponder(id);
  return new Promise((resolve, reject) => {
    const socket = NodeNet.connect(port, "127.0.0.1");
    const key = NodeCrypto.randomBytes(16).toString("base64");
    let received = Buffer.alloc(0);
    let upgraded = false;
    socket.on("error", reject);
    socket.on("close", () => resolve(0));
    socket.on("data", (chunk) => {
      received = Buffer.concat([received, chunk]);
      if (!upgraded) {
        const end = received.indexOf("\r\n\r\n");
        if (end < 0) return;
        const status = Number(received.subarray(0, end).toString().split(" ")[1]);
        if (probe === "no-subprotocol") {
          socket.destroy();
          return resolve(status);
        }
        if (!received.subarray(0, end).toString().includes(acceptKey(key))) {
          return reject(new Error("The responder did not upgrade."));
        }
        upgraded = true;
        received = received.subarray(end + 4);
        socket.write(probeFrames[probe]());
      }
      // Skip the binary certificate frames to the close frame.
      while (received.length >= 2) {
        const length = (received[1] ?? 0) & 0x7f;
        const offset = length === 126 ? 4 : length === 127 ? 10 : 2;
        const size =
          length === 126
            ? received.readUInt16BE(2)
            : length === 127
              ? Number(received.readBigUInt64BE(2))
              : length;
        if (received.length < offset + size) return;
        if (((received[0] ?? 0) & 0x0f) === OPCODE.close) {
          socket.destroy();
          return resolve(size >= 2 ? received.readUInt16BE(offset) : 0);
        }
        received = received.subarray(offset + size);
      }
    });
    socket.write(
      `GET ${MESH_CHANNEL_ROUTE} HTTP/1.1\r\nHost: 127.0.0.1:${port}\r\nUpgrade: websocket\r\n` +
        `Connection: Upgrade\r\nSec-WebSocket-Key: ${key}\r\nSec-WebSocket-Version: 13\r\n` +
        (probe === "no-subprotocol" ? "" : `Sec-WebSocket-Protocol: ${MESH_CHANNEL_PROTOCOL}\r\n`) +
        "\r\n",
    );
  });
}

export async function stopMeshResponder(id: string): Promise<void> {
  const current = running.get(id);
  running.delete(id);
  await current?.close();
}
