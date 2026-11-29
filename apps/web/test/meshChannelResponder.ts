// @effect-diagnostics nodeBuiltinImport:off - A Node responder the browser tests dial.
import * as NodeCrypto from "node:crypto";
import * as NodeHttp from "node:http";
import type * as NodeNet from "node:net";

import { EnvironmentId, MESH_CHANNEL_PROTOCOL, MESH_CHANNEL_ROUTE } from "@t3tools/contracts";
import {
  acceptMeshInitiator,
  createMeshChannel,
  createMeshRecordReader,
  meshCertificateRecord,
  type MeshChannel,
} from "@t3tools/shared/mesh/channel";
import {
  generateMeshIdentityKeyPair,
  signMeshStaticKeyCertificate,
} from "@t3tools/shared/mesh/identity";
import { generateNoiseKeyPair } from "@t3tools/shared/mesh/noise";
import * as Base64Url from "effect/encoding/Base64Url";

/** What a browser test needs to dial the responder: where it is and the identity to pin. */
export interface MeshResponderAddress {
  readonly url: string;
  readonly identityKey: string;
  readonly environmentId: string;
  /** The responder's clock when it signed, so the browser checks expiry without reading its own. */
  readonly nowSeconds: number;
}

const environmentId = EnvironmentId.make("environment-mesh-browser");
const CERTIFICATE_LIFETIME_SECONDS = 600;

let running: { readonly close: () => Promise<void> } | undefined;

// RFC 6455, section 1.3.
const WEBSOCKET_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";
const OPCODE = { continuation: 0, text: 1, binary: 2, close: 8, ping: 9, pong: 10 } as const;

/**
 * The server half of RFC 6455 that the browser's WebSocket needs, and nothing more: no extensions,
 * unmasked server frames, masked client frames. A fixture, so the repository gains no dependency
 * for one test; a failure here garbles bytes and fails the test rather than passing it.
 */
function acceptWebSocket(
  request: NodeHttp.IncomingMessage,
  socket: NodeNet.Socket,
  head: Buffer,
  onMessage: (data: Uint8Array) => void,
) {
  const key = request.headers["sec-websocket-key"];
  const offered = (request.headers["sec-websocket-protocol"] ?? "").split(",").map((p) => p.trim());
  if (typeof key !== "string" || !offered.includes(MESH_CHANNEL_PROTOCOL)) {
    socket.end("HTTP/1.1 400 Bad Request\r\n\r\n");
    return undefined;
  }
  const accept = NodeCrypto.createHash("sha1")
    .update(key + WEBSOCKET_GUID)
    .digest("base64");
  socket.write(
    "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n" +
      `Sec-WebSocket-Accept: ${accept}\r\nSec-WebSocket-Protocol: ${MESH_CHANNEL_PROTOCOL}\r\n\r\n`,
  );
  const frame = (opcode: number, payload: Uint8Array) => {
    const length = payload.length;
    const header =
      length < 126
        ? Buffer.from([0x80 | opcode, length])
        : length < 65_536
          ? Buffer.from([0x80 | opcode, 126, length >> 8, length & 0xff])
          : Buffer.concat([Buffer.from([0x80 | opcode, 127]), bigEndian64(length)]);
    socket.write(Buffer.concat([header, payload]));
  };
  let pending = Buffer.alloc(0);
  let message: Array<Buffer> = [];
  const read = (chunk: Buffer) => {
    pending = Buffer.concat([pending, chunk]);
    while (pending.length >= 2) {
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
      if ((second & 0x80) === 0) return socket.destroy();
      if (pending.length < offset + 4 + length) return;
      const mask = pending.subarray(offset, offset + 4);
      const payload = Buffer.from(pending.subarray(offset + 4, offset + 4 + length));
      for (let index = 0; index < payload.length; index += 1) {
        payload[index] = (payload[index] ?? 0) ^ (mask[index % 4] ?? 0);
      }
      pending = pending.subarray(offset + 4 + length);
      const opcode = first & 0x0f;
      if (opcode === OPCODE.binary || opcode === OPCODE.continuation) {
        message.push(payload);
        if ((first & 0x80) !== 0) {
          onMessage(new Uint8Array(Buffer.concat(message)));
          message = [];
        }
      } else if (opcode === OPCODE.ping) {
        frame(OPCODE.pong, payload);
      } else if (opcode === OPCODE.close) {
        frame(OPCODE.close, new Uint8Array(0));
        return socket.end();
      } else if (opcode === OPCODE.text) {
        // A text message is a violation of the mesh mapping: 1003 is "unsupported data".
        frame(OPCODE.close, Uint8Array.of(0x03, 0xeb));
        return socket.end();
      }
    }
  };
  socket.on("data", read);
  socket.on("error", () => socket.destroy());
  if (head.length > 0) read(head);
  return {
    send: (data: Uint8Array) => frame(OPCODE.binary, data),
    close: () => socket.destroy(),
  };
}

function bigEndian64(value: number) {
  const bytes = Buffer.alloc(8);
  bytes.writeBigUInt64BE(BigInt(value));
  return bytes;
}

/**
 * Serves the mesh channel's records inside a standard WebSocket (subprotocol `t3-mesh`) with the shared responder code, and echoes each `http` stream's bytes back reversed, then ends it. Splits the certificate record across two messages, so a reader that treats one message as one record fails.
 */
export async function startMeshResponder(): Promise<MeshResponderAddress> {
  await stopMeshResponder();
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
    const peer = acceptWebSocket(request, socket, head, (data) => {
      for (const record of split.push(data)) {
        if (channel !== undefined) {
          channel.receive(record);
          continue;
        }
        let accepted: ReturnType<typeof acceptMeshInitiator>;
        try {
          accepted = acceptMeshInitiator({ staticPrivateKey: staticKey.privateKey, first: record });
        } catch {
          // As the real responder does: a first message it cannot answer ends the connection.
          return peer?.close();
        }
        peer?.send(accepted.reply);
        const live: MeshChannel = createMeshChannel({
          transport: accepted.transport,
          role: "responder",
          write: (bytes) => peer?.send(bytes),
          accept: (streamId, kind) => {
            if (kind !== "http") return undefined;
            const received: Array<Uint8Array> = [];
            return {
              data: (bytes) => {
                received.push(bytes);
                live.consume(streamId, bytes.length);
              },
              end: () => {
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
    });
    if (peer === undefined) return;
    const half = Math.floor(certificate.length / 2);
    peer.send(certificate.subarray(0, half));
    peer.send(certificate.subarray(half));
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const address = server.address();
  if (address === null || typeof address === "string") throw new Error("Expected a TCP address.");
  running = {
    close: () =>
      new Promise<void>((resolve) => {
        for (const socket of open) socket.destroy();
        server.close(() => resolve());
      }),
  };
  return {
    url: `ws://127.0.0.1:${address.port}${MESH_CHANNEL_ROUTE}`,
    identityKey: Base64Url.encode(identity.publicKey),
    environmentId,
    nowSeconds,
  };
}

export async function stopMeshResponder(): Promise<void> {
  const current = running;
  running = undefined;
  await current?.close();
}
