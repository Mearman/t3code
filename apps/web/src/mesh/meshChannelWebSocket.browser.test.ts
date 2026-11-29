import { EnvironmentId, MESH_CHANNEL_PROTOCOL } from "@t3tools/contracts";
import {
  createMeshChannel,
  createMeshRecordReader,
  type MeshChannel,
  startMeshInitiator,
} from "@t3tools/shared/mesh/channel";
import { MESH_KEEPALIVE_PAYLOAD_BYTES, MESH_STREAM_WINDOW_BYTES } from "@t3tools/shared/mesh/mux";
import * as Base64Url from "effect/encoding/Base64Url";
import * as Result from "effect/Result";
import { describe, expect, it } from "vite-plus/test";
import { commands } from "vite-plus/test/browser";

import type { MeshResponderAddress } from "../../test/meshChannelResponder";

declare module "vite-plus/test/browser" {
  interface BrowserCommands {
    /** Defined in vite.config.ts. A Node responder speaking the mesh channel inside a WebSocket. */
    startMeshResponder: () => Promise<MeshResponderAddress>;
    stopMeshResponder: () => Promise<void>;
  }
}

// The browser opens a channel with the shared initiator code through the WebSocket API, so the handshake and framing are the same bytes a Node responder reads from the upgrade transport.
const openChannel = (address: MeshResponderAddress) => {
  const { promise, resolve, reject } = Promise.withResolvers<{
    readonly channel: MeshChannel;
    readonly protocol: string;
    readonly pong: () => Promise<Uint8Array>;
  }>();
  const socket = new WebSocket(address.url, MESH_CHANNEL_PROTOCOL);
  socket.binaryType = "arraybuffer";
  // The shared code types records as `Uint8Array<ArrayBufferLike>`, which `send` does not take;
  // the copy goes once a slice types them as ArrayBuffer-backed (#94).
  const send = (bytes: Uint8Array) => socket.send(new Uint8Array(bytes));
  const split = createMeshRecordReader();
  let pongWaiter: ((data: Uint8Array) => void) | undefined;
  let finish: ((second: Uint8Array) => MeshChannel) | undefined;
  let channel: MeshChannel | undefined;
  socket.addEventListener("error", () => reject(new Error("The WebSocket failed.")));
  socket.addEventListener("close", (event) =>
    reject(new Error(`The WebSocket closed before the channel opened (${event.code}).`)),
  );
  socket.addEventListener("message", (event) => {
    if (!(event.data instanceof ArrayBuffer)) return reject(new Error("A text message arrived."));
    for (const record of split.push(new Uint8Array(event.data))) {
      if (channel !== undefined) {
        channel.receive(record);
        continue;
      }
      if (finish === undefined) {
        const started = startMeshInitiator({
          certificateRecord: record,
          identityPublicKey: Result.getOrThrow(Base64Url.decode(address.identityKey)),
          environmentId: EnvironmentId.make(address.environmentId),
          nowSeconds: address.nowSeconds,
        });
        if (!started.ok)
          return reject(new Error(`The certificate was refused (${started.reason}).`));
        send(started.first);
        finish = (second) => {
          return createMeshChannel({
            transport: started.finish(second),
            role: "initiator",
            write: send,
            onPong: (data) => pongWaiter?.(data),
            onClose: (violation) => reject(violation),
          });
        };
        continue;
      }
      channel = finish(record);
      resolve({
        channel,
        protocol: socket.protocol,
        pong: () =>
          new Promise<Uint8Array>((answered) => {
            pongWaiter = answered;
          }),
      });
    }
  });
  return { opened: promise, close: () => socket.close() };
};

describe("the mesh channel inside a browser WebSocket", () => {
  it("completes the NK handshake and carries keepalives and a stream larger than one record", async () => {
    const address = await commands.startMeshResponder();
    const dialled = openChannel(address);
    try {
      const { channel, protocol, pong } = await dialled.opened;
      expect(protocol).toBe(MESH_CHANNEL_PROTOCOL);

      const ping = new Uint8Array(MESH_KEEPALIVE_PAYLOAD_BYTES).fill(9);
      const answered = pong();
      channel.ping(ping);
      expect([...(await answered)]).toEqual([...ping]);

      // Several DATA frames, so several records and several WebSocket messages, within one window.
      const payload = Uint8Array.from(
        { length: MESH_STREAM_WINDOW_BYTES - 1024 },
        (_, index) => (index * 31) % 251,
      );
      const echoed = Promise.withResolvers<Uint8Array>();
      const received: Array<Uint8Array> = [];
      const streamId = channel.open("http", new Uint8Array(0), {
        data: (bytes) => {
          received.push(bytes);
          channel.consume(streamId, bytes.length);
        },
        end: () => {
          const all = new Uint8Array(received.reduce((total, part) => total + part.length, 0));
          let offset = 0;
          for (const part of received) {
            all.set(part, offset);
            offset += part.length;
          }
          echoed.resolve(all);
        },
        reset: (code) => echoed.reject(new Error(`The stream was reset (${code}).`)),
        credit: () => {},
      });
      channel.send(streamId, payload);
      channel.end(streamId);
      const answer = await echoed.promise;
      expect(answer.length).toBe(payload.length);
      expect(answer).toEqual(payload.slice().reverse());
      expect(received.length).toBeGreaterThan(1);
    } finally {
      dialled.close();
      await commands.stopMeshResponder();
    }
  });
});
