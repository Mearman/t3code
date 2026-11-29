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
import { describe, expect, it, vi } from "vite-plus/test";
import { commands } from "vite-plus/test/browser";

import type {
  MeshResponderAddress,
  MeshResponderOptions,
  MeshResponderProbe,
} from "../../test/meshChannelResponder";

declare module "vite-plus/test/browser" {
  interface BrowserCommands {
    /** Defined in vite.config.ts. A Node responder speaking the mesh channel inside a WebSocket. */
    startMeshResponder: (options?: MeshResponderOptions) => Promise<MeshResponderAddress>;
    stopMeshResponder: () => Promise<void>;
    meshResponderCloseCodes: () => Promise<ReadonlyArray<number>>;
    probeMeshResponder: (probe: MeshResponderProbe) => Promise<number>;
  }
}

// A page may close only with 1000 or 3000 to 4999, so the initiator's codes are 4000 plus the standard code for the same reason.
const CLOSE_TEXT_MESSAGE = 4003;
const CLOSE_CHANNEL_VIOLATION = 4008;
const CLOSE_MESSAGE_TOO_BIG = 4009;
// One whole record: its two-byte length and the largest Noise message.
const MAX_MESSAGE_BYTES = 2 + 65_535;

/**
 * Opens a channel with the shared initiator code through the WebSocket API. Writes in one turn go out together, cut one byte in and then at most one record per message, so the responder reads a header split across messages and several records in one message. `failure` rejects with the close code and reason whenever the connection ends, so a broken channel fails at once with its cause rather than as a timeout.
 */
const openChannel = (address: MeshResponderAddress) => {
  const opened = Promise.withResolvers<MeshChannel>();
  const failure = Promise.withResolvers<never>();
  // Both settle once and are awaited only through `race`; an unobserved rejection is not a failure.
  opened.promise.catch(() => {});
  failure.promise.catch(() => {});
  const fail = (error: Error) => {
    opened.reject(error);
    failure.reject(error);
  };
  const socket = new WebSocket(address.url, MESH_CHANNEL_PROTOCOL);
  socket.binaryType = "arraybuffer";
  let queued: Array<Uint8Array> = [];
  const flush = () => {
    const bytes = new Uint8Array(queued.reduce((total, part) => total + part.length, 0));
    let offset = 0;
    for (const part of queued) {
      bytes.set(part, offset);
      offset += part.length;
    }
    queued = [];
    const first = bytes.length > 1 ? 1 : 0;
    if (first > 0) socket.send(bytes.slice(0, first));
    for (let at = first; at < bytes.length; at += MAX_MESSAGE_BYTES) {
      socket.send(bytes.slice(at, at + MAX_MESSAGE_BYTES));
    }
  };
  const send = (bytes: Uint8Array) => {
    if (queued.length === 0) queueMicrotask(flush);
    queued.push(bytes);
  };
  const split = createMeshRecordReader();
  let pongWaiter: ((data: Uint8Array) => void) | undefined;
  let finish: ((second: Uint8Array) => MeshChannel) | undefined;
  let channel: MeshChannel | undefined;
  const refuse = (code: number, reason: string) => {
    socket.close(code, reason);
    fail(new Error(`The initiator closed the connection (${code}: ${reason}).`));
  };
  socket.addEventListener("close", (event) =>
    fail(new Error(`The connection closed (${event.code}: ${event.reason || "no reason"}).`)),
  );
  socket.addEventListener("message", (event) => {
    if (!(event.data instanceof ArrayBuffer)) return refuse(CLOSE_TEXT_MESSAGE, "text message");
    if (event.data.byteLength > MAX_MESSAGE_BYTES) {
      return refuse(CLOSE_MESSAGE_TOO_BIG, "message over one record");
    }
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
        if (!started.ok) return refuse(CLOSE_CHANNEL_VIOLATION, `certificate ${started.reason}`);
        send(started.first);
        finish = (second) =>
          createMeshChannel({
            transport: started.finish(second),
            role: "initiator",
            write: send,
            onPong: (data) => pongWaiter?.(data),
            onClose: (violation) =>
              refuse(CLOSE_CHANNEL_VIOLATION, `channel violation: ${String(violation)}`),
          });
        continue;
      }
      try {
        channel = finish(record);
      } catch (error) {
        return refuse(CLOSE_CHANNEL_VIOLATION, `handshake: ${String(error)}`);
      }
      opened.resolve(channel);
    }
  });
  const within = <A>(work: Promise<A>) => Promise.race([work, failure.promise]);
  return {
    opened: within(opened.promise),
    within,
    pong: () =>
      within(
        new Promise<Uint8Array>((answered) => {
          pongWaiter = answered;
        }),
      ),
    close: () => socket.close(),
  };
};

const concat = (parts: ReadonlyArray<Uint8Array>) => {
  const all = new Uint8Array(parts.reduce((total, part) => total + part.length, 0));
  let offset = 0;
  for (const part of parts) {
    all.set(part, offset);
    offset += part.length;
  }
  return all;
};

describe("the mesh channel inside a browser WebSocket", () => {
  it("completes the NK handshake and carries keepalives and a stream larger than one record", async () => {
    const address = await commands.startMeshResponder();
    const dialled = openChannel(address);
    try {
      const channel = await dialled.opened;

      const ping = new Uint8Array(MESH_KEEPALIVE_PAYLOAD_BYTES).fill(9);
      const answered = dialled.pong();
      channel.ping(ping);
      expect([...(await answered)]).toEqual([...ping]);

      // Several DATA frames, so several records written in one turn, within one window.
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
        end: () => echoed.resolve(concat(received)),
        reset: (code) => echoed.reject(new Error(`The stream was reset (${code}).`)),
        credit: () => {},
      });
      channel.send(streamId, payload);
      channel.end(streamId);
      const answer = await dialled.within(echoed.promise);
      expect(answer.length).toBe(payload.length);
      expect(answer).toEqual(payload.slice().reverse());
      expect(received.length).toBeGreaterThan(1);
    } finally {
      dialled.close();
      await commands.stopMeshResponder();
    }
  });

  it("refuses a text message with its own close code", async () => {
    const address = await commands.startMeshResponder({ textFirst: true });
    const dialled = openChannel(address);
    try {
      await expect(dialled.opened).rejects.toThrow(`(${CLOSE_TEXT_MESSAGE}: text message)`);
      // The close frame reaches the responder after the page's close event, with no event to await.
      await vi.waitFor(async () =>
        expect(await commands.meshResponderCloseCodes()).toEqual([CLOSE_TEXT_MESSAGE]),
      );
    } finally {
      await commands.stopMeshResponder();
    }
  });

  // The fixture must be strict where laxness could only make the tests above pass.
  it.each([
    ["no-subprotocol", 400],
    ["unmasked", 1002],
    ["text-message", 1003],
    ["reserved-bits", 1002],
    ["unknown-opcode", 1002],
    ["fragmented-control", 1002],
    ["long-control", 1002],
    ["orphan-continuation", 1002],
    ["interleaved-message", 1002],
    ["oversized-message", 1009],
  ] as const)("the fixture answers a %s probe with %i", async (probe, code) => {
    await commands.startMeshResponder();
    try {
      expect(await commands.probeMeshResponder(probe)).toBe(code);
    } finally {
      await commands.stopMeshResponder();
    }
  });
});
