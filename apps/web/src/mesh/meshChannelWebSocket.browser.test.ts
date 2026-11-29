import { EnvironmentId, MESH_CHANNEL_PROTOCOL } from "@t3tools/contracts";
import {
  createMeshChannel,
  createMeshRecordReader,
  MESH_FEATURE_KEEPALIVE,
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
import { MESH_MAX_MESSAGE_BYTES, meshMessageCuts } from "../../test/meshMessageCuts";

declare module "vite-plus/test/browser" {
  interface BrowserCommands {
    /** Defined in vite.config.ts. A Node responder speaking the mesh channel inside a WebSocket. */
    startMeshResponder: (options?: MeshResponderOptions) => Promise<MeshResponderAddress>;
    stopMeshResponder: (id: string) => Promise<void>;
    meshResponderCloseCodes: (id: string) => Promise<ReadonlyArray<number>>;
    probeMeshResponder: (id: string, probe: MeshResponderProbe) => Promise<number>;
  }
}

// A page may close only with 1000 or 3000 to 4999, so the initiator's codes are 4000 plus the standard code for the same reason.
const CLOSE_TEXT_MESSAGE = 4003;
const CLOSE_CHANNEL_VIOLATION = 4008;
const CLOSE_MESSAGE_TOO_BIG = 4009;

/**
 * Opens a channel with the shared initiator code through the WebSocket API. Writes in one turn go out together, cut as `meshMessageCuts` describes, so the responder reads split headers of small and large records and several records in one message. `failure` rejects with the close code and reason whenever the connection ends, so a refused channel fails with its cause; a reader that waits for bytes that never come closes nothing and fails as the test timeout.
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
    const records = queued;
    queued = [];
    for (const message of meshMessageCuts(records)) socket.send(message);
  };
  const send = (bytes: Uint8Array) => {
    if (queued.length === 0) queueMicrotask(flush);
    queued.push(bytes);
  };
  const split = createMeshRecordReader();
  // The channel answers a keepalive's PONG itself; `receive` labels the record that carried it.
  let keepaliveWaiter: (() => void) | undefined;
  let features: number | undefined;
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
    if (event.data.byteLength > MESH_MAX_MESSAGE_BYTES) {
      return refuse(CLOSE_MESSAGE_TOO_BIG, "message over one record");
    }
    for (const record of split.push(new Uint8Array(event.data))) {
      if (channel !== undefined) {
        if (channel.receive(record) === "keepalive") keepaliveWaiter?.();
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
        finish = (second) => {
          const handshake = started.finish(second);
          features = handshake.features;
          return createMeshChannel({
            transport: handshake.transport,
            features: handshake.features,
            role: "initiator",
            write: send,
            onClose: (violation) =>
              refuse(CLOSE_CHANNEL_VIOLATION, `channel violation: ${String(violation)}`),
          });
        };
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
    features: () => features,
    keepaliveAnswered: () =>
      within(
        new Promise<void>((answered) => {
          keepaliveWaiter = answered;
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
  it("completes the NK handshake, agrees keepalives and carries them and a stream larger than one record", async () => {
    const address = await commands.startMeshResponder();
    const dialled = openChannel(address);
    try {
      const channel = await dialled.opened;

      // The responder offered keepalives in its encrypted reply, so the initiator may ping.
      expect(dialled.features()).toBe(MESH_FEATURE_KEEPALIVE);
      const answered = dialled.keepaliveAnswered();
      channel.ping(new Uint8Array(MESH_KEEPALIVE_PAYLOAD_BYTES).fill(9));
      await answered;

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
      await commands.stopMeshResponder(address.id);
    }
  });

  it.each([
    [{ textFirst: true }, CLOSE_TEXT_MESSAGE, "text message"],
    [{ oversizedFirst: true }, CLOSE_MESSAGE_TOO_BIG, "message over one record"],
  ] as const)("refuses %o with its own close code", async (options, code, reason) => {
    const address = await commands.startMeshResponder(options);
    const dialled = openChannel(address);
    try {
      await expect(dialled.opened).rejects.toThrow(`(${code}: ${reason})`);
      // The close frame reaches the responder after the page's close event, with no event to await.
      await vi.waitFor(async () =>
        expect(await commands.meshResponderCloseCodes(address.id)).toEqual([code]),
      );
    } finally {
      await commands.stopMeshResponder(address.id);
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
    const { id } = await commands.startMeshResponder();
    try {
      expect(await commands.probeMeshResponder(id, probe)).toBe(code);
    } finally {
      await commands.stopMeshResponder(id);
    }
  });
});
