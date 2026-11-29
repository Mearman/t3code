import { EnvironmentId, MESH_CHANNEL_PROTOCOL } from "@t3tools/contracts";
import { createMeshRecordReader, type MeshChannel } from "@t3tools/shared/mesh/channel";
import {
  MeshWebSocketCloseCode,
  meshWebSocketTransport,
} from "@t3tools/shared/mesh/channelWebSocket";
import { nobleMeshCrypto } from "@t3tools/shared/mesh/crypto";
import { openMeshInitiator } from "@t3tools/shared/mesh/initiator";
import {
  MESH_KEEPALIVE_INTERVAL_MS,
  MESH_KEEPALIVE_MAX_MISSES,
} from "@t3tools/shared/mesh/keepalive";
import { MESH_STREAM_WINDOW_BYTES } from "@t3tools/shared/mesh/mux";
import * as Base64Url from "effect/encoding/Base64Url";
import * as Result from "effect/Result";
import { describe, expect, it, vi } from "vite-plus/test";
import { commands } from "vite-plus/test/browser";
import { routeMeshFetch } from "@t3tools/client-runtime/mesh/origins";
import { createMeshClientTransport } from "@t3tools/client-runtime/mesh/transport";
import { meshIdentityFingerprint } from "@t3tools/shared/mesh/identity";
import { meshOriginFor } from "@t3tools/shared/mesh/origin";

import type {
  MeshResponderAddress,
  MeshResponderOptions,
  MeshResponderProbe,
} from "../../test/meshChannelResponder";
import { meshMessageCuts } from "../../test/meshMessageCuts";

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
const CLOSE_TEXT_MESSAGE = MeshWebSocketCloseCode.textMessage;
const CLOSE_MESSAGE_TOO_BIG = MeshWebSocketCloseCode.messageTooLarge;

/**
 * Opens a channel with the shared initiator over the shared WebSocket transport, through the WebSocket API. Writes in one turn go out together, cut as `meshMessageCuts` describes, so the responder reads split headers of small and large records and several records in one message. `within` races work against the connection ending, so a refused channel fails with its cause; `record` settles once the page has received the bytes that complete the next whole record, which the responder may have cut across messages.
 */
const openChannel = (address: MeshResponderAddress) => {
  const ended = Promise.withResolvers<never>();
  // Awaited only through `within`; an unobserved rejection is not a failure.
  ended.promise.catch(() => {});
  const socket = new WebSocket(address.url, MESH_CHANNEL_PROTOCOL);
  let queued: Array<Uint8Array> = [];
  const flush = () => {
    const records = queued;
    queued = [];
    for (const message of meshMessageCuts(records)) socket.send(message);
  };
  const ws = meshWebSocketTransport({
    get binaryType() {
      return socket.binaryType;
    },
    set binaryType(type) {
      socket.binaryType = type;
    },
    send: (bytes) => {
      if (queued.length === 0) queueMicrotask(flush);
      queued.push(bytes);
    },
    close: (code, reason) => socket.close(code, reason),
  });
  // A copy of the records reader, to know when a whole record has arrived; the transport's own reader is the initiator's.
  const arrived = createMeshRecordReader();
  let nextRecord: (() => void) | undefined;
  socket.addEventListener("message", (event) => {
    ws.message(event.data);
    if (event.data instanceof ArrayBuffer && arrived.push(new Uint8Array(event.data)).length > 0) {
      // Settled after `ws.message` handed the bytes on, so the initiator's read resumes first and has read the record before the waiter runs.
      nextRecord?.();
    }
  });
  socket.addEventListener("close", (event) => {
    ws.closed();
    ended.reject(
      new Error(`The connection closed (${event.code}: ${event.reason || "no reason"}).`),
    );
  });
  const keepaliveTicks: Array<() => void> = [];
  let missed = 0;
  const opened = openMeshInitiator({
    transport: ws.transport,
    identityPublicKey: Result.getOrThrow(Base64Url.decode(address.identityKey)),
    environmentId: EnvironmentId.make(address.environmentId),
    nowSeconds: address.nowSeconds,
    crypto: nobleMeshCrypto((length) => crypto.getRandomValues(new Uint8Array(length))),
    every: (ms, tick) => {
      if (ms === MESH_KEEPALIVE_INTERVAL_MS) keepaliveTicks.push(tick);
      return () => {};
    },
    onDrain: () => {},
    onTicket: () => {},
    onMissed: () => {
      missed += 1;
    },
    onClose: () => {},
  });
  const within = <A>(work: Promise<A>) => Promise.race([work, ended.promise]);
  return {
    opened,
    within,
    keepaliveTicks,
    missed: () => missed,
    record: () =>
      within(
        new Promise<void>((received) => {
          nextRecord = received;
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
      const channel: MeshChannel = await dialled.within(dialled.opened);

      // The responder offered keepalives in its encrypted reply, so the initiator paces them.
      expect(dialled.keepaliveTicks).toHaveLength(1);
      const [tick] = dialled.keepaliveTicks;
      if (tick === undefined) throw new Error("no keepalive timer");
      // A check on a quiet route pings and the answer is the next whole record; the check after it hears the answer and sends nothing. Past the miss limit in pings, a route that answers is never reported.
      for (let ping = 0; ping <= MESH_KEEPALIVE_MAX_MISSES; ping += 1) {
        const answered = dialled.record();
        tick();
        await answered;
        tick();
      }
      expect({ missed: dialled.missed(), closed: channel.closed }).toEqual({
        missed: 0,
        closed: false,
      });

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
  ] as const)("refuses %o with its own close code (%i, %s)", async (options, code, _reason) => {
    const address = await commands.startMeshResponder(options);
    const dialled = openChannel(address);
    try {
      await expect(dialled.opened).rejects.toMatchObject({ failure: "closed" });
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

describe("the client mesh transport in a browser", () => {
  // The platform's own WebSocket, Web Crypto's random source and the browser's timers: a request for the mesh origin reaches the pinned machine through a channel and never the platform's fetch.
  it("carries a fetch for the mesh origin through a channel to the pinned identity", async () => {
    const address = await commands.startMeshResponder({ http: true });
    const identityPublicKey = Result.getOrThrow(Base64Url.decode(address.identityKey));
    const fingerprint = meshIdentityFingerprint(identityPublicKey)
      .replaceAll("-", "")
      .toLowerCase();
    const transport = createMeshClientTransport({
      webSocket: (url, protocols) => {
        // The transport offers subprotocols only; a client-options object is a Node constructor's.
        if (protocols !== undefined && typeof protocols !== "string" && !Array.isArray(protocols)) {
          throw new TypeError("The browser WebSocket takes subprotocols only.");
        }
        return new WebSocket(url, protocols);
      },
      crypto: nobleMeshCrypto((length) => crypto.getRandomValues(new Uint8Array(length))),
      nowSeconds: () => address.nowSeconds,
      every: (ms, tick) => {
        const timer = setInterval(tick, ms);
        return () => clearInterval(timer);
      },
      tickets: {
        load: async () => undefined,
        save: async () => {},
        forget: async () => {},
      },
      onTicketStoreFailure: (error) => {
        throw error;
      },
      identities: (named) =>
        named === fingerprint
          ? {
              identityPublicKey,
              environmentId: EnvironmentId.make(address.environmentId),
              routes: [address.url],
            }
          : undefined,
    });
    const platform = vi.fn<typeof fetch>(async () => {
      throw new Error("the platform's fetch saw a mesh origin");
    });
    const routed = routeMeshFetch(platform, async () => transport);
    try {
      const response = await routed(`${meshOriginFor(fingerprint)}/api/hello?x=1`);
      expect(response.status).toBe(200);
      expect(await response.text()).toBe(`/api/hello?x=1 ${fingerprint}.t3-mesh.invalid`);
      expect(platform).not.toHaveBeenCalled();
    } finally {
      transport.close();
      await commands.stopMeshResponder(address.id);
    }
  });
});
