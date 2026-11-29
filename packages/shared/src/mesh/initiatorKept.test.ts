import { describe, expect, it } from "@effect/vitest";

import { MESH_MAX_STREAMS, type MeshChannelStreamHandlers } from "./channel.ts";
import type { MeshStreamKind } from "./mux.ts";
import {
  memoryTransportPair,
  openInitiator,
  pinnedResponder,
  serveResponder,
  type ServedResponder,
} from "./initiator.testkit.ts";

const EMPTY = new Uint8Array(0);
const encoder = new TextEncoder();
const silent: MeshChannelStreamHandlers = {
  data: () => {},
  end: () => {},
  reset: () => {},
  credit: () => {},
};

/** A responder that opens one HTTP stream once the channel is up, and hears whether it was refused. */
const openingAStream = () => {
  const pinned = pinnedResponder();
  const pair = memoryTransportPair();
  const refused = Promise.withResolvers<string>();
  const served = serveResponder(pair.b.transport, {
    certificate: pinned.certificate,
    staticKey: pinned.staticKey,
    features: 0,
    afterHandshake: (responder: ServedResponder) => {
      responder.channel.open("http", EMPTY, { ...silent, reset: (code) => refused.resolve(code) });
    },
  });
  return { pinned, pair, served, refused: refused.promise };
};

describe("a kept mesh channel", () => {
  it("refuses every stream the responder opens unless it was kept for them", async () => {
    const { pinned, pair, refused } = openingAStream();
    const { opening } = openInitiator(pair.a.transport, pinned.identity.publicKey);
    const channel = await opening;
    expect(await refused).toBe("refused");
    expect(channel.streams).toBe(0);
  });

  it("takes the responder's HTTP streams on a channel kept for them", async () => {
    const { pinned, pair } = openingAStream();
    const accepted = Promise.withResolvers<number>();
    const { opening } = openInitiator(pair.a.transport, pinned.identity.publicKey, {
      accept: (streamId) => {
        accepted.resolve(streamId);
        return silent;
      },
    });
    await opening;
    // The responder's ids are even: the parity split the frame layer has always had.
    expect((await accepted.promise) % 2).toBe(0);
  });

  it("takes only HTTP streams on a channel kept for them, and no more than the stream cap", async () => {
    const pinned = pinnedResponder();
    const pair = memoryTransportPair();
    const http = Array.from({ length: MESH_MAX_STREAMS + 4 }, (): MeshStreamKind => "http");
    const kinds: ReadonlyArray<MeshStreamKind> = ["ws", "control", ...http];
    serveResponder(pair.b.transport, {
      certificate: pinned.certificate,
      staticKey: pinned.staticKey,
      features: 0,
      // Raw opens, as a far end past its own cap would send them.
      afterHandshake: (responder) => {
        kinds.forEach((kind, index) => {
          responder.raw({ type: "open", streamId: (index + 1) * 2, kind, head: EMPTY });
        });
        // Data on the first HTTP stream after them all: once it arrives, every open has been read.
        responder.raw({ type: "data", streamId: 6, data: Uint8Array.of(1) });
      },
      accept: () => silent,
    });
    const accepted: Array<number> = [];
    const allRead = Promise.withResolvers<void>();
    const { opening } = openInitiator(pair.a.transport, pinned.identity.publicKey, {
      accept: (streamId) => {
        accepted.push(streamId);
        return { ...silent, data: () => allRead.resolve() };
      },
    });
    const channel = await opening;
    await allRead.promise;
    // The ws and control streams are none of the kept channel's, and past the cap none is taken.
    expect(accepted).toHaveLength(MESH_MAX_STREAMS);
    expect(accepted.every((streamId) => streamId > 4)).toBe(true);
    expect(channel.closed).toBe(false);
  });

  it("counts a hello as taken only when the responder answers the one taken byte alone", async () => {
    const answers: Array<boolean> = [];
    const replies = [
      [Uint8Array.of(1)],
      [Uint8Array.of(2)],
      [Uint8Array.of(1), Uint8Array.of(1)],
      [Uint8Array.of(2), Uint8Array.of(1)],
      [Uint8Array.of(1, 1)],
      [],
    ];
    for (const reply of replies) {
      const pinned = pinnedResponder();
      const pair = memoryTransportPair();
      let responder: ServedResponder | undefined;
      const served = serveResponder(pair.b.transport, {
        certificate: pinned.certificate,
        staticKey: pinned.staticKey,
        features: 0,
        // The hello's stream: answered once it is taken, then ended.
        accept: (streamId) => {
          queueMicrotask(() => {
            for (const frame of reply) responder?.channel.send(streamId, frame);
            responder?.channel.end(streamId);
          });
          return silent;
        },
      });
      void served.ready.then((ready) => {
        responder = ready;
      });
      const heard = Promise.withResolvers<boolean>();
      const { opening } = openInitiator(pair.a.transport, pinned.identity.publicKey, {
        hello: { statement: () => encoder.encode("hello"), answered: heard.resolve },
      });
      await opening;
      answers.push(await heard.promise);
    }
    expect(answers).toEqual([true, false, false, false, false, false]);
  });
});
