import { describe, expect, it } from "@effect/vitest";

import type { MeshChannelStreamHandlers } from "./channel.ts";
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

  it("counts a hello as taken only when the responder answers the taken byte", async () => {
    const answers: Array<boolean> = [];
    for (const answer of [Uint8Array.of(1), Uint8Array.of(2)]) {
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
            responder?.channel.send(streamId, answer);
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
    expect(answers).toEqual([true, false]);
  });
});
