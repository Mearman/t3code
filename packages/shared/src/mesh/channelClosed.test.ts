import { describe, expect, it } from "@effect/vitest";

import { MESH_SUPPORTED_FEATURES } from "./channel.ts";
import { reasonOf } from "./errors.testkit.ts";
import {
  initiatorHooks,
  memoryTransportPair,
  openInitiator,
  pinnedResponder,
  serveResponder,
} from "./initiator.testkit.ts";

const silentStream = { data: () => {}, end: () => {}, reset: () => {}, credit: () => {} };

describe("a closed channel", () => {
  it("refuses a new stream at once, as a local refusal, whichever side closed it", async () => {
    for (const closer of ["here", "responder"] as const) {
      const pinned = pinnedResponder();
      const { a, b } = memoryTransportPair();
      const heard = initiatorHooks();
      serveResponder(b.transport, { ...pinned, features: MESH_SUPPORTED_FEATURES });
      const channel = await openInitiator(a.transport, pinned.identity.publicKey, { hooks: heard })
        .opening;
      if (closer === "here") channel.close();
      else b.end();
      await heard.closed;
      const written = a.written.length;
      expect({
        reason: reasonOf(() => channel.open("http", new Uint8Array(0), silentStream)),
        streams: channel.streams,
        written: a.written.length - written,
      }).toEqual({ reason: "channel_closed", streams: 0, written: 0 });
    }
  });
});
