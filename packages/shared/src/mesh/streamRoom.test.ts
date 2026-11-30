import { describe, expect, it } from "@effect/vitest";
import { vi } from "vite-plus/test";

import {
  createMeshChannel,
  createMeshRecordReader,
  type MeshChannel,
  type MeshChannelStreamHandlers,
} from "./channel.ts";
import { reasonOf } from "./errors.testkit.ts";
import { meshHandshakePair } from "./initiator.testkit.ts";
import { MESH_MAX_STREAMS } from "./mux.ts";
import { waitForMeshStream } from "./streamRoom.ts";

const silent: MeshChannelStreamHandlers = {
  data: () => {},
  end: () => {},
  reset: () => {},
  credit: () => {},
};
const EMPTY = new Uint8Array(0);

const unframe = (framed: Uint8Array) => {
  const [record] = createMeshRecordReader().push(framed);
  if (record === undefined) throw new Error("expected one record");
  return record;
};

/**
 * An initiator channel and its responder; records reach each end in a later microtask. With `endBack`, the responder ends each stream as soon as the initiator ends it, as an HTTP server does once it has answered.
 */
function channelPair(options: { readonly endBack?: boolean } = {}) {
  const pair = meshHandshakePair(0);
  let initiator: MeshChannel | undefined;
  let responder: MeshChannel | undefined;
  const responderStreams: Array<number> = [];
  const peerEnded: Array<() => void> = [];
  const acceptWaiters: Array<{ readonly count: number; readonly resolve: () => void }> = [];
  responder = createMeshChannel({
    ...pair.responder,
    role: "responder",
    write: (framed) => {
      const record = unframe(framed);
      queueMicrotask(() => initiator?.receive(record));
    },
    accept: (streamId) => {
      responderStreams.push(streamId);
      for (const waiter of acceptWaiters.filter((each) => each.count === responderStreams.length)) {
        waiter.resolve();
      }
      return {
        ...silent,
        end: () => {
          if (options.endBack === true) responder?.end(streamId);
          for (const done of peerEnded.splice(0)) done();
        },
      };
    },
    onClose: () => {},
  });
  initiator = createMeshChannel({
    ...pair.initiator,
    role: "initiator",
    write: (framed) => {
      const record = unframe(framed);
      queueMicrotask(() => responder?.receive(record));
    },
    onClose: () => {},
  });
  /** Settles once the responder has read the next END. */
  const peerReadEnd = () =>
    new Promise<void>((resolve) => {
      peerEnded.push(resolve);
    });
  /** Settles once the responder has taken `count` streams. */
  const accepted = (count: number) =>
    responderStreams.length >= count
      ? Promise.resolve()
      : new Promise<void>((resolve) => {
          acceptWaiters.push({ count, resolve });
        });
  return { initiator, responder, responderStreams, peerReadEnd, accepted };
}

const fill = (channel: MeshChannel) =>
  Array.from({ length: MESH_MAX_STREAMS }, () => channel.open("http", EMPTY, silent));

const first = (ids: ReadonlyArray<number>) => {
  const [id] = ids;
  if (id === undefined) throw new Error("no stream");
  return id;
};

describe("a channel's room for streams", () => {
  it("is full at the cap on this side's own opens, and not once a stream goes or the channel closes", () => {
    const { initiator } = channelPair();
    const ids = Array.from({ length: MESH_MAX_STREAMS - 1 }, () =>
      initiator.open("http", EMPTY, silent),
    );
    expect(initiator.full).toBe(false);
    initiator.open("http", EMPTY, silent);
    expect(initiator.full).toBe(true);
    initiator.reset(first(ids), "cancel");
    expect(initiator.full).toBe(false);
    initiator.open("http", EMPTY, silent);
    initiator.close();
    expect(initiator.full).toBe(false);
  });

  it("is not full on a side holding the peer's streams, which its own cap does not count", async () => {
    const pair = channelPair();
    fill(pair.initiator);
    await pair.accepted(MESH_MAX_STREAMS);
    expect({ accepted: pair.responder.streams, full: pair.responder.full }).toEqual({
      accepted: MESH_MAX_STREAMS,
      full: false,
    });
  });

  it.each([
    ["this side ends first", false],
    ["the peer ends first", true],
  ] as const)(
    "frees a stream both sides end cleanly, whichever ends first (%s)",
    async (_order, peerFirst) => {
      const pair = channelPair({ endBack: !peerFirst });
      // The first stream reports when the peer's END reaches this side.
      let peerEndArrived: () => void = () => {};
      const peerEndRead = new Promise<void>((resolve) => {
        peerEndArrived = resolve;
      });
      const id = pair.initiator.open("http", EMPTY, { ...silent, end: () => peerEndArrived() });
      for (let more = 1; more < MESH_MAX_STREAMS; more += 1)
        pair.initiator.open("http", EMPTY, silent);
      await pair.accepted(MESH_MAX_STREAMS);
      const freed = pair.initiator.whenStreamFreed();
      if (peerFirst) {
        pair.responder.end(id);
        await peerEndRead;
        expect(pair.initiator.full).toBe(true);
        pair.initiator.end(id);
      } else {
        const peerRead = pair.peerReadEnd();
        pair.initiator.end(id);
        await peerRead;
      }
      await freed;
      expect({ full: pair.initiator.full, streams: pair.initiator.streams }).toEqual({
        full: false,
        streams: MESH_MAX_STREAMS - 1,
      });
    },
  );

  it("frees its waiters when a stream is reset here, reset by the peer, or the channel closes", async () => {
    const here = channelPair();
    const mine = first(fill(here.initiator));
    const freedHere = here.initiator.whenStreamFreed();
    here.initiator.reset(mine, "cancel");
    await freedHere;

    const peer = channelPair();
    fill(peer.initiator);
    await peer.accepted(MESH_MAX_STREAMS);
    const theirs = first(peer.responderStreams);
    const freedByPeer = peer.initiator.whenStreamFreed();
    peer.responder.reset(theirs, "cancel");
    await freedByPeer;
    expect(peer.initiator.streams).toBe(MESH_MAX_STREAMS - 1);

    const closing = channelPair();
    fill(closing.initiator);
    const freedByClose = closing.initiator.whenStreamFreed();
    closing.initiator.close();
    await freedByClose;
  });

  it("frees its waiters when told to, as a caller does when the channel drains", async () => {
    const { initiator } = channelPair();
    fill(initiator);
    const freed = initiator.whenStreamFreed();
    initiator.wakeStreamWaiters();
    await freed;
    expect(initiator.full).toBe(true);
  });

  it("lets an aborted waiter go from the channel, so a channel never woken holds none", async () => {
    const { initiator } = channelPair();
    fill(initiator);
    const deleted = vi.spyOn(Set.prototype, "delete");
    try {
      const abort = new AbortController();
      const freed = initiator.whenStreamFreed(abort.signal);
      const before = deleted.mock.calls.length;
      // The signal's listeners run inside `abort`, so the count is read before anything else runs.
      abort.abort();
      const during = deleted.mock.calls.length - before;
      await freed;
      expect(during).toBe(1);
    } finally {
      deleted.mockRestore();
    }
  });

  it("frees a waiter whose signal aborts, or had already aborted", async () => {
    const { initiator } = channelPair();
    fill(initiator);
    const abort = new AbortController();
    const freed = initiator.whenStreamFreed(abort.signal);
    abort.abort();
    await freed;
    await initiator.whenStreamFreed(abort.signal);
  });

  it("leaves no listener on a waiter's signal once it is freed, however often it waits", async () => {
    const { initiator } = channelPair();
    fill(initiator);
    const abort = new AbortController();
    const added = vi.spyOn(abort.signal, "addEventListener");
    const removed = vi.spyOn(abort.signal, "removeEventListener");
    for (let wake = 0; wake < 12; wake += 1) {
      const freed = initiator.whenStreamFreed(abort.signal);
      initiator.wakeStreamWaiters();
      await freed;
    }
    expect({ added: added.mock.calls.length, removed: removed.mock.calls.length }).toEqual({
      added: 12,
      removed: 12,
    });
  });
});

describe("a retired channel", () => {
  it("closes at once when it holds no stream, and otherwise once its last stream ends", async () => {
    const empty = channelPair().initiator;
    empty.retire();
    expect(empty.closed).toBe(true);

    const pair = channelPair({ endBack: true });
    const [kept, reset] = [
      pair.initiator.open("http", EMPTY, silent),
      pair.initiator.open("http", EMPTY, silent),
    ];
    await pair.accepted(2);
    pair.initiator.retire();
    pair.initiator.reset(reset, "cancel");
    expect(pair.initiator.closed).toBe(false);
    const peerRead = pair.peerReadEnd();
    pair.initiator.end(kept);
    await peerRead;
    const freed = pair.initiator.whenStreamFreed();
    await freed;
    expect(pair.initiator.closed).toBe(true);
  });

  it("opens no new stream, wakes its waiters, and keeps the streams it has", async () => {
    const { initiator } = channelPair();
    const ids = fill(initiator);
    const freed = initiator.whenStreamFreed();
    initiator.retire();
    await freed;
    expect({
      retired: initiator.retired,
      open: reasonOf(() => initiator.open("http", EMPTY, silent)),
      streams: initiator.streams,
      sent: (() => {
        initiator.send(first(ids), Uint8Array.of(1));
        return "sent";
      })(),
    }).toEqual({ retired: true, open: "channel_closed", streams: MESH_MAX_STREAMS, sent: "sent" });
    // Nothing frees room on a retired channel for this side, so a waiter there is let go at once.
    await initiator.whenStreamFreed();
  });
});

describe("waiting for a stream", () => {
  const opener = (channel: MeshChannel) => {
    channel.open("http", EMPTY, silent);
    return channel;
  };

  it("opens on the current channel at once while it has room", async () => {
    const { initiator } = channelPair();
    const fresh = () => Promise.reject(new Error("asked for a fresh channel"));
    expect(await waitForMeshStream({ current: () => initiator, fresh, open: opener })).toBe(
      initiator,
    );
  });

  it("asks for a fresh channel when it holds none, or one that closed or retired", async () => {
    for (const state of ["none", "closed", "retired"] as const) {
      const held = channelPair().initiator;
      if (state === "closed") held.close();
      if (state === "retired") held.retire();
      const fresh = channelPair().initiator;
      const opened = await waitForMeshStream({
        current: () => (state === "none" ? undefined : held),
        fresh: () => Promise.resolve(fresh),
        open: opener,
      });
      expect({ state, opened: opened === fresh }).toEqual({ state, opened: true });
    }
  });

  it("waits at the cap and opens on the same channel once one of its streams goes", async () => {
    const { initiator } = channelPair();
    const id = first(fill(initiator));
    const waiting = waitForMeshStream({
      current: () => initiator,
      fresh: () => Promise.reject(new Error("asked for a fresh channel")),
      open: opener,
    });
    await Promise.resolve();
    initiator.reset(id, "cancel");
    expect({ channel: await waiting, streams: initiator.streams }).toEqual({
      channel: initiator,
      streams: MESH_MAX_STREAMS,
    });
  });

  it("moves to a fresh channel when the one it waits on retires", async () => {
    const held = channelPair().initiator;
    fill(held);
    const fresh = channelPair().initiator;
    const waiting = waitForMeshStream({
      current: () => held,
      fresh: () => Promise.resolve(fresh),
      open: opener,
    });
    await Promise.resolve();
    held.retire();
    expect(await waiting).toBe(fresh);
  });

  it("refuses a full fresh channel that takes no new streams, rather than spin on it for ever", async () => {
    const retired = channelPair().initiator;
    fill(retired);
    retired.retire();
    let asked = 0;
    await expect(
      waitForMeshStream({
        current: () => undefined,
        fresh: () => {
          asked += 1;
          // A second ask means the loop went round on the retired channel instead of ending.
          if (asked > 1) return Promise.reject(new Error("asked for a fresh channel again"));
          return Promise.resolve(retired);
        },
        open: opener,
      }),
    ).rejects.toMatchObject({ reason: "channel_closed" });
    expect({ full: retired.full, asked }).toEqual({ full: true, asked: 1 });
  });

  it("lets only as many woken waiters open as there is room, the rest waiting on", async () => {
    const { initiator } = channelPair();
    const id = first(fill(initiator));
    const opened: Array<string> = [];
    const waiter = (name: string) =>
      waitForMeshStream({
        current: () => initiator,
        fresh: () => Promise.reject(new Error("asked for a fresh channel")),
        open: (channel) => {
          channel.open("http", EMPTY, silent);
          opened.push(name);
        },
      });
    const one = waiter("one");
    void waiter("two");
    await Promise.resolve();
    // One stream goes: both waiters wake, and the room is one stream.
    initiator.reset(id, "cancel");
    await one;
    expect({ opened, streams: initiator.streams }).toEqual({
      opened: ["one"],
      streams: MESH_MAX_STREAMS,
    });
  });

  it("gives up with the signal's reason when it aborts while waiting, or had already aborted", async () => {
    const { initiator } = channelPair();
    fill(initiator);
    const abort = new AbortController();
    const waiting = waitForMeshStream({
      current: () => initiator,
      fresh: () => Promise.reject(new Error("asked for a fresh channel")),
      open: opener,
      signal: abort.signal,
    });
    await Promise.resolve();
    const reason = new Error("caller gave up");
    abort.abort(reason);
    await expect(waiting).rejects.toBe(reason);
    await expect(
      waitForMeshStream({
        current: () => initiator,
        fresh: () => Promise.reject(new Error("asked for a fresh channel")),
        open: opener,
        signal: abort.signal,
      }),
    ).rejects.toBe(reason);
  });

  it("opens nothing when the signal aborts while a fresh channel is fetched", async () => {
    const abort = new AbortController();
    const reason = new Error("caller gave up");
    const fresh = channelPair().initiator;
    let opened = false;
    const waiting = waitForMeshStream({
      current: () => undefined,
      fresh: async () => {
        abort.abort(reason);
        return fresh;
      },
      open: (channel) => {
        opened = true;
        return channel;
      },
      signal: abort.signal,
    });
    await expect(waiting).rejects.toBe(reason);
    expect({ opened, streams: fresh.streams }).toEqual({ opened: false, streams: 0 });
  });
});
