import { describe, expect, it } from "@effect/vitest";

import {
  createMeshChannel,
  createMeshRecordReader,
  type MeshChannel,
  type MeshChannelStreamHandlers,
} from "./channel.ts";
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

/** An initiator channel whose peer takes every stream; records reach each end in a later microtask. */
function channelPair() {
  const pair = meshHandshakePair(0);
  let initiator: MeshChannel | undefined;
  let responder: MeshChannel | undefined;
  const responderStreams: Array<number> = [];
  responder = createMeshChannel({
    ...pair.responder,
    role: "responder",
    write: (framed) => {
      const record = unframe(framed);
      queueMicrotask(() => initiator?.receive(record));
    },
    accept: (streamId) => {
      responderStreams.push(streamId);
      return silent;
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
  return { initiator, responder, responderStreams };
}

const fill = (channel: MeshChannel) =>
  Array.from({ length: MESH_MAX_STREAMS }, () => channel.open("http", EMPTY, silent));

describe("a channel's room for streams", () => {
  it("is full at the cap both ends share, and not once a stream goes or the channel closes", () => {
    const { initiator } = channelPair();
    const ids = Array.from({ length: MESH_MAX_STREAMS - 1 }, () =>
      initiator.open("http", EMPTY, silent),
    );
    expect(initiator.full).toBe(false);
    initiator.open("http", EMPTY, silent);
    expect(initiator.full).toBe(true);
    const [first] = ids;
    if (first === undefined) throw new Error("no stream");
    initiator.reset(first, "cancel");
    expect(initiator.full).toBe(false);
    initiator.open("http", EMPTY, silent);
    initiator.close();
    expect(initiator.full).toBe(false);
  });

  it("frees its waiters when a stream is reset here, reset by the peer, or the channel closes", async () => {
    const here = channelPair();
    const [mine] = fill(here.initiator);
    if (mine === undefined) throw new Error("no stream");
    const freedHere = here.initiator.whenStreamFreed();
    here.initiator.reset(mine, "cancel");
    await freedHere;

    const peer = channelPair();
    fill(peer.initiator);
    // Let the OPENs reach the peer, then have it reset one.
    await new Promise<void>((resolve) => queueMicrotask(resolve));
    const [theirs] = peer.responderStreams;
    if (theirs === undefined) throw new Error("no stream reached the peer");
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

  it("frees a waiter whose signal aborts", async () => {
    const { initiator } = channelPair();
    fill(initiator);
    const abort = new AbortController();
    const freed = initiator.whenStreamFreed(abort.signal);
    abort.abort();
    await freed;
  });
});

describe("waiting for a stream", () => {
  it("takes the channel at once while it has room", async () => {
    const { initiator } = channelPair();
    expect(
      await waitForMeshStream({
        channel: () => Promise.resolve(initiator),
        open: (channel) => channel,
      }),
    ).toBe(initiator);
  });

  it("waits at the cap and takes the same channel once one of its streams goes", async () => {
    const { initiator } = channelPair();
    const [first] = fill(initiator);
    if (first === undefined) throw new Error("no stream");
    let asked = 0;
    const waiting = waitForMeshStream({
      channel: () => {
        asked += 1;
        return Promise.resolve(initiator);
      },
      open: (channel) => channel,
    });
    await Promise.resolve();
    initiator.reset(first, "cancel");
    expect({ channel: await waiting, full: initiator.full, asked }).toEqual({
      channel: initiator,
      full: false,
      asked: 2,
    });
  });

  it("lets only as many woken waiters open as there is room, the rest waiting on", async () => {
    const { initiator } = channelPair();
    const [first] = fill(initiator);
    if (first === undefined) throw new Error("no stream");
    const opened: Array<string> = [];
    const waiter = (name: string) =>
      waitForMeshStream({
        channel: () => Promise.resolve(initiator),
        open: (channel) => {
          channel.open("http", EMPTY, silent);
          opened.push(name);
        },
      });
    const one = waiter("one");
    void waiter("two");
    await Promise.resolve();
    // One stream goes: both waiters wake, and the room is one stream.
    initiator.reset(first, "cancel");
    await one;
    expect({ opened, streams: initiator.streams }).toEqual({
      opened: ["one"],
      streams: MESH_MAX_STREAMS,
    });
  });

  it("asks again after a wake, so a caller can hand out a fresh channel in place of a drained one", async () => {
    const drained = channelPair().initiator;
    const fresh = channelPair().initiator;
    fill(drained);
    let current = drained;
    const waiting = waitForMeshStream({
      channel: () => Promise.resolve(current),
      open: (channel) => channel,
    });
    await Promise.resolve();
    current = fresh;
    drained.wakeStreamWaiters();
    expect(await waiting).toBe(fresh);
  });

  it("gives up with the signal's reason when it aborts while waiting, or had already aborted", async () => {
    const { initiator } = channelPair();
    fill(initiator);
    const abort = new AbortController();
    const waiting = waitForMeshStream({
      channel: () => Promise.resolve(initiator),
      open: (channel) => channel,
      signal: abort.signal,
    });
    await Promise.resolve();
    const reason = new Error("caller gave up");
    abort.abort(reason);
    await expect(waiting).rejects.toBe(reason);
    await expect(
      waitForMeshStream({
        channel: () => Promise.resolve(initiator),
        open: (channel) => channel,
        signal: abort.signal,
      }),
    ).rejects.toBe(reason);
  });
});
