import { describe, expect, it } from "@effect/vitest";

import { generateMeshIdentityKeyPair } from "./keys.testkit.ts";
import { MESH_SUPPORTED_FEATURES } from "./channel.ts";
import {
  MESH_WEBSOCKET_MAX_MESSAGE_BYTES,
  MeshWebSocketCloseCode,
  meshWebSocketTransport,
} from "./channelWebSocket.ts";
import {
  failureOf,
  initiatorHooks,
  openInitiator,
  pinnedResponder,
  serveResponder,
  TEST_TICKET,
  ticketNotice,
} from "./initiator.testkit.ts";
import type { MeshRecordTransport } from "./transport.ts";

/**
 * The initiator over the WebSocket transport, against the shared responder whose bytes arrive as binary messages cut at `cuts` (absolute offsets into everything it sends), with whatever it writes in one turn sent as one message.
 */
function webSocketLink(cuts: ReadonlySet<number>) {
  const toResponder: Array<Uint8Array> = [];
  const closes: Array<number> = [];
  let responderReader: ((bytes: Uint8Array | undefined) => void) | undefined;
  let responderEnded = false;
  const feedResponder = () => {
    if (responderReader === undefined) return;
    const chunk = toResponder.shift();
    if (chunk === undefined && !responderEnded) return;
    const resolve = responderReader;
    responderReader = undefined;
    resolve(chunk);
  };
  const ws = meshWebSocketTransport({
    binaryType: "blob",
    send: (data) => {
      toResponder.push(data);
      queueMicrotask(feedResponder);
    },
    close: (code) => {
      closes.push(code);
      responderEnded = true;
      queueMicrotask(feedResponder);
    },
  });
  let sent = 0;
  let pending: Array<Uint8Array> = [];
  const flush = () => {
    const bytes = new Uint8Array(pending.reduce((total, part) => total + part.length, 0));
    let offset = 0;
    for (const part of pending) {
      bytes.set(part, offset);
      offset += part.length;
    }
    pending = [];
    let start = 0;
    for (let index = 1; index < bytes.length; index += 1) {
      if (cuts.has(sent + index)) {
        ws.message(bytes.slice(start, index).buffer);
        start = index;
      }
    }
    ws.message(bytes.slice(start).buffer);
    sent += bytes.length;
  };
  const responder: MeshRecordTransport = {
    read: () =>
      new Promise((resolve) => {
        responderReader = resolve;
        feedResponder();
      }),
    write(data) {
      if (pending.length === 0) queueMicrotask(flush);
      pending.push(data);
      return Promise.resolve();
    },
    reset: () => ws.closed(),
  };
  return { initiator: ws.transport, responder, closes, sentBytes: () => sent };
}

describe("the initiator over a WebSocket", () => {
  const pinned = pinnedResponder();
  const run = async (cuts: ReadonlySet<number>) => {
    const link = webSocketLink(cuts);
    const heard = initiatorHooks();
    serveResponder(link.responder, {
      ...pinned,
      features: MESH_SUPPORTED_FEATURES,
      afterHandshake: ticketNotice(pinned),
    });
    const channel = await openInitiator(link.initiator, pinned.identity.publicKey, { hooks: heard })
      .opening;
    await heard.ticket;
    return { link, channel, heard };
  };

  it("reads the same channel however the responder's bytes are cut into messages", async () => {
    // With no cuts, the reply and the notice written in one turn share one message.
    const whole = await run(new Set());
    const total = whole.link.sentBytes();
    expect(whole.heard.heard.tickets).toEqual([TEST_TICKET]);
    for (let offset = 1; offset < total; offset += 1) {
      const cut = await run(new Set([offset]));
      expect(cut.heard.heard.tickets).toEqual([TEST_TICKET]);
    }
    const everyByte = await run(new Set(Array.from({ length: total }, (_, index) => index)));
    expect(everyByte.heard.heard.tickets).toEqual([TEST_TICKET]);
  });

  it("closes a channel violation with 4008 and its own close with 1000", async () => {
    const quiet = await run(new Set());
    quiet.channel.close();
    expect(quiet.link.closes).toEqual([MeshWebSocketCloseCode.normal]);

    const link = webSocketLink(new Set());
    serveResponder(link.responder, {
      ...pinned,
      features: 0,
      afterHandshake: (served) =>
        served.raw({ type: "pong", streamId: 0, data: new Uint8Array(8) }),
    });
    const heard = initiatorHooks();
    await openInitiator(link.initiator, pinned.identity.publicKey, { hooks: heard }).opening;
    await heard.closed;
    expect(link.closes).toEqual([MeshWebSocketCloseCode.violation]);
  });

  it("refuses a certificate with 4008, having sent nothing", async () => {
    const link = webSocketLink(new Set());
    serveResponder(link.responder, { ...pinned, features: 0 });
    const failure = await failureOf(
      openInitiator(link.initiator, generateMeshIdentityKeyPair().publicKey).opening,
    );
    expect({ failure, closes: link.closes }).toEqual({
      failure: "identity_refused",
      closes: [MeshWebSocketCloseCode.violation],
    });
  });
});

describe("the WebSocket transport", () => {
  it("closes with the codes a page may send, one per layer's failure", () => {
    // 19_mesh-clients.md: the responder's 1003, 1009 and 1008, moved into the range a page may use.
    expect(MeshWebSocketCloseCode).toEqual({
      normal: 1000,
      textMessage: 4003,
      messageTooLarge: 4009,
      violation: 4008,
    });
  });

  const socket = () => {
    const sent: Array<Uint8Array> = [];
    const closes: Array<number> = [];
    const port = {
      binaryType: "blob" as "blob" | "arraybuffer",
      send: (data: Uint8Array<ArrayBuffer>) => sent.push(data),
      close: (code: number) => closes.push(code),
    };
    const ws = meshWebSocketTransport(port);
    return { ws, sent, closes, port };
  };

  it("asks its socket for binary messages as ArrayBuffers, the browser default being Blobs", () => {
    expect(socket().port.binaryType).toBe("arraybuffer");
  });

  it("reads binary data in every buffer form it can arrive as", async () => {
    const { ws } = socket();
    const shared = new SharedArrayBuffer(2);
    new Uint8Array(shared).set([5, 6]);
    ws.message(Uint8Array.of(1, 2).buffer);
    ws.message(new DataView(Uint8Array.of(3, 4).buffer));
    ws.message(shared);
    const reads = [await ws.transport.read(), await ws.transport.read(), await ws.transport.read()];
    expect(reads.map((bytes) => [...(bytes ?? [])])).toEqual([
      [1, 2],
      [3, 4],
      [5, 6],
    ]);
  });

  it("closes non-buffer data with 4003 where the page has no SharedArrayBuffer, as an ordinary browser page has not", async () => {
    const descriptor = Object.getOwnPropertyDescriptor(globalThis, "SharedArrayBuffer");
    Reflect.deleteProperty(globalThis, "SharedArrayBuffer");
    try {
      for (const data of ["text", new Blob([Uint8Array.of(1)]), null]) {
        const { ws, closes } = socket();
        const read = ws.transport.read();
        ws.message(data);
        await expect(read).rejects.toMatchObject({ reason: "text_message" });
        expect(closes).toEqual([MeshWebSocketCloseCode.textMessage]);
      }
      const { ws } = socket();
      ws.message(Uint8Array.of(7).buffer);
      expect(await ws.transport.read()).toEqual(Uint8Array.of(7));
    } finally {
      if (descriptor !== undefined)
        Object.defineProperty(globalThis, "SharedArrayBuffer", descriptor);
    }
  });

  it("closes with 4003 on data it cannot read synchronously, never reading it as empty", async () => {
    const { ws, closes } = socket();
    const read = ws.transport.read();
    ws.message(new Blob([Uint8Array.of(1)]));
    await expect(read).rejects.toMatchObject({ reason: "text_message" });
    expect(closes).toEqual([MeshWebSocketCloseCode.textMessage]);
  });

  it("closes a text message with 4003 and fails the reader", async () => {
    const { ws, closes } = socket();
    const read = ws.transport.read();
    ws.message("hello");
    await expect(read).rejects.toMatchObject({ reason: "text_message" });
    expect(closes).toEqual([MeshWebSocketCloseCode.textMessage]);
  });

  it("takes a message of one whole record and closes a longer one with 4009", async () => {
    const { ws, closes } = socket();
    ws.message(new Uint8Array(MESH_WEBSOCKET_MAX_MESSAGE_BYTES));
    expect((await ws.transport.read())?.length).toBe(MESH_WEBSOCKET_MAX_MESSAGE_BYTES);
    ws.message(new ArrayBuffer(MESH_WEBSOCKET_MAX_MESSAGE_BYTES + 1));
    await expect(ws.transport.read()).rejects.toMatchObject({ reason: "message_too_large" });
    expect(closes).toEqual([MeshWebSocketCloseCode.messageTooLarge]);
  });

  it("reads what arrived before the socket closed, then the end", async () => {
    const { ws } = socket();
    ws.message(Uint8Array.of(1, 2).buffer);
    ws.closed();
    ws.message(Uint8Array.of(9).buffer);
    expect(await ws.transport.read()).toEqual(Uint8Array.of(1, 2));
    expect(await ws.transport.read()).toBeUndefined();
    await expect(ws.transport.write(Uint8Array.of(3))).rejects.toMatchObject({ reason: "closed" });
  });

  it("sends each write as one binary message", async () => {
    const { ws, sent } = socket();
    await ws.transport.write(Uint8Array.of(1, 2, 3));
    expect(sent).toEqual([Uint8Array.of(1, 2, 3)]);
  });
});
