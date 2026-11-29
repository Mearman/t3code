import { describe, expect, it } from "@effect/vitest";
import * as Schema from "effect/Schema";
import { vi } from "vite-plus/test";

import { countCopies } from "./copies.testkit.ts";

import type { HttpResponseHead } from "./http1.ts";
import {
  checkWebSocketHandshake,
  createWebSocketFrameReader,
  encodeWebSocketFrame,
  MeshWebSocketError,
  WEBSOCKET_MAX_CONTROL_PAYLOAD_BYTES,
  type WebSocketEvent,
  type WebSocketOpcode,
  webSocketAccept,
} from "./webSocket.ts";

const encoder = new TextEncoder();
const isMeshWebSocketError = Schema.is(MeshWebSocketError);
const MASK = Uint8Array.of(0x37, 0xfa, 0x21, 0x3d);

const failureOf = (run: () => unknown) => {
  try {
    run();
  } catch (error) {
    return isMeshWebSocketError(error)
      ? { reason: error.reason, closeCode: error.closeCode }
      : error;
  }
  return "no error";
};

/** A frame as a server writes it, unmasked, with every header bit settable. */
function serverFrame(options: {
  readonly fin?: boolean;
  readonly rsv?: number;
  readonly opcode: number;
  readonly payload?: Uint8Array;
  /** Forces the 16- or 64-bit length form, minimal or not. */
  readonly lengthForm?: 16 | 64;
  readonly masked?: boolean;
}) {
  const payload = options.payload ?? new Uint8Array(0);
  const first = ((options.fin ?? true) ? 0x80 : 0) | ((options.rsv ?? 0) << 4) | options.opcode;
  const form = options.lengthForm ?? (payload.length < 126 ? 7 : payload.length < 65536 ? 16 : 64);
  const maskBit = options.masked === true ? 0x80 : 0;
  const header =
    form === 7
      ? [first, maskBit | payload.length]
      : form === 16
        ? [first, maskBit | 126, payload.length >> 8, payload.length & 0xff]
        : [
            first,
            maskBit | 127,
            0,
            0,
            0,
            0,
            ...[24, 16, 8, 0].map((shift) => (payload.length >>> shift) & 0xff),
          ];
  const mask = options.masked === true ? [...MASK] : [];
  const body =
    options.masked === true ? payload.map((byte, index) => byte ^ (MASK[index % 4] ?? 0)) : payload;
  return Uint8Array.from([...header, ...mask, ...body]);
}

const joined = (...frames: ReadonlyArray<Uint8Array>) =>
  Uint8Array.from(frames.flatMap((frame) => [...frame]));

function readAt(input: Uint8Array, cuts: ReadonlyArray<number>, options = {}) {
  const reader = createWebSocketFrameReader({ role: "client", ...options });
  const events: Array<WebSocketEvent> = [];
  let start = 0;
  for (const cut of [...cuts, input.length]) {
    events.push(...reader.push(input.subarray(start, cut)));
    start = cut;
  }
  return events;
}

/** The events `input` gives whole, after asserting every split gives the same. */
function everySplit(input: Uint8Array, options = {}) {
  const whole = readAt(input, [], options);
  for (let cut = 0; cut <= input.length; cut += 1)
    expect(readAt(input, [cut], options)).toEqual(whole);
  expect(
    readAt(
      input,
      Array.from({ length: input.length }, (_, index) => index),
      options,
    ),
  ).toEqual(whole);
  return whole;
}

/** The failure `input` gives, whole and at every split; all must agree. */
function refusal(input: Uint8Array, options = {}) {
  const whole = failureOf(() => readAt(input, [], options));
  for (let cut = 0; cut <= input.length; cut += 1) {
    expect(failureOf(() => readAt(input, [cut], options))).toEqual(whole);
  }
  return whole;
}

const closePayload = (code: number, reason: Uint8Array = new Uint8Array(0)) =>
  Uint8Array.from([code >> 8, code & 0xff, ...reason]);

describe("encoding WebSocket frames", () => {
  it.each([
    [0, [0x81, 0x80]],
    [125, [0x81, 0x80 | 125]],
    [126, [0x81, 0x80 | 126, 0, 126]],
    [65535, [0x81, 0x80 | 126, 0xff, 0xff]],
    [65536, [0x81, 0x80 | 127, 0, 0, 0, 0, 0, 1, 0, 0]],
  ])("uses the shortest length form for %i bytes and masks the payload", (length, header) => {
    const payload = new Uint8Array(length).fill(0x61);
    const frame = encodeWebSocketFrame({ fin: true, opcode: "text", payload, mask: MASK });
    expect([...frame.subarray(0, header.length)]).toEqual(header);
    expect([...frame.subarray(header.length, header.length + 4)]).toEqual([...MASK]);
    const body = frame.subarray(header.length + 4);
    expect(body.length).toBe(length);
    expect([...body].every((byte, index) => (byte ^ (MASK[index % 4] ?? 0)) === 0x61)).toBe(true);
  });

  it("refuses a mask that is not four bytes and a control payload over 125 bytes", () => {
    expect(
      failureOf(() =>
        encodeWebSocketFrame({
          fin: true,
          opcode: "binary",
          payload: new Uint8Array(1),
          mask: new Uint8Array(3),
        }),
      ),
    ).toEqual({ reason: "invalid_input", closeCode: undefined });
    expect(
      failureOf(() =>
        encodeWebSocketFrame({
          fin: true,
          opcode: "ping",
          payload: new Uint8Array(WEBSOCKET_MAX_CONTROL_PAYLOAD_BYTES + 1),
          mask: MASK,
        }),
      ),
    ).toEqual({ reason: "invalid_input", closeCode: undefined });
  });
});

describe("reading WebSocket frames from a server", () => {
  it("reads text, binary, a fragmented message with a ping between its parts, and close", () => {
    const events = everySplit(
      joined(
        serverFrame({ opcode: 1, payload: encoder.encode("hé") }),
        serverFrame({ opcode: 2, payload: Uint8Array.of(0, 255) }),
        // A two-byte character cut between fragments is whole once reassembled.
        serverFrame({ opcode: 1, fin: false, payload: Uint8Array.of(0x61, 0xc3) }),
        serverFrame({ opcode: 9, payload: Uint8Array.of(7) }),
        serverFrame({ opcode: 0, fin: false, payload: Uint8Array.of(0xa9) }),
        serverFrame({ opcode: 0, payload: encoder.encode("!") }),
        serverFrame({ opcode: 10, payload: Uint8Array.of(8) }),
        serverFrame({ opcode: 8, payload: closePayload(1001, encoder.encode("going")) }),
      ),
    );
    expect(events).toEqual([
      { type: "text", data: "hé" },
      { type: "binary", data: Uint8Array.of(0, 255) },
      { type: "ping", data: Uint8Array.of(7) },
      { type: "text", data: "aé!" },
      { type: "pong", data: Uint8Array.of(8) },
      { type: "close", code: 1001, reason: "going" },
    ]);
  });

  it("reads a close with no status, and a 16- and 64-bit length", () => {
    expect(everySplit(serverFrame({ opcode: 8 }))).toEqual([
      { type: "close", code: undefined, reason: "" },
    ]);
    const payload = new Uint8Array(70_000).fill(1);
    expect(readAt(serverFrame({ opcode: 2, payload }), [])).toEqual([
      { type: "binary", data: payload },
    ]);
    expect(readAt(serverFrame({ opcode: 2, payload: new Uint8Array(300) }), [])).toHaveLength(1);
  });

  it.each([1000, 1001, 1002, 1003, 1007, 1008, 1009, 1010, 1011, 1012, 1013, 1014, 3000, 4999])(
    "accepts close code %i",
    (code) => {
      expect(readAt(serverFrame({ opcode: 8, payload: closePayload(code) }), [])).toEqual([
        { type: "close", code, reason: "" },
      ]);
    },
  );

  const protocolError = { reason: "protocol_error", closeCode: 1002 };
  const violations: ReadonlyArray<readonly [string, Uint8Array]> = [
    [
      "an RSV1 bit (no extension was agreed)",
      serverFrame({ opcode: 1, rsv: 4, payload: encoder.encode("x") }),
    ],
    ["an RSV3 bit", serverFrame({ opcode: 2, rsv: 1 })],
    ["an unknown data opcode", serverFrame({ opcode: 3 })],
    ["an unknown control opcode", serverFrame({ opcode: 11 })],
    [
      "a masked frame from the server",
      serverFrame({ opcode: 1, masked: true, payload: encoder.encode("x") }),
    ],
    ["a fragmented ping", serverFrame({ opcode: 9, fin: false })],
    ["a fragmented close", serverFrame({ opcode: 8, fin: false })],
    ["a fragmented pong", serverFrame({ opcode: 10, fin: false })],
    ["a ping over 125 bytes", serverFrame({ opcode: 9, payload: new Uint8Array(126) })],
    [
      "a 16-bit length under 126",
      serverFrame({ opcode: 2, payload: new Uint8Array(5), lengthForm: 16 }),
    ],
    [
      "a 64-bit length under 65536",
      serverFrame({ opcode: 2, payload: new Uint8Array(300), lengthForm: 64 }),
    ],
    ["a 64-bit length with its top bit set", Uint8Array.of(0x82, 127, 0x80, 0, 0, 0, 0, 0, 0, 1)],
    [
      "a continuation with nothing to continue",
      serverFrame({ opcode: 0, payload: encoder.encode("x") }),
    ],
    [
      "a new message inside a fragmented one",
      joined(serverFrame({ opcode: 1, fin: false }), serverFrame({ opcode: 2 })),
    ],
    ["a close with a one-byte payload", serverFrame({ opcode: 8, payload: Uint8Array.of(3) })],
    ...[0, 999, 1004, 1005, 1006, 1015, 1016, 2999, 5000].map(
      (code) =>
        [`close code ${code}`, serverFrame({ opcode: 8, payload: closePayload(code) })] as const,
    ),
  ];
  it.each(violations)("fails on %s", (_name, input) => {
    expect(refusal(input)).toEqual(protocolError);
  });

  it.each([
    [
      "a text message that is not UTF-8",
      serverFrame({ opcode: 1, payload: Uint8Array.of(0xc3, 0x28) }),
    ],
    [
      "a fragmented text message that ends inside a character",
      joined(
        serverFrame({ opcode: 1, fin: false, payload: encoder.encode("a") }),
        serverFrame({ opcode: 0, payload: Uint8Array.of(0xe2, 0x82) }),
      ),
    ],
    [
      "a close reason that is not UTF-8",
      serverFrame({ opcode: 8, payload: closePayload(1000, Uint8Array.of(0xff)) }),
    ],
  ])("fails on %s as invalid payload", (_name, input) => {
    expect(refusal(input)).toEqual({ reason: "invalid_payload", closeCode: 1007 });
  });

  it("refuses a frame over the frame bound from its header, before the payload arrives", () => {
    const header = serverFrame({ opcode: 2, payload: new Uint8Array(1025) }).subarray(0, 4);
    expect(failureOf(() => readAt(header, [], { maxFrameBytes: 1024 }))).toEqual({
      reason: "message_too_big",
      closeCode: 1009,
    });
    expect(
      readAt(serverFrame({ opcode: 2, payload: new Uint8Array(1024) }), [], {
        maxFrameBytes: 1024,
      }),
    ).toHaveLength(1);
  });

  it("refuses a message over the message bound across its fragments", () => {
    const fragments = joined(
      serverFrame({ opcode: 2, fin: false, payload: new Uint8Array(600) }),
      serverFrame({ opcode: 0, payload: new Uint8Array(600) }),
    );
    expect(refusal(fragments, { maxMessageBytes: 1024 })).toEqual({
      reason: "message_too_big",
      closeCode: 1009,
    });
    expect(readAt(fragments, [], { maxMessageBytes: 1200 })).toHaveLength(1);
  });

  it("reads masked frames as a server, and refuses unmasked ones there", () => {
    const masked = encodeWebSocketFrame({
      fin: true,
      opcode: "text",
      payload: encoder.encode("hi"),
      mask: MASK,
    });
    const server = createWebSocketFrameReader({ role: "server" });
    expect(server.push(masked)).toEqual([{ type: "text", data: "hi" }]);
    expect(
      failureOf(() =>
        createWebSocketFrameReader({ role: "server" }).push(
          serverFrame({ opcode: 1, payload: encoder.encode("hi") }),
        ),
      ),
    ).toEqual(protocolError);
  });
});

describe("the opening handshake", () => {
  it("derives the accept value as RFC 6455 section 1.3 does", () => {
    expect(webSocketAccept("dGhlIHNhbXBsZSBub25jZQ==")).toBe("s3pPLMBiTxaQ9kYGzzhZRbK+xOo=");
  });

  const KEY = "dGhlIHNhbXBsZSBub25jZQ==";
  const head = (headers: ReadonlyArray<readonly [string, string]>): HttpResponseHead => ({
    version: "1.1",
    status: 101,
    reason: "Switching Protocols",
    headers,
  });
  const good = [
    ["upgrade", "WebSocket"],
    ["connection", "keep-alive, Upgrade"],
    ["sec-websocket-accept", "s3pPLMBiTxaQ9kYGzzhZRbK+xOo="],
  ] as const;

  it("accepts a good answer and the protocol it picked from those offered", () => {
    expect(checkWebSocketHandshake(head(good), KEY, [])).toEqual({ protocol: undefined });
    // Upgrade is an ASCII case-insensitive match for "websocket" (RFC 6455 section 4.1).
    expect(
      checkWebSocketHandshake(head([["upgrade", "WEBSOCKET"], good[1], good[2]]), KEY, []),
    ).toEqual({
      protocol: undefined,
    });
    expect(
      checkWebSocketHandshake(head([...good, ["sec-websocket-protocol", "t3"]]), KEY, ["a", "t3"]),
    ).toEqual({ protocol: "t3" });
  });

  it.each([
    ["another accept value", head([good[0], good[1], ["sec-websocket-accept", "x"]]), []],
    ["no accept value", head([good[0], good[1]]), []],
    ["two accept values", head([...good, good[2]]), []],
    ["no upgrade to websocket", head([["upgrade", "h2c"], good[1], good[2]]), []],
    ["no upgrade in connection", head([good[0], ["connection", "keep-alive"], good[2]]), []],
    [
      "an extension nobody offered",
      head([...good, ["sec-websocket-extensions", "permessage-deflate"]]),
      [],
    ],
    ["a protocol nobody offered", head([...good, ["sec-websocket-protocol", "b"]]), ["a"]],
    ["a protocol when none was offered", head([...good, ["sec-websocket-protocol", "a"]]), []],
    ["two protocols", head([...good, ["sec-websocket-protocol", "a, b"]]), ["a", "b"]],
    ["a status other than 101", { ...head(good), status: 200 }, []],
    ["any extension at all", head([...good, ["sec-websocket-extensions", "x-other"]]), []],
    [
      "the accept value in another case",
      head([
        good[0],
        good[1],
        ["sec-websocket-accept", "s3pPLMBiTxaQ9kYGzzhZRbK+xOo=".toLowerCase()],
      ]),
      [],
    ],
    [
      "websocket followed by another protocol",
      head([["upgrade", "websocket, foo"], good[1], good[2]]),
      [],
    ],
    [
      "another protocol followed by websocket",
      head([["upgrade", "foo, websocket"], good[1], good[2]]),
      [],
    ],
    [
      "websocket named twice",
      head([["upgrade", "websocket"], ["upgrade", "websocket"], good[1], good[2]]),
      [],
    ],
    [
      "an upgrade token with a no-break space",
      head([["upgrade", "websocket\u00a0"], good[1], good[2]]),
      [],
    ],
  ] as const)("refuses %s", (_name, answer, offered) => {
    expect(failureOf(() => checkWebSocketHandshake(answer, KEY, offered))).toEqual({
      reason: "handshake_failed",
      closeCode: undefined,
    });
  });
});

describe("opcodes", () => {
  it("names every opcode it encodes", () => {
    const opcodes: ReadonlyArray<WebSocketOpcode> = [
      "continuation",
      "text",
      "binary",
      "close",
      "ping",
      "pong",
    ];
    expect(
      opcodes.map(
        (opcode) =>
          (encodeWebSocketFrame({ fin: true, opcode, payload: new Uint8Array(0), mask: MASK })[0] ??
            0) & 0x0f,
      ),
    ).toEqual([0, 1, 2, 8, 9, 10]);
  });
});

/** A 64-bit frame length field, big-endian, for a length below 2 ** 32. */
const lengthField = (length: number) => [
  0,
  0,
  0,
  0,
  (length >>> 24) & 0xff,
  (length >>> 16) & 0xff,
  (length >>> 8) & 0xff,
  length & 0xff,
];

describe("what a server can make the frame reader hold", () => {
  it("holds no more than the bytes that have arrived, whatever length a header declares", () => {
    const reader = createWebSocketFrameReader({ role: "client" });
    const before = process.memoryUsage().arrayBuffers;
    // A 60 MiB binary frame's header, with no payload behind it.
    reader.push(Uint8Array.of(0x82, 127, 0, 0, 0, 0, 0x03, 0xc0, 0, 0));
    expect(process.memoryUsage().arrayBuffers - before).toBeLessThan(1024 * 1024);
  });

  it("copies three equal fragments' payload in once, and once more across the two growths they take", () => {
    const part = new Uint8Array(10_000).fill(5);
    const input = joined(
      serverFrame({ opcode: 2, fin: false, payload: part }),
      serverFrame({ opcode: 0, fin: false, payload: part }),
      serverFrame({ opcode: 0, payload: part }),
    );
    // In once as each piece arrives; the second fragment's growth copies the first, and the final one's copies the first two, so the growths copy the payload once more; the frame headers add a few bytes each.
    const { result: events } = countCopies(2 * 3 * part.length + 64, () =>
      createWebSocketFrameReader({ role: "client" }).push(input),
    );
    expect(events).toMatchObject([{ type: "binary" }]);
  });

  it("counts no control frame against the message bound", () => {
    const events = createWebSocketFrameReader({ role: "client", maxMessageBytes: 10 }).push(
      joined(
        serverFrame({ opcode: 2, fin: false, payload: new Uint8Array(8) }),
        serverFrame({ opcode: 9, payload: new Uint8Array(5) }),
        serverFrame({ opcode: 0, payload: new Uint8Array(2) }),
      ),
    );
    expect(events.map((event) => event.type)).toEqual(["ping", "binary"]);
  });

  it.each([
    ["maxFrameBytes", 1.5],
    ["maxFrameBytes", Number.NaN],
    ["maxMessageBytes", -1],
    ["maxMessageBytes", Number.POSITIVE_INFINITY],
  ])("refuses %s of %d", (name, value) => {
    expect(failureOf(() => createWebSocketFrameReader({ role: "client", [name]: value }))).toEqual({
      reason: "invalid_input",
      closeCode: undefined,
    });
  });
});

describe("how much the frame reader holds for a message", () => {
  it.each([
    ["a client", "client"],
    ["a server", "server"],
  ] as const)(
    "as %s, keeps no view of a read once push returns, so a read never stays pinned",
    (_name, role) => {
      const reader = createWebSocketFrameReader({ role, maxMessageBytes: 1024 });
      const frame = (first: number, payload: number) => {
        const masked = role === "server";
        const bytes = masked
          ? encodeWebSocketFrame({
              fin: (first & 0x80) !== 0,
              opcode: (first & 0x0f) === 2 ? "binary" : "continuation",
              payload: Uint8Array.of(payload),
              mask: MASK,
            })
          : Uint8Array.of(first, 1, payload);
        // Each read is a large buffer of which the frame takes a few bytes, as a mux record can be.
        const buffer = new ArrayBuffer(60_000);
        new Uint8Array(buffer).set(bytes);
        const events = reader.push(new Uint8Array(buffer, 0, bytes.length));
        // Detaching the read's buffer empties any view of it the reader kept.
        buffer.transfer();
        return events;
      };
      frame(0x02, 0x61);
      for (let index = 0; index < 256; index += 1) frame(0x00, 0x62);
      const [message] = frame(0x80, 0x63);
      if (message?.type !== "binary") throw new Error("no message");
      expect([...message.data]).toEqual([0x61, ...new Array<number>(256).fill(0x62), 0x63]);
      // The message's bytes live in a buffer of their own, sized near their count.
      expect(message.data.buffer.byteLength).toBeLessThanOrEqual(2 * 258 + 64);
    },
  );

  it("keeps no view of a read for a pong either", () => {
    const reader = createWebSocketFrameReader({ role: "client" });
    const buffer = new ArrayBuffer(60_000);
    new Uint8Array(buffer).set([0x8a, 2, 7, 8]);
    const [pong] = reader.push(new Uint8Array(buffer, 0, 4));
    buffer.transfer();
    expect(pong).toEqual({ type: "pong", data: Uint8Array.of(7, 8) });
  });

  it.each([
    ["one frame read a byte at a time", false],
    ["one-byte fragments", true],
  ])(
    "grows the message buffer by doubling for %s, copying each byte under three times",
    (_name, fragmented) => {
      const reader = createWebSocketFrameReader({ role: "client" });
      // One past a power of two is the worst case: the last growth copies just under the whole payload and the doublings before it as much again, so a copy more per byte cannot hide under the bound.
      const total = 64 * 1024 + 1;
      // The header bytes go through `set` too, two to ten per frame; the payload goes in once, and each growth copies what was held, which at least doubles each time, so the growths copy under twice the payload.
      const headers = fragmented ? 2 * total : 10;
      countCopies(headers + 3 * total, () => {
        if (fragmented) {
          reader.push(Uint8Array.of(0x02, 1, 0));
          for (let index = 1; index < total - 1; index += 1)
            reader.push(Uint8Array.of(0x00, 1, index & 0xff));
          expect(reader.push(Uint8Array.of(0x80, 1, 0))).toMatchObject([{ type: "binary" }]);
        } else {
          reader.push(Uint8Array.of(0x82, 127, ...lengthField(total)));
          for (let index = 0; index < total; index += 1) reader.push(Uint8Array.of(index & 0xff));
        }
      });
    },
  );

  it("grows the message buffer by doubling, copying each byte under three times at a larger size", () => {
    const reader = createWebSocketFrameReader({ role: "client" });
    const total = 256 * 1024 + 1;
    reader.push(Uint8Array.of(0x82, 127, ...lengthField(total)));
    // One copy in as each byte arrives, plus under two more per byte across all the doublings.
    countCopies(3 * total + 64, () => {
      for (let index = 0; index < total; index += 1) reader.push(Uint8Array.of(index & 0xff));
    });
  });
});

describe("masking", () => {
  it("masks with work that does not grow per byte in iterator or DataView calls", () => {
    // The calls one frame costs, at two payload sizes: per-byte calls would differ by the sizes' difference.
    const callsFor = (size: number) => {
      const entries = vi.spyOn(Uint8Array.prototype, "entries");
      const getUint8 = vi.spyOn(DataView.prototype, "getUint8");
      try {
        const frame = encodeWebSocketFrame({
          fin: true,
          opcode: "binary",
          payload: new Uint8Array(size).fill(0x61),
          mask: MASK,
        });
        expect(createWebSocketFrameReader({ role: "server" }).push(frame)).toMatchObject([
          { type: "binary" },
        ]);
        return entries.mock.calls.length + getUint8.mock.calls.length;
      } finally {
        entries.mockRestore();
        getUint8.mockRestore();
      }
    };
    expect(callsFor(64 * 1024)).toBe(callsFor(1024));
  });
});

describe("the size of what a message is delivered in", () => {
  it("delivers each one-byte message in a buffer of its own size, many to a read", () => {
    const reader = createWebSocketFrameReader({ role: "client" });
    const count = 4096;
    const read = new Uint8Array(3 * count);
    for (let index = 0; index < count; index += 1) read.set([0x82, 1, index & 0xff], 3 * index);
    const events = reader.push(read);
    expect(events).toHaveLength(count);
    for (const event of events) {
      if (event.type !== "binary") throw new Error("not binary");
      expect(event.data.buffer.byteLength).toBe(1);
    }
  });

  it.each([
    ["one byte then an empty final frame", [0x02, 1, 9, 0x80, 0], 1],
    ["two one-byte fragments", [0x02, 1, 9, 0x80, 1, 8], 2],
    ["an empty first frame then one byte", [0x02, 0, 0x80, 1, 9], 1],
  ])(
    "delivers a small fragmented message, %s, in a buffer within twice its bytes",
    (_name, wire, counted) => {
      const reader = createWebSocketFrameReader({ role: "client" });
      const count = 512;
      const read = new Uint8Array(wire.length * count);
      for (let index = 0; index < count; index += 1) read.set(wire, wire.length * index);
      const events = reader.push(read);
      expect(events).toHaveLength(count);
      for (const event of events) {
        if (event.type !== "binary") throw new Error("not binary");
        expect(event.data.length).toBe(counted);
        expect(event.data.buffer.byteLength).toBeLessThanOrEqual(2 * counted);
      }
    },
  );

  it("delivers a single frame read in pieces in a buffer of exactly its size", () => {
    const reader = createWebSocketFrameReader({ role: "client" });
    const size = 1024 * 1024 + 1;
    const frame = encodeWebSocketFrame({
      fin: true,
      opcode: "binary",
      payload: new Uint8Array(size).fill(3),
    });
    const events: Array<WebSocketEvent> = [];
    for (let at = 0; at < frame.length; at += 16 * 1024)
      events.push(...reader.push(frame.slice(at, at + 16 * 1024)));
    const [message] = events;
    if (message?.type !== "binary") throw new Error("no message");
    expect(message.data.length).toBe(size);
    expect(message.data.buffer.byteLength).toBe(size);
  });

  it.each([1000, 4096, 65_537])(
    "accepts a message of exactly a bound of %i bytes in two fragments, its buffer within the bound",
    (bound) => {
      const reader = createWebSocketFrameReader({ role: "client", maxMessageBytes: bound });
      const half = Math.floor(bound / 2);
      reader.push(
        encodeWebSocketFrame({
          fin: false,
          opcode: "binary",
          payload: new Uint8Array(half).fill(7),
        }),
      );
      const [message] = reader.push(
        encodeWebSocketFrame({
          fin: true,
          opcode: "continuation",
          payload: new Uint8Array(bound - half).fill(7),
        }),
      );
      if (message?.type !== "binary") throw new Error("no message");
      expect(message.data.length).toBe(bound);
      expect(message.data.buffer.byteLength).toBeLessThanOrEqual(bound);
    },
  );

  it("keeps a middle fragment's doubling within the bound, so the delivered backing stays within it", () => {
    // 300 then 300 hold 600; a third 300 would double that to 1200, past a bound of 1000.
    const reader = createWebSocketFrameReader({ role: "client", maxMessageBytes: 1000 });
    for (const [fin, opcode, size] of [
      [false, "binary", 300],
      [false, "continuation", 300],
      [false, "continuation", 300],
    ] as const) {
      reader.push(encodeWebSocketFrame({ fin, opcode, payload: new Uint8Array(size).fill(1) }));
    }
    const [message] = reader.push(
      encodeWebSocketFrame({
        fin: true,
        opcode: "continuation",
        payload: new Uint8Array(100).fill(2),
      }),
    );
    if (message?.type !== "binary") throw new Error("no message");
    expect(message.data.length).toBe(1000);
    expect(message.data.buffer.byteLength).toBeLessThanOrEqual(1000);
  });

  it("keeps a fragment's growth within the bound even when doubling would pass it", () => {
    // 600 bytes would double to 1024, past a bound of 1000.
    const reader = createWebSocketFrameReader({ role: "client", maxMessageBytes: 1000 });
    reader.push(
      encodeWebSocketFrame({ fin: false, opcode: "binary", payload: new Uint8Array(600).fill(1) }),
    );
    const [message] = reader.push(
      encodeWebSocketFrame({
        fin: true,
        opcode: "continuation",
        payload: new Uint8Array(400).fill(2),
      }),
    );
    if (message?.type !== "binary") throw new Error("no message");
    expect(message.data.length).toBe(1000);
    expect(message.data.buffer.byteLength).toBeLessThanOrEqual(1000);
  });

  it.each([1000, 65_537])(
    "refuses a message one byte over a bound of %i from the last frame's header alone",
    (bound) => {
      const reader = createWebSocketFrameReader({ role: "client", maxMessageBytes: bound });
      const half = Math.floor(bound / 2);
      reader.push(
        encodeWebSocketFrame({ fin: false, opcode: "binary", payload: new Uint8Array(half) }),
      );
      const last = encodeWebSocketFrame({
        fin: true,
        opcode: "continuation",
        payload: new Uint8Array(bound - half + 1),
      });
      expect(failureOf(() => reader.push(last.subarray(0, 4)))).toEqual({
        reason: "message_too_big",
        closeCode: 1009,
      });
    },
  );
});

describe("unmasking as a server", () => {
  it("unmasks a fragmented message with a ping between its parts at every two-cut split", () => {
    const mask = (seed: number) => Uint8Array.of(seed, seed + 1, seed + 2, seed + 3);
    const text = "the quick brown fox jumps over";
    const whole = joined(
      encodeWebSocketFrame({
        fin: false,
        opcode: "text",
        payload: encoder.encode(text.slice(0, 7)),
        mask: mask(9),
      }),
      encodeWebSocketFrame({
        fin: true,
        opcode: "ping",
        payload: encoder.encode("hello"),
        mask: mask(40),
      }),
      encodeWebSocketFrame({
        fin: true,
        opcode: "continuation",
        payload: encoder.encode(text.slice(7)),
        mask: mask(77),
      }),
    );
    for (let first = 0; first <= whole.length; first += 1) {
      for (let second = first; second <= whole.length; second += 1) {
        const reader = createWebSocketFrameReader({ role: "server" });
        const events = [
          whole.slice(0, first),
          whole.slice(first, second),
          whole.slice(second),
        ].flatMap((chunk) => [...reader.push(chunk)]);
        expect(events).toEqual([
          { type: "ping", data: encoder.encode("hello") },
          { type: "text", data: text },
        ]);
      }
    }
  });
});
