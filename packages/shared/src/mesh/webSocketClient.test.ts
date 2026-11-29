import { describe, expect, it } from "@effect/vitest";
import * as Schema from "effect/Schema";
import { vi } from "vite-plus/test";

import { type ByteStream, MeshByteStreamError } from "./byteStream.ts";
import {
  buildHttpResponseHead,
  createHttpRequestParser,
  httpHeaderValues,
  type HttpRequestHead,
  MeshHttpError,
} from "./http1.ts";
import { meshChannelPair, readAll } from "./meshStreams.testkit.ts";
import { meshOriginFor } from "./origin.ts";
import {
  createWebSocketFrameReader,
  encodeWebSocketFrame,
  MeshWebSocketError,
  type WebSocketEvent,
  webSocketAccept,
} from "./webSocket.ts";
import { sendMeshHttpRequest } from "./httpClient.ts";
import { connectMeshWebSocket } from "./webSocketClient.ts";

const encoder = new TextEncoder();
const FINGERPRINT = "abcdefghijklmnopqrstuvwxyz234567";
const URL_ = `${meshOriginFor(FINGERPRINT)}/ws?v=1`;
const isMeshWebSocketError = Schema.is(MeshWebSocketError);
const isMeshHttpError = Schema.is(MeshHttpError);
const isMeshByteStreamError = Schema.is(MeshByteStreamError);

const failureOf = (promise: Promise<unknown>) =>
  promise.then(
    () => "no error",
    (error: unknown) =>
      isMeshWebSocketError(error) ? { reason: error.reason, closeCode: error.closeCode } : error,
  );

/** A counter as the random source, so each draw is distinct and the test knows every byte. */
function countingRandom() {
  let next = 1;
  const draws: Array<Uint8Array> = [];
  return {
    draws,
    random: (length: number) => {
      const out = Uint8Array.from({ length }, () => next++ & 0xff);
      draws.push(out);
      return out;
    },
  };
}

/** The server end: it reads the handshake, then frames as a server does, unmasking the client's. */
function server(far: ByteStream) {
  const reader = createWebSocketFrameReader({ role: "server" });
  const pending: Array<WebSocketEvent> = [];
  const frames: Array<Uint8Array> = [];
  return {
    frames,
    async handshake(answer?: (request: HttpRequestHead) => Uint8Array) {
      const parser = createHttpRequestParser({});
      while (true) {
        const chunk = await far.read();
        if (chunk === undefined) throw new Error("no handshake");
        for (const event of parser.push(chunk)) {
          if (event.type !== "head") continue;
          const key = httpHeaderValues(event.head.headers, "sec-websocket-key")[0] ?? "";
          await far.write(
            answer?.(event.head) ??
              buildHttpResponseHead({
                status: 101,
                reason: "Switching Protocols",
                headers: [
                  ["upgrade", "websocket"],
                  ["connection", "Upgrade"],
                  ["sec-websocket-accept", webSocketAccept(key)],
                  ...(httpHeaderValues(event.head.headers, "sec-websocket-protocol").length > 0
                    ? [["sec-websocket-protocol", "t3"] as const]
                    : []),
                ],
                framing: { type: "none" },
              }),
          );
          return event.head;
        }
      }
    },
    /** The next frame's event from the client; `undefined` when the client ended. */
    async next(): Promise<WebSocketEvent | undefined> {
      while (pending.length === 0) {
        const chunk = await far.read();
        if (chunk === undefined) return undefined;
        frames.push(chunk);
        pending.push(...reader.push(chunk));
      }
      return pending.shift();
    },
    send: (frame: Parameters<typeof encodeWebSocketFrame>[0]) =>
      far.write(encodeWebSocketFrame(frame)),
    /** How the client left the stream: ended, or reset. */
    async outcome() {
      try {
        while (true) {
          const chunk = await far.read();
          if (chunk === undefined) return "ended";
          frames.push(chunk);
        }
      } catch (error) {
        return isMeshByteStreamError(error) ? error.reason : error;
      }
    },
  };
}

async function connected(
  options: { readonly protocols?: ReadonlyArray<string>; readonly maxMessageBytes?: number } = {},
) {
  const link = meshChannelPair();
  const { stream } = link.open();
  const source = countingRandom();
  const far = link.accepted().then(server);
  const handshake = far.then((end) => end.handshake());
  const socket = await connectMeshWebSocket(stream, {
    url: URL_,
    random: source.random,
    headers: [["authorization", "Bearer t"]],
    ...options,
  });
  return { socket, far: await far, request: await handshake, source, link };
}

describe("a WebSocket client over a byte stream", () => {
  it("sends the opening handshake to the mesh origin and takes the protocol picked", async () => {
    const { socket, request, source } = await connected({ protocols: ["t3", "other"] });
    expect(socket.protocol).toBe("t3");
    expect(request.target).toBe("/ws?v=1");
    expect(request.headers).toEqual([
      ["host", `${FINGERPRINT}.t3-mesh.invalid`],
      ["authorization", "Bearer t"],
      ["sec-websocket-key", btoa(String.fromCharCode(...(source.draws[0] ?? [])))],
      ["sec-websocket-version", "13"],
      ["sec-websocket-protocol", "t3, other"],
      ["connection", "Upgrade"],
      ["upgrade", "websocket"],
    ]);
    expect(source.draws[0]).toHaveLength(16);
  });

  it("masks every frame with a fresh key from the random source", async () => {
    const { socket, far, source } = await connected();
    await socket.send("one");
    await socket.send(Uint8Array.of(1, 2));
    await socket.ping(Uint8Array.of(9));
    expect(await far.next()).toEqual({ type: "text", data: "one" });
    expect(await far.next()).toEqual({ type: "binary", data: Uint8Array.of(1, 2) });
    expect(await far.next()).toEqual({ type: "ping", data: Uint8Array.of(9) });
    const keys = far.frames.map((frame) => [...frame.subarray(2, 6)]);
    expect(keys).toEqual(source.draws.slice(1).map((draw) => [...draw]));
    expect(new Set(keys.map(String)).size).toBe(keys.length);
  });

  it("splits a large message into masked fragments the server reassembles", async () => {
    const link = meshChannelPair();
    const { stream } = link.open();
    const source = countingRandom();
    const far = link.accepted().then(server);
    void far.then((end) => end.handshake());
    const socket = await connectMeshWebSocket(stream, {
      url: URL_,
      random: source.random,
      fragmentBytes: 1000,
    });
    const text = "x".repeat(2500);
    await socket.send(text);
    const end = await far;
    expect(await end.next()).toEqual({ type: "text", data: text });
    expect(end.frames.length).toBeGreaterThanOrEqual(3);
  });

  it("reassembles fragments and answers a ping between them with the same payload", async () => {
    const { socket, far } = await connected();
    await far.send({ fin: false, opcode: "text", payload: encoder.encode("he") });
    await far.send({ fin: true, opcode: "ping", payload: Uint8Array.of(4, 2) });
    await far.send({ fin: true, opcode: "continuation", payload: encoder.encode("llo") });
    expect(await socket.receive()).toEqual({ type: "text", data: "hello" });
    expect(await far.next()).toEqual({ type: "pong", data: Uint8Array.of(4, 2) });
  });

  it("completes a close it starts: sends its code, waits for the echo, then ends", async () => {
    const { socket, far } = await connected();
    const closing = socket.close(1000, "bye");
    expect(await far.next()).toEqual({ type: "close", code: 1000, reason: "bye" });
    // A message the server sent before it saw the close still arrives, then the echo ends it.
    await far.send({ fin: true, opcode: "text", payload: encoder.encode("late") });
    await far.send({ fin: true, opcode: "close", payload: Uint8Array.of(0x03, 0xe8) });
    expect(await closing).toEqual({ type: "close", code: 1000, reason: "", clean: true });
    expect(await far.outcome()).toBe("ended");
    expect(await failureOf(socket.send("after"))).toEqual({
      reason: "invalid_input",
      closeCode: undefined,
    });
    expect(await socket.receive()).toEqual({ type: "close", code: 1000, reason: "", clean: true });
  });

  it("echoes a close the server starts and reports it", async () => {
    const { socket, far } = await connected();
    await far.send({
      fin: true,
      opcode: "close",
      payload: Uint8Array.of(0x03, 0xe9, ...encoder.encode("away")),
    });
    expect(await socket.receive()).toEqual({
      type: "close",
      code: 1001,
      reason: "away",
      clean: true,
    });
    expect(await far.next()).toEqual({ type: "close", code: 1001, reason: "" });
    expect(await far.outcome()).toBe("ended");
  });

  it("reports a close with no status as 1005, and a stream that ends without one as 1006", async () => {
    const first = await connected();
    await first.far.send({ fin: true, opcode: "close", payload: new Uint8Array(0) });
    expect(await first.socket.receive()).toEqual({
      type: "close",
      code: 1005,
      reason: "",
      clean: true,
    });
    expect(await first.far.next()).toEqual({ type: "close", code: undefined, reason: "" });

    const link = meshChannelPair();
    const { stream } = link.open();
    const far = link.accepted();
    void far.then((end) =>
      server(end)
        .handshake()
        .then(() => end.end()),
    );
    const socket = await connectMeshWebSocket(stream, {
      url: URL_,
      random: countingRandom().random,
    });
    expect(await socket.receive()).toEqual({ type: "close", code: 1006, reason: "", clean: false });
  });

  it.each([
    [
      "a masked frame",
      { fin: true, opcode: "text", payload: encoder.encode("x"), mask: Uint8Array.of(1, 2, 3, 4) },
      1002,
      "protocol_error",
    ],
    [
      "invalid UTF-8",
      { fin: true, opcode: "text", payload: Uint8Array.of(0xff) },
      1007,
      "invalid_payload",
    ],
    [
      "a message over the bound",
      { fin: true, opcode: "binary", payload: new Uint8Array(65) },
      1009,
      "message_too_big",
    ],
  ] as const)(
    "fails on %s: sends close with its code, then resets",
    async (_name, frame, code, reason) => {
      const link = meshChannelPair();
      const { stream } = link.open();
      const far = link.accepted().then(server);
      void far.then((end) => end.handshake());
      const socket = await connectMeshWebSocket(stream, {
        url: URL_,
        random: countingRandom().random,
        maxMessageBytes: 64,
      });
      const end = await far;
      // Reading already, as a server is: bytes a reset overtakes unread are gone.
      const closeFrame = end.next();
      await end.send(frame);
      expect(await failureOf(socket.receive())).toEqual({ reason, closeCode: code });
      expect(await closeFrame).toEqual({ type: "close", code, reason: "" });
      expect(await end.outcome()).toBe("reset_by_peer");
      expect(await failureOf(socket.receive())).toEqual({ reason, closeCode: code });
    },
  );

  it.each([
    ["a reserved code", 1005, ""],
    ["a code outside the ranges a client sends", 2000, ""],
    ["a protocol code only a failure sends", 1002, ""],
    ["a reason over 123 bytes", 1000, "x".repeat(124)],
  ])("refuses to close with %s", async (_name, code, reason) => {
    const { socket } = await connected();
    expect(await failureOf(socket.close(code, reason))).toEqual({
      reason: "invalid_input",
      closeCode: undefined,
    });
  });

  it("refuses a random source that gives the wrong length", async () => {
    const link = meshChannelPair();
    const { stream } = link.open();
    expect(
      await failureOf(connectMeshWebSocket(stream, { url: URL_, random: () => new Uint8Array(3) })),
    ).toEqual({ reason: "invalid_input", closeCode: undefined });
  });

  const refusals: ReadonlyArray<readonly [string, () => Uint8Array, "ended" | "reset_by_peer"]> = [
    // A whole refusal ends its stream as any whole response does.
    ...[403, 404, 503].map(
      (status) =>
        [
          `a ${status} answer`,
          () => encoder.encode(`HTTP/1.1 ${status} No\r\nContent-Length: 0\r\n\r\n`),
          "ended",
        ] as const,
    ),
    [
      "a wrong accept value",
      () =>
        encoder.encode(
          "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: x\r\n\r\n",
        ),
      "reset_by_peer",
    ],
  ];
  it.each(refusals)(
    "fails the handshake on %s and releases the stream",
    async (_name, answer, released) => {
      const link = meshChannelPair();
      const { stream } = link.open();
      const far = link.accepted().then(server);
      const outcome = far.then(async (end) => {
        await end.handshake(answer);
        return end.outcome();
      });
      expect(
        await failureOf(
          connectMeshWebSocket(stream, { url: URL_, random: countingRandom().random }),
        ),
      ).toEqual({
        reason: "handshake_failed",
        closeCode: undefined,
      });
      expect(await outcome).toBe(released);
    },
  );

  it.each([
    ["a sec-websocket-key", [["Sec-WebSocket-Key", "x"]]],
    ["a sec-websocket-extensions", [["sec-websocket-extensions", "permessage-deflate"]]],
    ["a sec-websocket-protocol", [["sec-websocket-protocol", "x"]]],
  ] as const)("refuses a caller's %s field", async (_name, headers) => {
    const link = meshChannelPair();
    const { stream } = link.open();
    expect(
      await failureOf(
        connectMeshWebSocket(stream, { url: URL_, random: countingRandom().random, headers }),
      ),
    ).toEqual({ reason: "invalid_input", closeCode: undefined });
  });

  it("delivers text in order with binary between", async () => {
    const { socket, far } = await connected();
    await far.send({ fin: true, opcode: "text", payload: encoder.encode("a") });
    await far.send({ fin: true, opcode: "binary", payload: Uint8Array.of(1) });
    await far.send({ fin: true, opcode: "pong", payload: Uint8Array.of(5) });
    expect(await socket.receive()).toEqual({ type: "text", data: "a" });
    expect(await socket.receive()).toEqual({ type: "binary", data: Uint8Array.of(1) });
    expect(await socket.receive()).toEqual({ type: "pong", data: Uint8Array.of(5) });
  });
});

describe("what the design asks of a page's channel socket", () => {
  it("draws every key from the source it is given, never from globalThis.crypto", async () => {
    // The channel's own handshake draws keys; the spy starts once it is done.
    const link = meshChannelPair();
    const { stream } = link.open();
    const far = link.accepted().then(server);
    void far.then((end) => end.handshake());
    const source = countingRandom();
    const platform = vi.spyOn(globalThis.crypto, "getRandomValues");
    try {
      const socket = await connectMeshWebSocket(stream, { url: URL_, random: source.random });
      const end = await far;
      await socket.send("one");
      await socket.ping();
      expect(await end.next()).toEqual({ type: "text", data: "one" });
      expect(await end.next()).toEqual({ type: "ping", data: new Uint8Array(0) });
      const closing = socket.close(1000, "");
      expect(await end.next()).toMatchObject({ type: "close", code: 1000 });
      await end.send({ fin: true, opcode: "close", payload: Uint8Array.of(0x03, 0xe8) });
      await closing;
      // The handshake key, then one mask per frame: text, ping and close.
      expect(source.draws.map((draw) => draw.length)).toEqual([16, 4, 4, 4]);
      expect(platform).not.toHaveBeenCalled();
    } finally {
      platform.mockRestore();
    }
  });

  it.each([4003, 4008, 4009])("closes with %i, a code a page may send", async (code) => {
    const { socket, far } = await connected();
    const closing = socket.close(code, "");
    expect(await far.next()).toEqual({ type: "close", code, reason: "" });
    await far.send({ fin: true, opcode: "close", payload: Uint8Array.of(code >> 8, code & 0xff) });
    expect(await closing).toEqual({ type: "close", code, reason: "", clean: true });
  });

  it.each([1002, 1003, 1008, 1009])("reports a responder's close with %i", async (code) => {
    const { socket, far } = await connected();
    await far.send({ fin: true, opcode: "close", payload: Uint8Array.of(code >> 8, code & 0xff) });
    expect(await socket.receive()).toEqual({ type: "close", code, reason: "", clean: true });
  });

  it("bounds a message at one whole record, 2 + 65,535 bytes, when set to", async () => {
    const RECORD = 2 + 65_535;
    const fits = await connected({ maxMessageBytes: RECORD });
    await fits.far.send({ fin: true, opcode: "binary", payload: new Uint8Array(RECORD) });
    expect(await fits.socket.receive()).toMatchObject({ type: "binary" });
    const over = await connected({ maxMessageBytes: RECORD });
    await over.far.send({ fin: true, opcode: "binary", payload: new Uint8Array(RECORD + 1) });
    expect(await failureOf(over.socket.receive())).toEqual({
      reason: "message_too_big",
      closeCode: 1009,
    });
  });
});

/** A random source that works until `breakFrom` draws have been made, then throws or misbehaves. */
function breakingRandom(how: "throw" | "short") {
  const source = countingRandom();
  const state = { breakFrom: Number.POSITIVE_INFINITY };
  return {
    state,
    random: (length: number) => {
      if (source.draws.length >= state.breakFrom) {
        if (how === "throw") throw new Error("no entropy");
        return new Uint8Array(length - 1);
      }
      return source.random(length);
    },
    draws: source.draws,
  };
}

async function connectWith(
  random: (length: number) => Uint8Array,
  options: { readonly fragmentBytes?: number } = {},
) {
  const link = meshChannelPair();
  const { stream } = link.open();
  const far = link.accepted().then(server);
  void far.then((end) => end.handshake());
  const socket = await connectMeshWebSocket(stream, { url: URL_, random, ...options });
  return { socket, far: await far };
}

describe("the WebSocket client when its source, server or caller fails", () => {
  it.each(["throw", "short"] as const)(
    "fails the connection, with nothing of the message on the wire, when the random source fails (%s) mid-message",
    async (how) => {
      const source = breakingRandom(how);
      const { socket, far } = await connectWith(source.random, { fragmentBytes: 1 });
      source.state.breakFrom = source.draws.length + 2;
      expect(await failureOf(socket.send("abcd"))).toEqual({
        reason: "random_failed",
        closeCode: undefined,
      });
      expect(await failureOf(socket.send("z"))).toEqual({
        reason: "invalid_input",
        closeCode: undefined,
      });
      expect(await far.outcome()).toBe("reset_by_peer");
      expect(far.frames).toEqual([]);
    },
  );

  it("fails the connection when the random source fails on a pong", async () => {
    const source = breakingRandom("throw");
    const { socket, far } = await connectWith(source.random);
    source.state.breakFrom = source.draws.length;
    await far.send({ fin: true, opcode: "ping", payload: Uint8Array.of(1) });
    expect(await failureOf(socket.receive())).toEqual({
      reason: "random_failed",
      closeCode: undefined,
    });
    expect(await far.outcome()).toBe("reset_by_peer");
  });

  it("resets the stream on a protocol failure even when the close frame cannot be masked", async () => {
    const source = breakingRandom("throw");
    const { socket, far } = await connectWith(source.random);
    source.state.breakFrom = source.draws.length;
    await far.send({ fin: true, opcode: "text", payload: Uint8Array.of(0xff) });
    expect(await failureOf(socket.receive())).toEqual({
      reason: "invalid_payload",
      closeCode: 1007,
    });
    expect(await far.outcome()).toBe("reset_by_peer");
  });

  it("bounds a close the server never answers by the signal it is given", async () => {
    const { socket, far } = await connected();
    const controller = new AbortController();
    const closing = socket.close(1000, "", { signal: controller.signal });
    expect(await far.next()).toMatchObject({ type: "close", code: 1000 });
    controller.abort();
    expect(await closing).toEqual({ type: "close", code: 1006, reason: "", clean: false });
    expect(await far.outcome()).toBe("reset_by_peer");
  });

  it("bounds a close by its signal when it is aborted after the close frame is out", async () => {
    const { socket, far, link } = await connected();
    const controller = new AbortController();
    let sent: () => void = () => {};
    const written = new Promise<void>((resolve) => (sent = resolve));
    const closing = socket.close(1000, "", { signal: controller.signal });
    void far.next().then(() => sent());
    await written;
    // The frame has reached the server, so close is now waiting on its answer alone.
    await link.drain();
    controller.abort();
    expect(await closing).toEqual({ type: "close", code: 1006, reason: "", clean: false });
    expect(await far.outcome()).toBe("reset_by_peer");
  });

  it("ends a close at once on a signal already aborted, sending nothing", async () => {
    const { socket, far } = await connected();
    const controller = new AbortController();
    controller.abort();
    expect(await socket.close(1000, "", { signal: controller.signal })).toEqual({
      type: "close",
      code: 1006,
      reason: "",
      clean: false,
    });
    expect(await far.outcome()).toBe("reset_by_peer");
    expect(far.frames).toEqual([]);
  });

  it("resolves a close when the stream ends without the server's close", async () => {
    const link = meshChannelPair();
    const { stream } = link.open();
    const farStream = link.accepted();
    const far = farStream.then(server);
    void far.then((end) => end.handshake());
    const socket = await connectMeshWebSocket(stream, {
      url: URL_,
      random: countingRandom().random,
    });
    const closing = socket.close(1000, "");
    const end = await far;
    expect(await end.next()).toMatchObject({ type: "close" });
    await (await farStream).end();
    expect(await closing).toEqual({ type: "close", code: 1006, reason: "", clean: false });
  });

  it("takes its abort listener off the signal when the server refuses the upgrade", async () => {
    const link = meshChannelPair();
    const { stream } = link.open();
    void link.accepted().then(async (far) => {
      await server(far).handshake(() =>
        encoder.encode("HTTP/1.1 403 Forbidden\r\nContent-Length: 2\r\n\r\nno"),
      );
      await far.end();
    });
    const listeners = new Set<() => void>();
    const signal = {
      aborted: false,
      addEventListener: (_type: "abort", listener: () => void) => listeners.add(listener),
      removeEventListener: (_type: "abort", listener: () => void) => listeners.delete(listener),
    };
    expect(
      await failureOf(
        connectMeshWebSocket(stream, { url: URL_, random: countingRandom().random, signal }),
      ),
    ).toEqual({
      reason: "handshake_failed",
      closeCode: undefined,
    });
    expect(listeners.size).toBe(0);
  });

  it("refuses a close reason past 123 bytes without closing, and takes one of 123", async () => {
    const { socket, far } = await connected();
    expect(await failureOf(socket.close(1000, "x".repeat(124)))).toEqual({
      reason: "invalid_input",
      closeCode: undefined,
    });
    await socket.send("still open");
    expect(await far.next()).toEqual({ type: "text", data: "still open" });
    const closing = socket.close(1000, "y".repeat(123));
    expect(await far.next()).toEqual({ type: "close", code: 1000, reason: "y".repeat(123) });
    await far.send({ fin: true, opcode: "close", payload: Uint8Array.of(0x03, 0xe8) });
    expect(await closing).toMatchObject({ clean: true });
  });

  it.each([
    ["maxFrameBytes", 1.5],
    ["maxMessageBytes", Number.NaN],
  ])(
    "refuses %s of %d before anything is sent, leaving the stream the caller's",
    async (name, value) => {
      const link = meshChannelPair();
      const { stream } = link.open();
      expect(
        await failureOf(
          connectMeshWebSocket(stream, {
            url: URL_,
            random: countingRandom().random,
            [name]: value,
          }),
        ),
      ).toEqual({ reason: "invalid_input", closeCode: undefined });
      await stream.write(encoder.encode("mine"));
      await stream.end();
      const far = await link.accepted();
      expect(new TextDecoder().decode(await readAll(far))).toBe("mine");
    },
  );
});

describe("the WebSocket client's edges", () => {
  it("lets go of close()'s signal once the close has resolved", async () => {
    const { socket, far } = await connected();
    const listeners = new Set<() => void>();
    const signal = {
      aborted: false,
      addEventListener: (_type: "abort", listener: () => void) => void listeners.add(listener),
      removeEventListener: (_type: "abort", listener: () => void) =>
        void listeners.delete(listener),
    };
    const closing = socket.close(1000, "", { signal });
    expect(await far.next()).toMatchObject({ type: "close" });
    expect(listeners.size).toBe(1);
    await far.send({ fin: true, opcode: "close", payload: Uint8Array.of(0x03, 0xe8) });
    expect(await closing).toMatchObject({ clean: true });
    expect(listeners.size).toBe(0);
  });

  it("fails a connect whose key draw throws as random_failed, before anything is sent", async () => {
    const link = meshChannelPair();
    const { stream } = link.open();
    expect(
      await failureOf(
        connectMeshWebSocket(stream, {
          url: URL_,
          random: () => {
            throw new Error("no entropy");
          },
        }),
      ),
    ).toEqual({ reason: "random_failed", closeCode: undefined });
    await stream.end();
    expect([...(await readAll(await link.accepted()))]).toEqual([]);
  });

  it.each(["websocket, foo", "foo, websocket"])(
    "refuses a 101 whose Upgrade is %s",
    async (upgrade) => {
      const link = meshChannelPair();
      const { stream } = link.open();
      void link.accepted().then((far) =>
        server(far).handshake((request) =>
          buildHttpResponseHead({
            status: 101,
            reason: "Switching Protocols",
            headers: [
              ["upgrade", upgrade],
              ["connection", "Upgrade"],
              [
                "sec-websocket-accept",
                webSocketAccept(httpHeaderValues(request.headers, "sec-websocket-key")[0] ?? ""),
              ],
            ],
            framing: { type: "none" },
          }),
        ),
      );
      expect(
        await failureOf(
          connectMeshWebSocket(stream, { url: URL_, random: countingRandom().random }),
        ),
      ).toMatchObject({
        reason: "handshake_failed",
      });
    },
  );

  it("resets the stream on a protocol failure while a send waits for credit the server withholds", async () => {
    const resets: Array<string> = [];
    let id = 0;
    const parser = createHttpRequestParser({});
    const link: ReturnType<typeof meshChannelPair> = meshChannelPair({
      accept: (streamId) => {
        id = streamId;
        return {
          data: (data) => {
            for (const event of parser.push(data)) {
              if (event.type !== "head") continue;
              // Only the handshake's bytes are taken, so the window for later frames never reopens.
              link.responder.consume(id, data.length);
              const key = httpHeaderValues(event.head.headers, "sec-websocket-key")[0] ?? "";
              link.responder.send(
                id,
                buildHttpResponseHead({
                  status: 101,
                  reason: "Switching Protocols",
                  headers: [
                    ["upgrade", "websocket"],
                    ["connection", "Upgrade"],
                    ["sec-websocket-accept", webSocketAccept(key)],
                  ],
                  framing: { type: "none" },
                }),
              );
            }
          },
          end: () => {},
          reset: (code) => void resets.push(code),
          credit: () => {},
        };
      },
    });
    const { stream } = link.open();
    const socket = await connectMeshWebSocket(stream, {
      url: URL_,
      random: countingRandom().random,
    });
    void socket.send(new Uint8Array(1024 * 1024)).catch(() => {});
    await link.drain();
    // A masked frame from the server is a protocol error (RFC 6455 section 5.1).
    link.responder.send(
      id,
      encodeWebSocketFrame({
        fin: true,
        opcode: "text",
        payload: encoder.encode("x"),
        mask: Uint8Array.of(1, 2, 3, 4),
      }),
    );
    expect(await failureOf(socket.receive())).toEqual({
      reason: "protocol_error",
      closeCode: 1002,
    });
    await link.drain();
    expect(resets).toEqual(["cancel"]);
  });
});

describe("why a connect failed", () => {
  // A transport tells a machine that is draining or restarting from one it cannot speak to by these reasons, so a stream that went away is never reported as a refused handshake.
  it("fails a socket and a request alike as stream_failed when the responder refuses the stream", async () => {
    const link = meshChannelPair({ accept: () => undefined });
    expect(
      await failureOf(
        connectMeshWebSocket(link.open().stream, { url: URL_, random: countingRandom().random }),
      ),
    ).toEqual({
      reason: "stream_failed",
      closeCode: undefined,
    });
    const request = await sendMeshHttpRequest(link.open().stream, {
      method: "GET",
      url: URL_,
    }).then(
      () => "no error",
      (error: unknown) => (isMeshHttpError(error) ? error.reason : error),
    );
    expect(request).toBe("stream_failed");
  });

  it("fails as stream_failed when the channel closes while the upgrade waits for its answer", async () => {
    const link = meshChannelPair();
    const { stream } = link.open();
    const connecting = failureOf(
      connectMeshWebSocket(stream, { url: URL_, random: countingRandom().random }),
    );
    const far = await link.accepted();
    await server(far)
      .handshake(() => {
        link.initiator.close();
        return new Uint8Array(0);
      })
      .catch(() => {});
    expect(await connecting).toEqual({ reason: "stream_failed", closeCode: undefined });
  });

  it("fails as stream_failed when the stream ends before any answer", async () => {
    const link = meshChannelPair();
    const { stream } = link.open();
    void link.accepted().then(async (far) => {
      await server(far).handshake(() => new Uint8Array(0));
      await far.end();
    });
    expect(
      await failureOf(connectMeshWebSocket(stream, { url: URL_, random: countingRandom().random })),
    ).toEqual({
      reason: "stream_failed",
      closeCode: undefined,
    });
  });

  it("fails as aborted on a signal already aborted, and when it aborts while the upgrade waits", async () => {
    const already = new AbortController();
    already.abort();
    const first = meshChannelPair();
    expect(
      await failureOf(
        connectMeshWebSocket(first.open().stream, {
          url: URL_,
          random: countingRandom().random,
          signal: already.signal,
        }),
      ),
    ).toEqual({ reason: "aborted", closeCode: undefined });
    const link = meshChannelPair();
    const { stream } = link.open();
    const controller = new AbortController();
    const connecting = failureOf(
      connectMeshWebSocket(stream, {
        url: URL_,
        random: countingRandom().random,
        signal: controller.signal,
      }),
    );
    await server(await link.accepted())
      .handshake(() => {
        controller.abort();
        return new Uint8Array(0);
      })
      .catch(() => {});
    expect(await connecting).toEqual({ reason: "aborted", closeCode: undefined });
  });

  it("fails as handshake_failed on an answer that is not HTTP", async () => {
    const link = meshChannelPair();
    const { stream } = link.open();
    void link
      .accepted()
      .then((far) => server(far).handshake(() => encoder.encode("SSH-2.0-OpenSSH\r\n\r\n")));
    expect(
      await failureOf(connectMeshWebSocket(stream, { url: URL_, random: countingRandom().random })),
    ).toEqual({
      reason: "handshake_failed",
      closeCode: undefined,
    });
  });
});

describe("what a refused upgrade says", () => {
  /** The refusal's error, with its answer as the client exposes it. */
  const refusal = async (answer: string) => {
    const link = meshChannelPair();
    const { stream } = link.open();
    void link.accepted().then((far) => server(far).handshake(() => encoder.encode(answer)));
    return connectMeshWebSocket(stream, { url: URL_, random: countingRandom().random }).then(
      () => "no error",
      (error: unknown) =>
        isMeshWebSocketError(error) ? { reason: error.reason, answer: error.answer } : error,
    );
  };

  it.each([401, 403, 404, 426, 500, 503])(
    "carries a %i answer's status and headers, so a caller can tell a credential, a fault or a busy machine from an incompatible one",
    async (status) => {
      expect(
        await refusal(`HTTP/1.1 ${status} No\r\nRetry-After: 7\r\nContent-Length: 0\r\n\r\n`),
      ).toEqual({
        reason: "handshake_failed",
        answer: {
          status,
          headers: [
            ["retry-after", "7"],
            ["content-length", "0"],
          ],
        },
      });
    },
  );

  it("carries no answer when the server switched protocols but failed the handshake", async () => {
    expect(
      await refusal(
        "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: x\r\n\r\n",
      ),
    ).toEqual({ reason: "handshake_failed", answer: undefined });
  });
});

describe("a refused upgrade whose answer the parser refuses", () => {
  it.each([
    [
      "a 503 declaring a body past the bound",
      "HTTP/1.1 503 Busy\r\nRetry-After: 7\r\nContent-Length: 999999999999\r\n\r\n",
      503,
    ],
    [
      "a 401 with two framings",
      "HTTP/1.1 401 No\r\nContent-Length: 0\r\nTransfer-Encoding: chunked\r\n\r\n",
      401,
    ],
    [
      "a 503 with a repeated content-length",
      "HTTP/1.1 503 Busy\r\nContent-Length: 0\r\nContent-Length: 0\r\n\r\n",
      503,
    ],
  ])("still carries %s's status and headers", async (_name, answer, status) => {
    const link = meshChannelPair();
    const { stream } = link.open();
    void link.accepted().then((far) => server(far).handshake(() => encoder.encode(answer)));
    const result = await connectMeshWebSocket(stream, {
      url: URL_,
      random: countingRandom().random,
    }).then(
      () => "no error",
      (error: unknown) =>
        isMeshWebSocketError(error)
          ? { reason: error.reason, status: error.answer?.status }
          : error,
    );
    expect(result).toEqual({ reason: "handshake_failed", status });
  });

  it("carries a refused answer's retry-after even when its declared body is past the bound", async () => {
    const link = meshChannelPair();
    const { stream } = link.open();
    void link
      .accepted()
      .then((far) =>
        server(far).handshake(() =>
          encoder.encode(
            "HTTP/1.1 503 Busy\r\nRetry-After: 7\r\nContent-Length: 999999999999\r\n\r\n",
          ),
        ),
      );
    const error = await connectMeshWebSocket(stream, {
      url: URL_,
      random: countingRandom().random,
    }).catch((thrown: unknown) => thrown);
    expect(isMeshWebSocketError(error) ? error.answer?.headers : error).toContainEqual([
      "retry-after",
      "7",
    ]);
  });

  it.each([
    ["a chunk size that is not hex", "zz\r\n"],
    ["a chunk size past the body bound", "ffffffffffffffffff\r\n"],
  ])(
    "carries a refused answer's retry-after when %s arrives with its head",
    async (_name, body) => {
      const link = meshChannelPair();
      const { stream } = link.open();
      void link
        .accepted()
        .then((far) =>
          server(far).handshake(() =>
            encoder.encode(
              `HTTP/1.1 503 Busy\r\nRetry-After: 7\r\nTransfer-Encoding: chunked\r\n\r\n${body}`,
            ),
          ),
        );
      const result = await connectMeshWebSocket(stream, {
        url: URL_,
        random: countingRandom().random,
      }).then(
        () => "no error",
        (error: unknown) =>
          isMeshWebSocketError(error)
            ? { reason: error.reason, status: error.answer?.status, headers: error.answer?.headers }
            : error,
      );
      expect(result).toMatchObject({ reason: "handshake_failed", status: 503 });
      expect(result).toHaveProperty("headers", expect.arrayContaining([["retry-after", "7"]]));
    },
  );

  it.each([
    [
      "a 100 with both framings",
      "HTTP/1.1 100 Continue\r\nContent-Length: 1\r\nTransfer-Encoding: chunked\r\n\r\n",
    ],
    [
      "a 103 with a repeated content-length",
      "HTTP/1.1 103 Early Hints\r\nContent-Length: 0\r\nContent-Length: 0\r\n\r\n",
    ],
  ])(
    "carries no answer for %s, which is an interim response and not the answer",
    async (_name, answer) => {
      const link = meshChannelPair();
      const { stream } = link.open();
      void link.accepted().then((far) => server(far).handshake(() => encoder.encode(answer)));
      expect(
        await connectMeshWebSocket(stream, { url: URL_, random: countingRandom().random }).then(
          () => "no error",
          (error: unknown) =>
            isMeshWebSocketError(error) ? { reason: error.reason, answer: error.answer } : error,
        ),
      ).toEqual({ reason: "handshake_failed", answer: undefined });
    },
  );

  it("carries no answer for a 101 whose framing the parser refuses", async () => {
    const link = meshChannelPair();
    const { stream } = link.open();
    void link
      .accepted()
      .then((far) =>
        server(far).handshake(() =>
          encoder.encode(
            "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nContent-Length: 1\r\nTransfer-Encoding: chunked\r\n\r\n",
          ),
        ),
      );
    expect(
      await connectMeshWebSocket(stream, { url: URL_, random: countingRandom().random }).then(
        () => "no error",
        (error: unknown) =>
          isMeshWebSocketError(error) ? { reason: error.reason, answer: error.answer } : error,
      ),
    ).toEqual({ reason: "handshake_failed", answer: undefined });
  });

  it("carries no answer for a 101 whose head is past the bound", async () => {
    const link = meshChannelPair();
    const { stream } = link.open();
    void link
      .accepted()
      .then((far) =>
        server(far).handshake(() =>
          encoder.encode(`HTTP/1.1 101 S\r\nX: ${"a".repeat(70_000)}\r\n\r\n`),
        ),
      );
    expect(
      await connectMeshWebSocket(stream, { url: URL_, random: countingRandom().random }).then(
        () => "no error",
        (error: unknown) =>
          isMeshWebSocketError(error) ? { reason: error.reason, answer: error.answer } : error,
      ),
    ).toEqual({ reason: "handshake_failed", answer: undefined });
  });
});

describe("a refusal the HTTP layer makes before sending", () => {
  it.each([
    ["a URL that is not http", { url: "ftp://example.invalid/ws" }],
    ["a client-owned header", { url: URL_, headers: [["Host", "x"]] as const }],
  ])("is invalid_input for %s, and nothing is sent", async (_name, options) => {
    const link = meshChannelPair();
    const { stream } = link.open();
    expect(
      await failureOf(
        connectMeshWebSocket(stream, { ...options, random: countingRandom().random }),
      ),
    ).toEqual({
      reason: "invalid_input",
      closeCode: undefined,
    });
    await stream.end();
    expect([...(await readAll(await link.accepted()))]).toEqual([]);
  });
});

describe("an abort once the 101 is in but the request is still going out", () => {
  it("fails the connect as aborted instead of handing over a reset stream", async () => {
    let head: Uint8Array | undefined;
    let wrote: () => void = () => {};
    const written = new Promise<void>((resolve) => (wrote = resolve));
    let rejectWrite: (error: unknown) => void = () => {};
    let reads = 0;
    const gone = () => new MeshByteStreamError({ reason: "reset", detail: "reset" });
    // A stream that takes the request head but never finishes writing it, while answering with a 101 at once.
    const stream: ByteStream = {
      write: (data) => {
        head ??= data;
        wrote();
        return new Promise<void>((_resolve, reject) => (rejectWrite = reject));
      },
      read: async () => {
        reads += 1;
        if (reads > 1) return new Promise<Uint8Array>(() => {});
        await written;
        let key = "";
        for (const event of createHttpRequestParser({}).push(head ?? new Uint8Array(0))) {
          if (event.type === "head")
            key = httpHeaderValues(event.head.headers, "sec-websocket-key")[0] ?? "";
        }
        return buildHttpResponseHead({
          status: 101,
          reason: "Switching Protocols",
          headers: [
            ["upgrade", "websocket"],
            ["connection", "Upgrade"],
            ["sec-websocket-accept", webSocketAccept(key)],
          ],
          framing: { type: "none" },
        });
      },
      end: () => Promise.resolve(),
      reset: () => rejectWrite(gone()),
    };
    const controller = new AbortController();
    const connecting = failureOf(
      connectMeshWebSocket(stream, {
        url: URL_,
        random: countingRandom().random,
        signal: controller.signal,
      }),
    );
    await written;
    // The 101 is read once the head is handed over; the abort comes while that write is still pending.
    for (let turn = 0; turn < 8; turn += 1) await Promise.resolve();
    controller.abort();
    expect(await connecting).toEqual({ reason: "aborted", closeCode: undefined });
  });
});
