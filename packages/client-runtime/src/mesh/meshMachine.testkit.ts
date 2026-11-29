import { EnvironmentId, MESH_CHANNEL_PROTOCOL } from "@t3tools/contracts";
import {
  type ByteStream,
  MeshByteStreamError,
  meshByteStream,
} from "@t3tools/shared/mesh/byteStream";
import {
  acceptMeshInitiator,
  createMeshChannel,
  createMeshRecordReader,
  MESH_SUPPORTED_FEATURES,
  type MeshChannel,
  meshCertificateRecord,
  meshRecord,
} from "@t3tools/shared/mesh/channel";
import { nobleMeshCrypto } from "@t3tools/shared/mesh/crypto";
import {
  buildHttpResponseHead,
  createHttpRequestParser,
  type HttpHeaders,
  httpHeaderValues,
  type HttpRequestHead,
} from "@t3tools/shared/mesh/http1";
import {
  generateMeshIdentityKeyPair,
  meshIdentityFingerprint,
  signMeshStaticKeyCertificate,
} from "@t3tools/shared/mesh/identity";
import { createNkResponder, generateNoiseKeyPair } from "@t3tools/shared/mesh/noise";
import { meshOriginFor } from "@t3tools/shared/mesh/origin";
import {
  createWebSocketFrameReader,
  encodeWebSocketFrame,
  webSocketAccept,
} from "@t3tools/shared/mesh/webSocket";
import * as Schema from "effect/Schema";
import type * as Socket from "effect/socket/Socket";

import type { MeshStoredTicket, MeshTicketStore } from "./transport.ts";

export const NOW = 1_800_000_000;
const isMeshByteStreamError = Schema.is(MeshByteStreamError);
const encoder = new TextEncoder();
const decoder = new TextDecoder();

function concatBytes(parts: ReadonlyArray<Uint8Array>): Uint8Array {
  const out = new Uint8Array(parts.reduce((total, part) => total + part.length, 0));
  let offset = 0;
  for (const part of parts) {
    out.set(part, offset);
    offset += part.length;
  }
  return out;
}

/** A seeded, deterministic random source, counting its draws. */
export function seededRandom(seed = 7) {
  let state = seed;
  const counted = { draws: 0 };
  const randomBytes = (length: number) => {
    counted.draws += 1;
    const out = new Uint8Array(length);
    for (let index = 0; index < length; index += 1) {
      state = (state * 1_103_515_245 + 12_345) % 2 ** 31;
      out[index] = state & 0xff;
    }
    return out;
  };
  return { randomBytes, counted, crypto: nobleMeshCrypto(randomBytes) };
}

/** A machine: its identity, its channel key and a certificate binding them. */
export function meshMachine(
  input: { readonly notAfter?: number; readonly signer?: Uint8Array } = {},
) {
  const identity = generateMeshIdentityKeyPair();
  const staticKey = generateNoiseKeyPair();
  const environmentId = EnvironmentId.make("environment-mesh-machine");
  const fingerprint = meshIdentityFingerprint(identity.publicKey).replaceAll("-", "").toLowerCase();
  return {
    identity,
    staticKey,
    environmentId,
    fingerprint,
    origin: meshOriginFor(fingerprint),
    certificate: meshCertificateRecord(
      signMeshStaticKeyCertificate({
        identityPrivateKey: input.signer ?? identity.privateKey,
        environmentId,
        staticPublicKey: staticKey.publicKey,
        notAfter: input.notAfter ?? NOW + 60,
      }),
    ),
  };
}
export type MeshMachine = ReturnType<typeof meshMachine>;

export interface HttpExchange {
  readonly head: HttpRequestHead;
  readonly body: Uint8Array;
}

export interface HttpAnswer {
  readonly status: number;
  readonly headers?: HttpHeaders;
  readonly body?: Uint8Array;
  /** The server ends its side only once this settles, after the whole response is out. */
  readonly endAfter?: Promise<void>;
  /** After the head, the server refuses the stream, as a responder that drains mid-answer does. */
  readonly refuseAfterHead?: boolean;
}

/** A served channel, with the knobs a test turns. */
export interface ServedChannel {
  readonly channel: MeshChannel;
  readonly protocols: ReadonlyArray<string>;
  /** Refuses every stream opened from now on, as a draining responder does. */
  refuseStreams: boolean;
  notice(text: string): void;
}

/** How a route behaves when it is dialled. */
export type RouteBehaviour =
  | {
      readonly kind: "serve";
      readonly machine: MeshMachine;
      readonly features?: number;
      /** A platform socket that keeps `binaryType` "blob" whatever it is set to, or has no `binaryType` and delivers text. */
      readonly socket?: "fixed-binary-type" | "no-binary-type";
      /** The reply authenticates but carries no feature list. */
      readonly reply?: "featureless";
    }
  /** The socket fails before it opens, as a refused connection does. */
  | { readonly kind: "refuse" }
  /** Nothing ever answers. */
  | { readonly kind: "dark" }
  /** The socket opens and the responder closes it at once with `code`. */
  | { readonly kind: "close"; readonly code: number }
  /** The socket opens and the peer sends one message over a whole record. */
  | { readonly kind: "oversize" }
  /** The socket opens and the peer sends a text message, as any WebSocket server at a stale address may. */
  | { readonly kind: "text" };

type Listener = (event: Socket.WebSocketEvent) => void;

/** A platform WebSocket in memory: each message reaches the other side in a later microtask, in order. */
class FakeSocket implements Socket.WebSocketLike {
  readyState = 0;
  binaryType = "blob";
  readonly closes: Array<{ readonly code: number | undefined; readonly reason: string }> = [];
  readonly sent: Array<Uint8Array> = [];
  readonly #listeners = new Map<string, Set<Listener>>();
  onSend: (data: Uint8Array) => void = () => {};

  readonly url: string;
  readonly protocols: ReadonlyArray<string>;

  constructor(url: string, protocols: ReadonlyArray<string>) {
    this.url = url;
    this.protocols = protocols;
  }

  addEventListener(type: string, listener: Listener) {
    const set = this.#listeners.get(type) ?? new Set();
    set.add(listener);
    this.#listeners.set(type, set);
  }
  removeEventListener(type: string, listener: Listener) {
    this.#listeners.get(type)?.delete(listener);
  }
  emit(type: string, event: Socket.WebSocketEvent & Record<string, unknown>) {
    for (const listener of this.#listeners.get(type) ?? []) listener(event);
  }
  send(data: string | Uint8Array<ArrayBuffer>) {
    if (this.readyState !== 1) throw new Error("not open");
    if (typeof data === "string") throw new Error("text sent");
    this.sent.push(data);
    const copy = data.slice();
    queueMicrotask(() => this.onSend(copy));
  }
  close(code?: number, reason = "") {
    this.closes.push({ code, reason });
    if (this.readyState >= 2) return;
    this.readyState = 3;
    queueMicrotask(() => this.emit("close", { type: "close", code: code ?? 1005, reason }));
  }
  /** The responder's side: the bytes reach the client as an `ArrayBuffer`, as `binaryType` asks. */
  deliver(bytes: Uint8Array) {
    queueMicrotask(() => {
      if (this.readyState !== 1) return;
      const data =
        this.binaryType === "arraybuffer" ? bytes.slice().buffer : new TextDecoder().decode(bytes);
      this.emit("message", { type: "message", data });
    });
  }
  /** A text message from the peer, whatever `binaryType` says. */
  deliverText(data: string) {
    queueMicrotask(() => {
      if (this.readyState === 1) this.emit("message", { type: "message", data });
    });
  }
  open() {
    queueMicrotask(() => {
      if (this.readyState !== 0) return;
      this.readyState = 1;
      this.emit("open", { type: "open" });
    });
  }
  /** The peer closed. */
  drop(code: number) {
    queueMicrotask(() => {
      if (this.readyState === 3) return;
      this.readyState = 3;
      this.emit("close", { type: "close", code, reason: "" });
    });
  }
}

/** Serves HTTP and WebSocket upgrades on one stream: `answer` for requests, an echo for sockets. */
async function serveStream(
  stream: ByteStream,
  answer: (exchange: HttpExchange) => HttpAnswer | Promise<HttpAnswer>,
  heard: Array<HttpExchange>,
  refuse: () => void,
) {
  const parser = createHttpRequestParser({});
  let head: HttpRequestHead | undefined;
  const body: Array<number> = [];
  let rest: Uint8Array = new Uint8Array(0);
  read: while (true) {
    const chunk = await stream.read().catch(() => undefined);
    if (chunk === undefined) return;
    for (const event of parser.push(chunk)) {
      if (event.type === "head") head = event.head;
      if (event.type === "body") body.push(...event.data);
      if (event.type === "rest") rest = event.data;
      if (event.type === "complete") break read;
    }
  }
  if (head === undefined) return;
  heard.push({ head, body: Uint8Array.from(body) });
  if (httpHeaderValues(head.headers, "upgrade")[0]?.toLowerCase() === "websocket") {
    // An upgrade to a path under /held is never answered; one under /status/<n> is refused with that status; /bad-accept gets a 101 with the wrong accept key.
    if (head.target.startsWith("/held")) return;
    // `?retry-after=<value>` adds that header to the refusal.
    const status = /^\/status\/(\d{3})/u.exec(head.target)?.[1];
    if (status !== undefined) {
      const retryAfter = /[?&]retry-after=([^&]*)/u.exec(head.target)?.[1];
      await stream.write(
        buildHttpResponseHead({
          status: Number(status),
          reason: "Refused",
          headers:
            retryAfter === undefined ? [] : [["retry-after", decodeURIComponent(retryAfter)]],
          framing: { type: "length", length: 0 },
        }),
      );
      return void (await stream.end().catch(() => {}));
    }
    if (head.target.startsWith("/bad-accept")) {
      await stream.write(
        buildHttpResponseHead({
          status: 101,
          reason: "Switching Protocols",
          headers: [
            ["upgrade", "websocket"],
            ["connection", "Upgrade"],
            ["sec-websocket-accept", "AAAAAAAAAAAAAAAAAAAAAAAAAAA="],
          ],
          framing: { type: "none" },
        }),
      );
      return;
    }
    return echoWebSocket(stream, head, rest);
  }
  const reply = await answer({ head, body: Uint8Array.from(body) });
  const replyBody = reply.body ?? new Uint8Array(0);
  const bodiless = reply.status === 204 || reply.status === 304 || head.method === "HEAD";
  await stream.write(
    buildHttpResponseHead({
      status: reply.status,
      reason: "Fixture",
      headers: reply.headers ?? [],
      framing: bodiless ? { type: "none" } : { type: "length", length: replyBody.length },
    }),
  );
  if (reply.refuseAfterHead === true) return refuse();
  if (!bodiless && replyBody.length > 0) await stream.write(replyBody);
  await reply.endAfter;
  await stream.end().catch(() => {});
}

/** Echoes text and binary messages; a text message `big:<n>` is answered with `n` bytes of text, and `mute` stops the server reading, so it never answers a close. */
async function echoWebSocket(stream: ByteStream, head: HttpRequestHead, first: Uint8Array) {
  const key = httpHeaderValues(head.headers, "sec-websocket-key")[0] ?? "";
  const offered = httpHeaderValues(head.headers, "sec-websocket-protocol")
    .flatMap((value) => value.split(","))
    .map((value) => value.trim());
  await stream.write(
    buildHttpResponseHead({
      status: 101,
      reason: "Switching Protocols",
      headers: [
        ["upgrade", "websocket"],
        ["connection", "Upgrade"],
        ["sec-websocket-accept", webSocketAccept(key)],
        ...(offered[0] === undefined ? [] : [["sec-websocket-protocol", offered[0]] as const]),
      ],
      framing: { type: "none" },
    }),
  );
  const reader = createWebSocketFrameReader({ role: "server" });
  let chunk: Uint8Array | undefined = first;
  while (true) {
    for (const event of chunk === undefined ? [] : reader.push(chunk)) {
      if (event.type === "text" && event.data === "mute") return;
      if (event.type === "text" && event.data === "bye") {
        // The server closes first and ends its side; the client ends its own only once it reads the close.
        const payload = new Uint8Array(2);
        new DataView(payload.buffer).setUint16(0, 1000);
        await stream.write(encodeWebSocketFrame({ fin: true, opcode: "close", payload }));
        await stream.end().catch(() => {});
        return;
      }
      if (event.type === "text") {
        const big = /^big:(\d+)$/u.exec(event.data);
        const payload =
          big === null ? encoder.encode(event.data) : encoder.encode("x".repeat(Number(big[1])));
        await stream.write(encodeWebSocketFrame({ fin: true, opcode: "text", payload }));
      } else if (event.type === "binary") {
        await stream.write(
          encodeWebSocketFrame({ fin: true, opcode: "binary", payload: event.data }),
        );
      } else if (event.type === "close") {
        const payload = new Uint8Array(2);
        new DataView(payload.buffer).setUint16(0, event.code ?? 1000);
        await stream.write(encodeWebSocketFrame({ fin: true, opcode: "close", payload }));
        await stream.end().catch(() => {});
        return;
      }
    }
    chunk = await stream.read().catch(() => undefined);
    if (chunk === undefined) return;
  }
}

/**
 * The platform's WebSocket constructor over in-memory machines: `routes` decides what each dialled URL does. Every socket made and every channel served is recorded.
 */
export function fakeMeshNetwork(
  routes: (url: string) => RouteBehaviour,
  answer: (exchange: HttpExchange) => HttpAnswer | Promise<HttpAnswer> = () => ({
    status: 200,
    headers: [["content-type", "text/plain"]],
    body: encoder.encode("ok"),
  }),
  behaviour: {
    /** Channels that refuse every stream, as a draining responder does: all of them, or those whose index (in serving order) passes. */
    readonly refuseStreams?: boolean | ((channelIndex: number) => boolean);
    /** A ticket notice each channel sends as soon as its handshake is done. */
    readonly ticketOnOpen?: string;
    /** Every channel closes in the same turn as its handshake reply, before any stream can open. */
    readonly closeOnOpen?: boolean;
  } = {},
) {
  const sockets: Array<FakeSocket> = [];
  const served: Array<ServedChannel> = [];
  const heard: Array<HttpExchange> = [];
  const servedWaiters: Array<() => void> = [];

  const serve = (
    socket: FakeSocket,
    machine: MeshMachine,
    features: number,
    reply: "featureless" | undefined,
  ) => {
    const records = createMeshRecordReader();
    let channel: MeshChannel | undefined;
    socket.open();
    socket.deliver(machine.certificate);
    socket.onSend = (bytes) => {
      for (const record of records.push(bytes)) {
        if (channel !== undefined) {
          channel.receive(record);
          continue;
        }
        if (reply === "featureless") {
          const responderNk = createNkResponder({ staticKey: machine.staticKey });
          responderNk.readFirst(record);
          socket.deliver(meshRecord(responderNk.writeSecond().message));
          return;
        }
        const accepted = acceptMeshInitiator({
          staticKey: machine.staticKey,
          first: record,
          features,
        });
        // With a ticket at open, the reply and the notice go in one message, as a socket may deliver them together.
        const batch: Array<Uint8Array> | undefined =
          behaviour.ticketOnOpen === undefined ? undefined : [accepted.reply];
        if (batch === undefined) socket.deliver(accepted.reply);
        let entry: ServedChannel | undefined;
        let flushed = false;
        const responder: MeshChannel = createMeshChannel({
          transport: accepted.transport,
          role: "responder",
          features: accepted.features,
          write: (bytes) =>
            batch !== undefined && !flushed ? batch.push(bytes) : socket.deliver(bytes),
          accept: (streamId, kind) => {
            if (kind !== "http" || entry?.refuseStreams === true) return undefined;
            const stream = meshByteStream(responder);
            stream.attach(streamId);
            // A client that resets its stream ends the exchange; any other failure is the fixture's own and is thrown.
            serveStream(stream.stream, answer, heard, () =>
              responder.reset(streamId, "refused"),
            ).catch((error: unknown) => {
              if (!isMeshByteStreamError(error)) throw error;
            });
            return stream.handlers;
          },
          onClose: () => socket.drop(1000),
        });
        channel = responder;
        entry = {
          channel: responder,
          protocols: socket.protocols,
          refuseStreams:
            typeof behaviour.refuseStreams === "function"
              ? behaviour.refuseStreams(served.length)
              : behaviour.refuseStreams === true,
          notice: (text) =>
            void responder.open("control", encoder.encode(text), {
              data: () => {},
              end: () => {},
              reset: () => {},
              credit: () => {},
            }),
        };
        served.push(entry);
        if (behaviour.ticketOnOpen !== undefined) entry.notice(`ticket ${behaviour.ticketOnOpen}`);
        if (batch !== undefined) {
          flushed = true;
          socket.deliver(concatBytes(batch));
        }
        if (behaviour.closeOnOpen === true) responder.close();
        for (const waiter of servedWaiters.splice(0)) waiter();
      }
    };
  };

  const webSocket = (url: string, options?: Socket.WebSocketConstructorOptions) => {
    const protocols =
      options === undefined
        ? []
        : typeof options === "string"
          ? [options]
          : Array.isArray(options)
            ? options
            : [];
    const socket = new FakeSocket(url, protocols);
    sockets.push(socket);
    if (!protocols.includes(MESH_CHANNEL_PROTOCOL)) throw new Error("t3-mesh not offered");
    const behaviour = routes(url);
    switch (behaviour.kind) {
      case "serve":
        if (behaviour.socket === "fixed-binary-type") {
          Object.defineProperty(socket, "binaryType", { get: () => "blob", set: () => {} });
        } else if (behaviour.socket === "no-binary-type") {
          Reflect.deleteProperty(socket, "binaryType");
        }
        serve(
          socket,
          behaviour.machine,
          behaviour.features ?? MESH_SUPPORTED_FEATURES,
          behaviour.reply,
        );
        break;
      case "refuse":
        queueMicrotask(() => {
          socket.emit("error", { type: "error" });
          socket.drop(1006);
        });
        break;
      case "dark":
        break;
      case "close":
        socket.open();
        socket.drop(behaviour.code);
        break;
      case "oversize":
        socket.open();
        socket.deliver(new Uint8Array(2 + 65_535 + 1));
        break;
      case "text":
        socket.open();
        socket.deliverText('{"type":"hello"}');
        break;
    }
    return socket;
  };

  return {
    webSocket,
    sockets,
    served,
    heard,
    /** Resolves once `count` channels have been served. */
    servedCount: (count: number) =>
      new Promise<void>((resolve) => {
        const check = () => (served.length >= count ? resolve() : servedWaiters.push(check));
        check();
      }),
  };
}

/** A clock whose `every` timers the test runs by hand. */
export function manualClock() {
  const timers: Array<{ readonly ms: number; readonly tick: () => void; stopped: boolean }> = [];
  return {
    timers,
    nowSeconds: () => NOW,
    every: (ms: number, tick: () => void) => {
      const timer = { ms, tick, stopped: false };
      timers.push(timer);
      return () => {
        timer.stopped = true;
      };
    },
    /** Fires every live timer of `ms` once. */
    fire(ms: number) {
      for (const timer of timers.filter((each) => each.ms === ms && !each.stopped)) timer.tick();
    },
  };
}

/** A ticket store in memory that records every call. */
export function memoryTickets(initial: Record<string, MeshStoredTicket> = {}) {
  const stored = new Map(Object.entries(initial));
  const calls: Array<string> = [];
  const store: MeshTicketStore = {
    load: async (fingerprint) => {
      calls.push(`load ${fingerprint}`);
      return stored.get(fingerprint);
    },
    save: async (fingerprint, ticket) => {
      calls.push(`save ${fingerprint}`);
      stored.set(fingerprint, ticket);
    },
    forget: async (fingerprint) => {
      calls.push(`forget ${fingerprint}`);
      stored.delete(fingerprint);
    },
  };
  return { store, stored, calls };
}

export const text = (bytes: Uint8Array) => decoder.decode(bytes);

/** Lets every queued microtask and the promise chains they start run out. */
export async function settle(turns = 50) {
  for (let turn = 0; turn < turns; turn += 1) await Promise.resolve();
}

/** An abort signal that counts the listeners on it, and aborts with a reason of its own; with `abortOnRemove`, it aborts the moment its first listener is removed. */
export function countingSignal(options: { readonly abortOnRemove?: boolean } = {}) {
  const listeners = new Set<() => void>();
  const counts = { added: 0 };
  const signal = {
    aborted: false,
    reason: new Error("aborted by the test"),
    addEventListener: (_type: "abort", listener: () => void) => {
      counts.added += 1;
      listeners.add(listener);
    },
    removeEventListener: (_type: "abort", listener: () => void) => {
      listeners.delete(listener);
      if (options.abortOnRemove === true && !signal.aborted) abort();
    },
  };
  const abort = () => {
    signal.aborted = true;
    for (const listener of listeners) listener();
  };
  return {
    signal,
    counts,
    /** Listeners still attached. */
    live: () => listeners.size,
    abort,
  };
}
