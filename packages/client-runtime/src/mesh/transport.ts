import { type EnvironmentId, MESH_CHANNEL_PROTOCOL } from "@t3tools/contracts";
import {
  type ByteStream,
  meshByteStream,
  type MeshStreamPort,
} from "@t3tools/shared/mesh/byteStream";
import type { MeshChannel } from "@t3tools/shared/mesh/channel";
import {
  MeshWebSocketCloseCode,
  type MeshWebSocketPort,
  meshWebSocketTransport,
} from "@t3tools/shared/mesh/channelWebSocket";
import type { MeshCrypto } from "@t3tools/shared/mesh/crypto";
import { MeshHttpError } from "@t3tools/shared/mesh/http1";
import { type MeshAbortSignal, sendMeshHttpRequest } from "@t3tools/shared/mesh/httpClient";
import { meshIdentityFingerprintMatches } from "@t3tools/shared/mesh/identity";
import { isMeshInitiatorError, openMeshInitiator } from "@t3tools/shared/mesh/initiator";
import { MeshWebSocketError, type MeshWebSocketRefusal } from "@t3tools/shared/mesh/webSocket";
import { connectMeshWebSocket, type MeshWebSocket } from "@t3tools/shared/mesh/webSocketClient";
import {
  SOCKET_FRAME_PART_BYTES,
  SOCKET_FRAME_PARTS_QUERY_PARAM,
} from "@t3tools/shared/socketFrameParts";
import * as Schema from "effect/Schema";

import {
  isMeshTransportError,
  meshFailureIsBlocking,
  MeshTransportError,
  type MeshTransportFailure,
} from "./failure.ts";
import {
  type MeshFetch,
  type MeshQueueSignal,
  type MeshSocketOpener,
  meshTarget,
  requestUrl,
  type WebSocketConstructor,
} from "./origins.ts";

/** What the client pinned for one mesh origin: the identity it trusts and where it last reached it. */
export interface MeshPinnedIdentity {
  readonly identityPublicKey: Uint8Array;
  readonly environmentId: EnvironmentId;
  /** The channel route's `ws:` or `wss:` URLs, tried in order. Addresses are hints: trust comes from the key alone. */
  readonly routes: ReadonlyArray<string>;
}

/** A resumption ticket and the route whose channel verified the issuing identity and received it. */
export interface MeshStoredTicket {
  readonly ticket: string;
  /** The dialled route URL, as the transport dialled it. */
  readonly route: string;
}

/**
 * Where the latest resumption ticket of each pinned identity is kept, keyed by the fingerprint of the identity that issued it, so a reload is not an anonymous first contact. A ticket travels in the outer upgrade, before the route's identity can be checked, so the transport offers it only when dialling the route that earned it, never to a hint address that has not verified the identity. A ticket is an admission token, not a credential, but it is never logged. Calls arrive one at a time, in order.
 */
export interface MeshTicketStore {
  load(fingerprint: string): Promise<MeshStoredTicket | undefined>;
  save(fingerprint: string, ticket: MeshStoredTicket): Promise<void>;
  forget(fingerprint: string): Promise<void>;
}

/** What the platform supplies; shared code reads no platform global. */
export interface MeshClientPlatform {
  /** The platform's WebSocket constructor, the one its `Socket.WebSocketConstructor` layer provides. */
  readonly webSocket: WebSocketConstructor;
  /** The primitives with the platform's CSPRNG: `crypto.getRandomValues` on web and desktop, `expo-crypto`'s `getRandomBytes` on mobile. */
  readonly crypto: MeshCrypto;
  /** Whole Unix seconds by this device's clock, for certificate expiry. */
  readonly nowSeconds: () => number;
  /** Runs `tick` every `ms` until the returned cancel runs: keepalives, and the open and close bounds. */
  readonly every: (ms: number, tick: () => void) => () => void;
  readonly tickets: MeshTicketStore;
  /** A ticket store call failed. The transport goes on without the ticket, since an opening without one is anonymous but correct, and tells the platform here, which may log or surface it. */
  readonly onTicketStoreFailure: (error: unknown) => void;
}

export interface MeshClientTransportOptions extends MeshClientPlatform {
  /** The identity pinned for a mesh origin's fingerprint, if any. */
  readonly identities: (fingerprint: string) => MeshPinnedIdentity | undefined;
}

/** A `fetch` and a socket opener for mesh origins, over one channel per pinned identity. */
export interface MeshClientTransport extends MeshSocketOpener {
  readonly fetch: MeshFetch;
  /** Closes every channel; later requests fail as `closed`. */
  close(): void;
}

/** A route that has not finished its handshake by then is given up, as an RPC socket that never opens is. */
export const MESH_CHANNEL_OPEN_TIMEOUT_MS = 15_000;
/** How long a socket's close waits for the server's close frame before it resets the stream. */
export const MESH_SOCKET_CLOSE_TIMEOUT_MS = 5_000;

// A responder closes these for a protocol fault of its own layer: a text message, a message over one record, framing, a channel violation.
const RESPONDER_FAULT_CODES = new Set([1002, 1003, 1008, 1009]);
const TICKET_SUBPROTOCOL = "t3-mesh-ticket.";
const TOKEN = /^[!#$%&'*+\-.^_`|~0-9A-Za-z]+$/u;
/** The statuses fetch treats as redirects. */
const REDIRECT_STATUSES = new Set([301, 302, 303, 307, 308]);

/** How long a ticket store call may run before its caller goes on without it and the store counts as stalled until it answers: a ticket only spares an anonymous first contact, so an opening never waits on storage longer than a route's own handshake bound. */
export const MESH_TICKET_STORE_TIMEOUT_MS = 5_000;

/** Requests waiting for a stream on one channel beyond this are refused: a caller that queues more is looping, and the queue would grow without bound. */
export const MESH_QUEUED_STREAMS_MAX = 1024;
const isMeshHttpError = Schema.is(MeshHttpError);
const isMeshWebSocketError = Schema.is(MeshWebSocketError);
const EMPTY = new Uint8Array(0);

const failed = (failure: MeshTransportFailure, detail: string) =>
  new MeshTransportError({ failure, detail });

/** A one-shot timer from the platform's `every`. */
function after(every: MeshClientPlatform["every"], ms: number, fire: () => void): () => void {
  const cancel = every(ms, () => {
    cancel();
    fire();
  });
  return cancel;
}

function abortAfter(every: MeshClientPlatform["every"], ms: number) {
  const listeners = new Set<() => void>();
  const signal: MeshAbortSignal & { aborted: boolean } = {
    aborted: false,
    addEventListener: (_type, listener) => void listeners.add(listener),
    removeEventListener: (_type, listener) => void listeners.delete(listener),
  };
  const cancel = after(every, ms, () => {
    signal.aborted = true;
    for (const listener of listeners) listener();
  });
  return { signal, cancel };
}

/** The `ws:` or `wss:` URL to dial, with any default port dropped so every platform derives the same `Origin`. */
function dialledRoute(route: string): string | MeshTransportError {
  const parsed = URL.parse(route);
  if (parsed === null || (parsed.protocol !== "ws:" && parsed.protocol !== "wss:")) {
    return failed("invalid_request", "A channel route is a ws: or wss: URL.");
  }
  if (parsed.username !== "" || parsed.password !== "") {
    return failed("invalid_request", "A channel route carries no credentials.");
  }
  parsed.hash = "";
  return parsed.href;
}

/**
 * What a failed opening reports, from every route's failure: the design's aggregation rule. Routes are hints, not identities: an address that reached some other machine, answered with a fault close or replayed a certificate says nothing about the pinned machine, which may be back at another address. So any route that failed transiently makes the whole opening transient (`unreachable`, naming every route). Only when every route answered with an unproven blocking answer is it blocking, the first of `incompatible` (a fault close), `certificate_expired` (a certificate the pinned key signed, which any route can replay) and `identity_refused`.
 */
function routeFailure(
  failures: ReadonlyArray<readonly [string, MeshTransportError]>,
): MeshTransportError {
  const tried = failures.map(([route, error]) => `${route}: ${error.detail}`).join("; ");
  if (failures.length === 0) return failed("unreachable", "No channel route is known.");
  if (failures.some(([, error]) => !meshFailureIsBlocking(error.failure))) {
    return failed("unreachable", `No route reached the machine (${tried}).`);
  }
  if (failures.some(([, error]) => error.failure === "incompatible")) {
    return failed("incompatible", `Every route answered with a fault (${tried}).`);
  }
  if (failures.some(([, error]) => error.failure === "certificate_expired")) {
    return failed(
      "certificate_expired",
      `A route answered with an expired certificate (${tried}).`,
    );
  }
  return failed("identity_refused", `Every route answered as another machine (${tried}).`);
}

/** The refusal reason of a channel's `open`, if it threw one. */
const refusalOf = (error: unknown): unknown =>
  typeof error === "object" && error !== null && "reason" in error ? error.reason : undefined;

/** Rejects with the signal's reason once it aborts, and leaves no listener behind once `work` settles. The caller has checked that the signal has not aborted yet. */
function untilAborted<A>(work: Promise<A>, signal: MeshQueueSignal): Promise<A> {
  return new Promise<A>((resolve, reject) => {
    const abort = () => {
      signal.removeEventListener("abort", abort);
      reject(signal.reason);
    };
    signal.addEventListener("abort", abort);
    work.then(
      (value) => {
        signal.removeEventListener("abort", abort);
        resolve(value);
      },
      (error: unknown) => {
        signal.removeEventListener("abort", abort);
        reject(error);
      },
    );
  });
}

/**
 * The mesh transport. A request for `http://<fingerprint>.t3-mesh.invalid` goes only through a channel to the identity pinned for that fingerprint, opened through the platform's WebSocket with the shared initiator, and never to the platform's `fetch`. Every request to one identity shares one channel; a drain notice sends later requests to a fresh one while open streams finish. No cookie crosses a channel, so a request asking to include credentials is refused: a mesh route authenticates with the bearer profile (and DPoP proof) the caller puts in its headers, which travel only inside the channel. An idle channel stays open with its keepalives until the responder closes it: the responder's idle limit counts keepalives as no activity, so it is the idle bound, and a closed channel leaves the pool at once.
 */
export function createMeshClientTransport(
  options: MeshClientTransportOptions,
): MeshClientTransport {
  // The channel each identity's new requests go to. A draining or closed channel leaves it at once; requests already on it finish there.
  const entries = new Map<string, Promise<MeshChannel>>();
  const opened = new Set<MeshChannel>();
  let closed = false;
  // The platform's hook runs in its own microtask, so one that throws cannot break the store queue; its error surfaces as an event listener's does.
  const reportStoreFailure = (error: unknown) =>
    queueMicrotask(() => options.onTicketStoreFailure(error));
  interface StoreCall {
    readonly kind: "load" | "write";
    readonly fingerprint: string;
    /** Runs the call and hands its value to the caller, unless the caller was let go first. */
    readonly run: () => Promise<void>;
    /** Lets the caller go on without the call's value; nothing once it has one. */
    readonly giveUp: () => void;
  }
  // Ticket store calls run strictly one after another, so a ticket saved while an old one is being forgotten survives and no late answer overwrites a later call's.
  const storeQueue: Array<StoreCall> = [];
  // While a call is stalled past its bound: loads go without a ticket at once, and writes wait here, the latest per identity, until it answers.
  const parkedWrites = new Map<string, StoreCall>();
  let storeRunning = false;
  let storeStalled = false;

  const runNextStoreCall = () => {
    if (storeRunning || storeStalled) return;
    const next = storeQueue.shift();
    if (next === undefined) return;
    storeRunning = true;
    let timedOut = false;
    // The bound starts when the call starts, so a call is never reported for the time it waited behind another.
    const cancel = after(options.every, MESH_TICKET_STORE_TIMEOUT_MS, () => {
      timedOut = true;
      storeStalled = true;
      reportStoreFailure(new Error("The ticket store did not answer in time."));
      next.giveUp();
      for (const waiting of storeQueue.splice(0)) {
        if (waiting.kind === "write") parkedWrites.set(waiting.fingerprint, waiting);
        waiting.giveUp();
      }
    });
    const settle = (failure?: { readonly error: unknown }) => {
      cancel();
      if (failure !== undefined && !timedOut) reportStoreFailure(failure.error);
      next.giveUp();
      storeRunning = false;
      if (storeStalled) {
        storeStalled = false;
        storeQueue.push(...parkedWrites.values());
        parkedWrites.clear();
      }
      runNextStoreCall();
    };
    next.run().then(
      () => settle(),
      (error: unknown) => settle({ error }),
    );
  };

  /**
   * Queues a ticket store call for `fingerprint`. Its caller waits at most the store bound: a call that fails, throws or has not answered by then is reported once and resolves undefined, so an opening goes on without the ticket. A call stalled past its bound holds none of what follows it: a load then resolves undefined at once, and a write waits, only the latest per identity kept, until the stalled call answers, so nothing grows without bound and no opening waits on it.
   */
  const storeCall = <A>(
    kind: StoreCall["kind"],
    fingerprint: string,
    call: () => Promise<A>,
  ): Promise<A | undefined> =>
    new Promise<A | undefined>((resolve) => {
      let answered = false;
      const settleWith = (value: A | undefined) => {
        if (answered) return;
        answered = true;
        resolve(value);
      };
      const entry: StoreCall = {
        kind,
        fingerprint,
        run: () => Promise.resolve().then(call).then(settleWith),
        giveUp: () => settleWith(undefined),
      };
      if (storeStalled) {
        if (kind === "write") parkedWrites.set(fingerprint, entry);
        return entry.giveUp();
      }
      storeQueue.push(entry);
      runNextStoreCall();
    });

  // Route failures that came from the pinned machine itself, which end the opening as they are.
  const final = new WeakSet<MeshTransportError>();

  const pinned = (fingerprint: string): MeshPinnedIdentity | MeshTransportError => {
    const identity = options.identities(fingerprint);
    if (identity === undefined)
      return failed("not_pinned", "No identity is pinned for this origin.");
    let matches: boolean;
    try {
      matches = meshIdentityFingerprintMatches(identity.identityPublicKey, fingerprint);
    } catch (error) {
      // The shared check refuses a key that is not an Ed25519 public key; any other throw is not this check's to answer.
      if (refusalOf(error) !== "invalid_input") throw error;
      return failed(
        "invalid_request",
        "The key pinned for this environment is not an Ed25519 public key.",
      );
    }
    if (!matches) {
      return failed(
        "identity_changed",
        `The key pinned for this environment is not the one the origin ${fingerprint} names.`,
      );
    }
    return identity;
  };

  /** One attempt on one route; resolves with the channel or the failure that route ended in. */
  const openOnRoute = (
    route: string,
    fingerprint: string,
    identity: MeshPinnedIdentity,
    ticket: string | undefined,
    entry: () => Promise<MeshChannel> | undefined,
  ): Promise<MeshChannel | MeshTransportError> => {
    let socket: ReturnType<WebSocketConstructor>;
    try {
      socket = options.webSocket(route, [
        MESH_CHANNEL_PROTOCOL,
        ...(ticket === undefined ? [] : [`${TICKET_SUBPROTOCOL}${ticket}`]),
      ]);
    } catch (error) {
      return Promise.resolve(
        failed("unreachable", `The platform refused to open ${route}: ${String(error)}`),
      );
    }
    // The code this side closed with, which says whose fault the end was.
    let ownClose: number | undefined;
    // A socket with no binaryType of its own (one that delivers bytes as they come) keeps the port's here.
    let portBinaryType: MeshWebSocketPort["binaryType"] = "blob";
    const wire = meshWebSocketTransport({
      get binaryType() {
        if (!("binaryType" in socket)) return portBinaryType;
        return socket.binaryType === "arraybuffer" ? "arraybuffer" : "blob";
      },
      set binaryType(value) {
        if ("binaryType" in socket) socket.binaryType = value;
        else portBinaryType = value;
      },
      send: (data) => socket.send(data),
      close: (code, reason) => {
        ownClose = code;
        socket.close(code, reason);
      },
    });
    // Read back after the transport set it, so a platform that cannot deliver ArrayBuffers is told apart from a peer that sends text, which is that route's fault.
    if ("binaryType" in socket && socket.binaryType !== "arraybuffer") {
      socket.close(MeshWebSocketCloseCode.normal, "");
      return Promise.resolve(
        failed("unsupported_socket", "The platform's WebSocket gives no ArrayBuffer messages."),
      );
    }
    let closeCode: number | undefined;
    let timedOut = false;
    socket.addEventListener("message", (event) => wire.message(event.data));
    socket.addEventListener("close", (event) => {
      closeCode = event.code;
      wire.closed();
    });
    socket.addEventListener("error", () => wire.closed());
    const cancelDeadline = after(options.every, MESH_CHANNEL_OPEN_TIMEOUT_MS, () => {
      timedOut = true;
      wire.transport.reset();
    });
    return openMeshInitiator({
      transport: wire.transport,
      identityPublicKey: identity.identityPublicKey,
      environmentId: identity.environmentId,
      nowSeconds: options.nowSeconds(),
      crypto: options.crypto,
      every: options.every,
      onDrain: () => {
        if (entries.get(fingerprint) === entry()) entries.delete(fingerprint);
      },
      onTicket: (issued) => {
        // A ticket that cannot be offered as a subprotocol token is of no use and is not kept.
        if (!TOKEN.test(issued)) return;
        void storeCall("write", fingerprint, () =>
          options.tickets.save(fingerprint, { ticket: issued, route }),
        );
      },
      onMissed: () => {},
      onClose: (channel) => {
        opened.delete(channel);
        channelClosed(channel);
        if (entries.get(fingerprint) === entry()) entries.delete(fingerprint);
      },
    }).then(
      (channel) => {
        cancelDeadline();
        return channel;
      },
      (error: unknown) => {
        cancelDeadline();
        if (!isMeshInitiatorError(error)) throw error;
        switch (error.failure) {
          case "identity_refused":
          case "certificate_expired":
          case "random_failed":
            return failed(error.failure, error.detail);
          case "malformed_reply": {
            // Only the certified key's holder could authenticate the reply, so this is the pinned machine itself, and every route reaches the same one.
            const fault = failed("incompatible", `${route}: ${error.detail}`);
            final.add(fault);
            return fault;
          }
          case "internal":
            return failed("closed", `${route}: ${error.detail}`);
          case "invalid_input": {
            // This device's own input (the pinned key or the clock reading): no other route or retry can cure it.
            const fault = failed("invalid_request", `${route}: ${error.detail}`);
            final.add(fault);
            return fault;
          }
          case "closed":
            if (timedOut) return failed("unreachable", `${route} did not open a channel in time.`);
            // This side closed for what the peer sent: text, or a message over one record.
            if (
              ownClose === MeshWebSocketCloseCode.textMessage ||
              ownClose === MeshWebSocketCloseCode.messageTooLarge
            ) {
              return failed("incompatible", `${route} sent what a channel does not carry.`);
            }
            if (closeCode !== undefined && RESPONDER_FAULT_CODES.has(closeCode)) {
              return failed("incompatible", `${route} closed with ${closeCode}.`);
            }
            return failed("closed", error.detail);
        }
      },
    );
  };

  const openChannel = async (
    fingerprint: string,
    identity: MeshPinnedIdentity,
    entry: () => Promise<MeshChannel> | undefined,
  ): Promise<MeshChannel> => {
    const routes: Array<string> = [];
    for (const route of identity.routes) {
      const dialled = dialledRoute(route);
      if (isMeshTransportError(dialled)) throw dialled;
      // Two spellings of one URL (a default port written or not) are one dial.
      if (!routes.includes(dialled)) routes.push(dialled);
    }
    const stored = await storeCall("load", fingerprint, () => options.tickets.load(fingerprint));
    const ticket = stored !== undefined && TOKEN.test(stored.ticket) ? stored : undefined;
    let spent = false;
    const failures: Array<readonly [string, MeshTransportError]> = [];
    for (const route of routes) {
      const offered = ticket?.route === route ? ticket.ticket : undefined;
      spent ||= offered !== undefined;
      const outcome = await openOnRoute(route, fingerprint, identity, offered, entry);
      if (!isMeshTransportError(outcome)) {
        if (closed) {
          outcome.close();
          throw failed("closed", "The mesh transport is closed.");
        }
        opened.add(outcome);
        // A ticket offered on any route of this opening is spent; one the channel issued since replaces it.
        if (spent && ticket !== undefined) {
          void storeCall("write", fingerprint, async () => {
            if ((await options.tickets.load(fingerprint))?.ticket === ticket.ticket) {
              await options.tickets.forget(fingerprint);
            }
          });
        }
        return outcome;
      }
      // This device's random source and WebSocket fail the same way on every route, and a certificate the pinned identity signed is the machine itself answering.
      if (
        outcome.failure === "random_failed" ||
        outcome.failure === "unsupported_socket" ||
        final.has(outcome)
      ) {
        throw outcome;
      }
      failures.push([route, outcome]);
    }
    throw routeFailure(failures);
  };

  const channelFor = (fingerprint: string, identity: MeshPinnedIdentity): Promise<MeshChannel> => {
    if (closed) return Promise.reject(failed("closed", "The mesh transport is closed."));
    const current = entries.get(fingerprint);
    if (current !== undefined) return current;
    // Read only once a hook fires, which is after the assignment below.
    let own: Promise<MeshChannel> | undefined;
    const opening = openChannel(fingerprint, identity, () => own);
    own = opening;
    entries.set(fingerprint, opening);
    opening.catch(() => {
      if (entries.get(fingerprint) === opening) entries.delete(fingerprint);
    });
    return opening;
  };

  // Requests waiting for a stream slot on each channel, first come first served. A closing stream wakes the first; one woken too early (its slot not yet free) goes back to the front.
  const waiting = new Map<MeshChannel, Array<() => void>>();
  const slotFreed = (channel: MeshChannel) => waiting.get(channel)?.shift()?.();
  const channelClosed = (channel: MeshChannel) => {
    const woken = waiting.get(channel) ?? [];
    waiting.delete(channel);
    for (const wake of woken) wake();
  };

  /**
   * Opens an `http` stream on `channel`, waiting in its queue while it is at its stream limit; `undefined` once the channel takes no more streams (closed, or out of stream ids). An abort leaves the queue at once, giving up the place, and rejects with the signal's reason; the one abort listener goes once the stream opens.
   */
  const openStream = async (
    channel: MeshChannel,
    handlers: ReturnType<typeof meshByteStream>["handlers"],
    signal: MeshQueueSignal,
  ): Promise<number | undefined> => {
    let queued: (() => void) | undefined;
    let leave: ((error: unknown) => void) | undefined;
    const abort = () => leave?.(signal.reason);
    try {
      while (true) {
        try {
          return channel.open("http", EMPTY, handlers);
        } catch (error) {
          const refusal = refusalOf(error);
          if (refusal === "channel_closed" || refusal === "stream_ids_exhausted") return undefined;
          if (refusal !== "stream_limit") {
            throw failed("closed", `The channel took no stream: ${String(error)}`);
          }
        }
        if (signal.aborted) throw signal.reason;
        const queue = waiting.get(channel) ?? [];
        const again = queued !== undefined;
        if (!again) {
          if (queue.length >= MESH_QUEUED_STREAMS_MAX) {
            throw failed("queue_full", "Too many requests wait for this machine.");
          }
          signal.addEventListener("abort", abort);
        }
        waiting.set(channel, queue);
        await new Promise<void>((resolve, reject) => {
          const wake = () => resolve();
          queued = wake;
          leave = (error) => {
            const index = queue.indexOf(wake);
            if (index !== -1) queue.splice(index, 1);
            reject(error);
          };
          if (again) queue.unshift(wake);
          else queue.push(wake);
        });
      }
    } finally {
      if (queued !== undefined) signal.removeEventListener("abort", abort);
    }
  };

  /**
   * Runs `run` on an `http` stream of the identity's channel. A channel that takes no more streams (closed, or out of stream ids), or a stream the responder refuses before answering, goes once more on a fresh channel.
   */
  const onStream = async <A>(
    fingerprint: string,
    identity: MeshPinnedIdentity,
    signal: MeshQueueSignal,
    run: (stream: ByteStream) => Promise<A>,
  ): Promise<A> => {
    for (let attempt = 0; ; attempt += 1) {
      // Before every attempt: an aborted request dials nothing, and a retry follows an await the abort may have come in.
      if (signal.aborted) throw signal.reason;
      const pooled = channelFor(fingerprint, identity);
      // An abort rejects the request at once; the channel it waited for stays pooled for the next one.
      const channel = await untilAborted(pooled, signal);
      const retire = () => {
        if (entries.get(fingerprint) === pooled) entries.delete(fingerprint);
      };
      let answered = false;
      let refused = false;
      // A slot frees when the stream closes, which is whichever end comes last: this side's end or reset, or the peer's.
      const port: MeshStreamPort = {
        send: (streamId, data) => channel.send(streamId, data),
        end: (streamId) => {
          channel.end(streamId);
          slotFreed(channel);
        },
        reset: (streamId, code) => {
          channel.reset(streamId, code);
          slotFreed(channel);
        },
        consume: (streamId, bytes) => channel.consume(streamId, bytes),
        credit: (streamId) => channel.credit(streamId),
      };
      const stream = meshByteStream(port);
      const handlers = {
        ...stream.handlers,
        data: (data: Uint8Array) => {
          answered = true;
          stream.handlers.data(data);
        },
        end: () => {
          stream.handlers.end();
          slotFreed(channel);
        },
        reset: (code: string) => {
          // A refusal before any answer means the responder never saw the request.
          refused = code === "refused" && !answered;
          stream.handlers.reset(code);
          slotFreed(channel);
        },
      };
      const streamId = await openStream(channel, handlers, signal);
      if (streamId === undefined) {
        retire();
        if (attempt > 0) throw failed("closed", "The channel took no stream.");
        continue;
      }
      stream.attach(streamId);
      try {
        return await run(stream.stream);
      } catch (error) {
        if (!refused || attempt > 0) throw error;
        // The responder takes no new streams on that channel: the next attempt opens a fresh one.
        retire();
      }
    }
  };

  const meshFetch: MeshFetch = async (input, init) => {
    // Checked before a `Request` is built, which would drop a written default port and throw on credentials.
    const target = meshTarget(requestUrl(input), "http:");
    if (isMeshTransportError(target)) throw target;
    const request = new Request(input, init);
    if (request.credentials === "include") {
      throw failed(
        "invalid_request",
        "A mesh route authenticates with its bearer profile; no cookie crosses a channel.",
      );
    }
    const identity = pinned(target.fingerprint);
    if (isMeshTransportError(identity)) throw identity;
    const headers: Array<[string, string]> = [];
    request.headers.forEach((value, name) => headers.push([name, value]));
    const body =
      request.method === "GET" || request.method === "HEAD"
        ? undefined
        : new Uint8Array(await request.arrayBuffer());
    const signal = request.signal;
    if (signal.aborted) throw signal.reason;
    const response = await onStream(target.fingerprint, identity, signal, async (stream) => {
      const answer = await sendMeshHttpRequest(stream, {
        method: request.method,
        url: target.url.href,
        headers,
        ...(body === undefined || body.length === 0 ? {} : { body }),
        signal,
      }).catch((error: unknown) => {
        throw httpFailure(error, signal);
      });
      const parts: Array<Uint8Array> = [];
      try {
        for await (const chunk of answer.body) parts.push(chunk);
      } catch (error) {
        throw httpFailure(error, signal);
      }
      return { head: answer, bytes: joined(parts) };
    });
    // The transport never follows a redirect: a follow-mode caller gets the 3xx to follow itself, and an error-mode caller gets fetch's network error.
    if (request.redirect === "error" && REDIRECT_STATUSES.has(response.head.status)) {
      throw new TypeError("The response redirects and the request forbids it.");
    }
    const bodiless = request.method === "HEAD" || [204, 205, 304].includes(response.head.status);
    return new Response(bodiless ? null : response.bytes, {
      status: response.head.status,
      statusText: response.head.reason,
      // Nothing reads a cookie set inside a channel, so none reaches the caller; a Location out of the mesh origin is dropped, since a follower such as Effect's carries the request's DPoP proof across origins.
      headers: response.head.headers.flatMap(([name, value]): Array<[string, string]> =>
        name === "set-cookie" ||
        (name === "location" && URL.parse(value, target.url)?.origin !== target.url.origin)
          ? []
          : [[name, value]],
      ),
    });
  };

  const connectWebSocket: MeshSocketOpener["connectWebSocket"] = async (url, socketOptions) => {
    const target = meshTarget(url, "ws:");
    if (isMeshTransportError(target)) throw target;
    const identity = pinned(target.fingerprint);
    if (isMeshTransportError(identity)) throw identity;
    const upgradeUrl = new URL(target.url.href);
    upgradeUrl.protocol = "http:";
    // With frame parts on, the server sends no message over one part, so that is this socket's bound; without them the WebSocket client's own bound holds.
    const framed = target.url.searchParams.has(SOCKET_FRAME_PARTS_QUERY_PARAM);
    const { signal } = socketOptions;
    const socket = await onStream(target.fingerprint, identity, signal, (stream) =>
      connectMeshWebSocket(stream, {
        url: upgradeUrl.href,
        random: options.crypto.randomBytes,
        protocols: socketOptions.protocols,
        signal,
        ...(framed ? { maxMessageBytes: SOCKET_FRAME_PART_BYTES } : {}),
      }).catch((error: unknown) => {
        throw webSocketFailure(error, signal);
      }),
    );
    return withBoundedClose(socket, options.every);
  };

  return {
    fetch: meshFetch,
    connectWebSocket,
    close() {
      closed = true;
      entries.clear();
      for (const channel of opened) channel.close();
      opened.clear();
    },
  };
}

/** A socket whose close resets the stream if the server's close frame does not come in time. */
function withBoundedClose(
  socket: MeshWebSocket,
  every: MeshClientPlatform["every"],
): MeshWebSocket {
  return {
    get protocol() {
      return socket.protocol;
    },
    send: (data) => socket.send(data),
    ping: (data) => socket.ping(data),
    receive: () => socket.receive(),
    close: async (code, reason) => {
      const bound = abortAfter(every, MESH_SOCKET_CLOSE_TIMEOUT_MS);
      try {
        return await socket.close(code, reason, { signal: bound.signal });
      } finally {
        bound.cancel();
      }
    },
  };
}

function joined(parts: ReadonlyArray<Uint8Array>): Uint8Array<ArrayBuffer> {
  const out = new Uint8Array(parts.reduce((total, part) => total + part.length, 0));
  let offset = 0;
  for (const part of parts) {
    out.set(part, offset);
    offset += part.length;
  }
  return out;
}

/** The fetch outcome of an HTTP client failure: an abort rejects with the signal's reason, as `fetch` does. */
function httpFailure(error: unknown, signal: AbortSignal): unknown {
  if (isMeshTransportError(error)) return error;
  if (!isMeshHttpError(error)) return error;
  switch (error.reason) {
    case "aborted":
      return signal.aborted ? signal.reason : failed("closed", error.detail);
    case "invalid_input":
      return failed("invalid_request", error.detail);
    case "malformed":
    case "too_large":
      return failed("incompatible", error.detail);
    case "truncated":
    case "stream_failed":
    case "body_failed":
      return failed("closed", error.detail);
  }
}

/** A `retry-after` in delta seconds (RFC 9110 section 10.2.3) that is a safe integer; an HTTP date, a value too large to count exactly or anything else leaves the wait to the caller's own backoff. */
function retryAfterSeconds(headers: MeshWebSocketRefusal["headers"]): number | undefined {
  const value = headers.find(([name]) => name === "retry-after")?.[1];
  if (value === undefined || !/^\d+$/u.test(value)) return undefined;
  const seconds = Number(value);
  return Number.isSafeInteger(seconds) ? seconds : undefined;
}

/**
 * What a status answer to the socket's upgrade says, as the server means it. A channel hands its streams straight to the pinned machine's own HTTP server, so every status is that machine's: 401 for a credential it refuses (`failEnvironmentAuthInvalid` on `/ws`), 403 for a scope the credential lacks (the media and speech upgrades), 408, 500 and any other 5xx for a request it failed or timed out, 429 and 503 for a machine too busy for it, and any other status (a 404 for a path it does not serve, a 426 for an orchestration protocol it does not speak) for a socket it cannot serve, which is the machine being incompatible.
 */
function refusalFailure(answer: MeshWebSocketRefusal, detail: string): MeshTransportError {
  const { status } = answer;
  if (status === 401) return failed("credential_refused", detail);
  if (status === 403) return failed("permission_refused", detail);
  if (status === 429 || status === 503) {
    const seconds = retryAfterSeconds(answer.headers);
    return new MeshTransportError({
      failure: "busy",
      detail,
      ...(seconds === undefined ? {} : { retryAfterSeconds: seconds }),
    });
  }
  if (status === 408 || status >= 500) return failed("server_error", detail);
  return failed("incompatible", detail);
}

/** The socket's failure, by its cause: an abort rejects with the signal's reason, a stream that went away is transient, a status answer maps by its status (`refusalFailure`), and a failed handshake check or a protocol fault is the machine being incompatible. */
function webSocketFailure(error: unknown, signal: MeshQueueSignal): unknown {
  if (isMeshTransportError(error)) return error;
  if (!isMeshWebSocketError(error)) return error;
  switch (error.reason) {
    case "invalid_input":
      return failed("invalid_request", error.detail);
    case "random_failed":
      return failed("random_failed", error.detail);
    case "handshake_failed":
      return error.answer === undefined
        ? failed("incompatible", error.detail)
        : refusalFailure(error.answer, error.detail);
    case "protocol_error":
    case "invalid_payload":
    case "message_too_big":
      return failed("incompatible", error.detail);
    case "stream_failed":
      return failed("closed", error.detail);
    case "aborted":
      return signal.reason;
  }
}
