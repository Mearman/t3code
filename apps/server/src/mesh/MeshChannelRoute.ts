// @effect-diagnostics nodeBuiltinImport:off - Streams go to this server's Node listener.
import * as NodeHttp from "node:http";
import * as NodeCrypto from "node:crypto";
import * as NodeNet from "node:net";

import * as NodeHttpServerRequest from "@effect/platform-node/NodeHttpServerRequest";
import { MESH_CHANNEL_PROTOCOL, MESH_CHANNEL_RESUME, MESH_CHANNEL_ROUTE } from "@t3tools/contracts";
import {
  acceptMeshInitiator,
  createMeshChannel,
  createMeshRecordReader,
  MESH_SUPPORTED_FEATURES,
  MESH_TICKET_BYTES,
  type MeshChannel,
  meshFirstMessageCarriesTicket,
} from "@t3tools/shared/mesh/channel";
import { MESH_MAX_STREAMS, MESH_STREAM_WINDOW_BYTES } from "@t3tools/shared/mesh/mux";
import { meshListenerStreamKinds } from "@t3tools/shared/mesh/streamKinds";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Base64Url from "effect/encoding/Base64Url";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Predicate from "effect/Predicate";
import * as Queue from "effect/Queue";
import * as Schema from "effect/Schema";
import type * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";
import * as HttpRouter from "effect/http/HttpRouter";
import * as HttpServerRequest from "effect/http/HttpServerRequest";
import * as HttpServerResponse from "effect/http/HttpServerResponse";
import type * as Socket from "effect/socket/Socket";

import { resolveClientIpAddress } from "../auth/utils.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as MeshChannelKey from "./MeshChannelKey.ts";
import { nodeMeshCrypto } from "./MeshCrypto.ts";
import {
  admitsMeshOrigin,
  MeshChannelOrigins,
  type MeshHandshakeArrival,
} from "./MeshChannelOrigins.ts";
import {
  acceptMeshWebSocket,
  meshWebSocketOffer,
  type MeshChannelEnd,
  type MeshRecordPipe,
  type MeshRecordPipeError,
  socketClosed,
} from "./MeshChannelWebSocket.ts";
import { MeshStreamSocket } from "./MeshStreamSocket.ts";

/** One pool's bounds: channels at once in total and from one source. */
interface PoolLimits {
  readonly maxOpen: number;
  readonly maxPerSource: number;
  /** With no whole record either way for this long, the channel closes, streams or not. */
  readonly idleLimit: Duration.Duration;
}

/**
 * What bounds the channels this machine answers. A channel is anonymous until a request inside it
 * presents a credential this machine issued (a link's bearer, an MCP client's or a client
 * session); then it moves to the authenticated pool, which anonymous channels cannot fill.
 */
export const MeshChannelLimits = Context.Reference("t3/mesh/MeshChannelRoute/Limits", {
  defaultValue: () => ({
    anonymous: {
      maxOpen: 16,
      maxPerSource: 4,
      idleLimit: Duration.seconds(30),
      /** It stops taking streams this long after it opened, and its open ones get `drainGrace`. */
      lifetime: Duration.minutes(2),
      drainGrace: Duration.seconds(30),
      /** Admissions one source may start at once, each a key agreement; one more each refill. */
      admissionBurst: 8,
      admissionRefill: Duration.seconds(3),
    },
    // No lifetime: its initiator holds a credential, and closing it would cut long-lived streams.
    authenticated: { maxOpen: 32, maxPerSource: 8, idleLimit: Duration.minutes(5) },
    /**
     * Upgrades marked as resuming, waiting for the first handshake message that carries their
     * ticket. A full stage drops its oldest waiter rather than refuse, so stalled upgrades cannot
     * keep out one that is about to present a ticket.
     */
    resuming: { maxOpen: 16, maxPerSource: 4 },
    /** An initiator that has not sent its handshake message by then is dropped. */
    handshakeDeadline: Duration.seconds(10),
    /** What the handshake offers initiators; an earlier build offered none. */
    features: MESH_SUPPORTED_FEATURES,
    /** A resumption ticket admits one later channel straight to the authenticated pool. */
    ticketLifetime: Duration.hours(24),
    // Data waits on credit, so a reader that keeps up never queues more than every stream's window.
    maxQueuedBytes: MESH_MAX_STREAMS * MESH_STREAM_WINDOW_BYTES + 1024 * 1024,
  }),
});
type Limits = typeof MeshChannelLimits.Service;

/** A resuming upgrade's first message found no slot for it: closed unanswered. */
class MeshChannelFull extends Schema.TaggedError<MeshChannelFull>()("MeshChannelFull", {}) {}

/** The initiator's first message was not one this responder can answer. */
class MeshHandshakeRefused extends Schema.TaggedError<MeshHandshakeRefused>()(
  "MeshHandshakeRefused",
  { cause: Schema.Defect() },
) {}

/** One IPv6 host commonly holds a whole /64, so the per-source cap counts the /64. */
const sourceOf = (address: string) => {
  const bare = address.split("%")[0] ?? address;
  if (!NodeNet.isIPv6(bare) || bare.toLowerCase().startsWith("::ffff:")) return address;
  const [head = "", tail] = bare.split("::");
  const left = head === "" ? [] : head.split(":");
  const right = tail === undefined || tail === "" ? [] : tail.split(":");
  const zeros =
    tail === undefined ? [] : Array.from({ length: 8 - left.length - right.length }, () => "0");
  const prefix = [...left, ...zeros, ...right]
    .slice(0, 4)
    .map((group) => Number.parseInt(group, 16).toString(16));
  return `${prefix.join(":")}::/64`;
};

/** Admission to the channel route: a slot each, within a total and a per-source cap. */
export const makeChannelAdmissions = (limits: Pick<PoolLimits, "maxOpen" | "maxPerSource">) => {
  const bySource = new Map<string, number>();
  let total = 0;
  return {
    acquire(address: string) {
      const source = sourceOf(address);
      const fromSource = bySource.get(source) ?? 0;
      if (total >= limits.maxOpen || fromSource >= limits.maxPerSource) return undefined;
      total += 1;
      bySource.set(source, fromSource + 1);
      return () => {
        total -= 1;
        const left = (bySource.get(source) ?? 1) - 1;
        if (left === 0) bySource.delete(source);
        else bySource.set(source, left);
      };
    },
    /** Whether `address`'s source holds as many slots as one source may. */
    sourceFull(address: string) {
      return (bySource.get(sourceOf(address)) ?? 0) >= limits.maxPerSource;
    },
  };
};

/** Sources whose rate is tracked at once; beyond them, untracked sources share one bucket. */
export const MAX_RATED_SOURCES = 4096;

/**
 * The rate of anonymous admissions per source (an IPv6 /64 counting as one): a burst, then one per refill, so a source that opens and drops channels in a loop runs a bounded number of key agreements per refill. A source is forgotten only once its bucket has refilled, when it is no different from one never seen, so forgetting gives no source a fresh burst. When the table is full and its least recent source has not refilled, a newcomer is admitted from one bucket that every untracked source shares, so the total stays bounded however many sources a sender cycles through. While a sender keeps the table full of sources still refilling, a new or forgotten legitimate source shares that one bucket with the sender: the bound on key agreements is kept at the cost of such sources' first channels.
 */
export const makeAdmissionRate = (
  limits: { readonly admissionBurst: number; readonly admissionRefill: Duration.Duration },
  now: () => number,
) => {
  type Bucket = { tokens: number; at: number };
  // In order of last use: every take moves its source to the end, so the first has waited longest.
  const buckets = new Map<string, Bucket>();
  let untracked: Bucket = { tokens: limits.admissionBurst, at: now() };
  const refillMillis = Duration.toMillis(limits.admissionRefill);
  // `now` must be monotonic: the time between takes is what refills a bucket, so a clock that stepped back and then returned would count the return as refill. Elapsed time is clamped at zero, so a take after a backwards step refills nothing and stores the earlier time, and later refills count from that take.
  const tokensAt = (bucket: Bucket, t: number) =>
    Math.min(limits.admissionBurst, bucket.tokens + Math.max(0, t - bucket.at) / refillMillis);
  /** Spends one token if the bucket holds one, and records it as of `at`. */
  const spend = (tokens: number, at: number): [boolean, Bucket] =>
    tokens >= 1 ? [true, { tokens: tokens - 1, at }] : [false, { tokens, at }];
  return {
    take(address: string) {
      const source = sourceOf(address);
      const t = now();
      const bucket = buckets.get(source);
      if (bucket === undefined && buckets.size >= MAX_RATED_SOURCES) {
        const leastRecent = buckets.entries().next();
        if (
          leastRecent.done !== true &&
          tokensAt(leastRecent.value[1], t) < limits.admissionBurst
        ) {
          const [admitted, next] = spend(tokensAt(untracked, t), t);
          untracked = next;
          return admitted;
        }
        if (leastRecent.done !== true) buckets.delete(leastRecent.value[0]);
      }
      buckets.delete(source);
      const [admitted, next] =
        bucket === undefined ? spend(limits.admissionBurst, t) : spend(tokensAt(bucket, t), t);
      buckets.set(source, next);
      return admitted;
    },
    /** Gives back the token the last `take` for `address` spent, in the same synchronous step. */
    refund(address: string) {
      const bucket = buckets.get(sourceOf(address));
      // A source `take` did not track was charged to the shared bucket.
      const charged = bucket ?? untracked;
      charged.tokens = Math.min(limits.admissionBurst, charged.tokens + 1);
    },
  };
};

/** Records from the connection, the handshake's first, then the channel's. */
const recordsFrom = (reader: Socket.Reader) => {
  const split = createMeshRecordReader();
  const ready: Array<Uint8Array> = [];
  return Effect.gen(function* () {
    while (true) {
      const record = ready.shift();
      if (record !== undefined) return record;
      for (const chunk of yield* reader.pull) {
        if (typeof chunk !== "string") ready.push(...split.push(chunk));
      }
    }
  });
};

const NANOS_PER_MILLI = BigInt(1_000_000);
/** Milliseconds on `clock`'s monotonic time, for measuring how long something has lasted. */
const monotonicMillis = (clock: Clock.Clock) =>
  Number(clock.monotonicTimeNanosUnsafe() / NANOS_PER_MILLI);

/**
 * Single-use tickets for a credentialed channel's next one, past a full anonymous pool. One rides
 * in the first handshake message and is spent in the step that checks it, so no stalled attempt
 * holds one. In memory only; `now` is monotonic milliseconds, so a wall-clock step moves no expiry.
 */
export const makeTickets = (lifetime: Duration.Duration, now: () => number) => {
  const issued = new Map<string, number>();
  const valid = (ticket: string) => {
    const expiry = issued.get(ticket);
    return expiry !== undefined && expiry > now();
  };
  return {
    /** A new ticket, in the `ticket <t>` notice's base64url, of `MESH_TICKET_BYTES` bytes. */
    issue() {
      const expiresAt = now() + Duration.toMillis(lifetime);
      for (const [ticket, expiry] of issued) if (expiry <= now()) issued.delete(ticket);
      const ticket = Base64Url.encode(NodeCrypto.randomBytes(MESH_TICKET_BYTES));
      issued.set(ticket, expiresAt);
      return ticket;
    },
    /** Whether `ticket` is one this machine issued that has neither expired nor been spent. */
    valid(ticket: Uint8Array) {
      return valid(Base64Url.encode(ticket));
    },
    /** Spends `ticket`: it admits no further channel. */
    spend(ticket: Uint8Array) {
      issued.delete(Base64Url.encode(ticket));
    },
  };
};

/**
 * Upgrades waiting for their first handshake message, bounded in total and per source. A new one
 * always gets in: when the bound is met, the waiter that has waited longest goes, from the new
 * one's own source if that source is at its cap, otherwise from any, as `evict` closes it.
 */
export const makeWaiting = (limits: {
  readonly maxOpen: number;
  readonly maxPerSource: number;
}) => {
  // In order of arrival, so the first is the one that has waited longest.
  const waiters = new Set<{ readonly source: string; readonly evict: () => void }>();
  return {
    /** Admits a waiter from `address`; the returned function ends its wait. */
    enter(address: string, evict: () => void) {
      const source = sourceOf(address);
      const own = [...waiters].filter((waiter) => waiter.source === source);
      const oldest =
        own.length >= limits.maxPerSource
          ? own[0]
          : waiters.size >= limits.maxOpen
            ? waiters.values().next().value
            : undefined;
      if (oldest !== undefined) {
        waiters.delete(oldest);
        oldest.evict();
      }
      const waiter = { source, evict };
      waiters.add(waiter);
      return () => {
        waiters.delete(waiter);
      };
    },
  };
};

/**
 * A channel holding an authenticated slot on a ticket alone, from admission until a credential
 * shows on it. A credentialed channel the pool refuses takes such a slot (see `evictionFor`):
 * `evict` frees it at once and closes that channel, handshaking or not.
 */
export interface Provisional {
  readonly source: string;
  readonly evict: () => void;
}

/**
 * The ticket-only channel whose slot a credentialed channel from `address` takes when the
 * authenticated pool refuses it, or undefined if freeing none would admit it. A source at its own
 * cap gains only by freeing one of its own; otherwise any source's frees a total slot.
 */
export const evictionFor = <P extends Provisional>(
  provisionals: Iterable<P>,
  self: P | undefined,
  address: string,
  admissions: Pick<ReturnType<typeof makeChannelAdmissions>, "sourceFull">,
) => {
  const own = sourceOf(address);
  const sourceFull = admissions.sourceFull(address);
  for (const other of provisionals) {
    if (other !== self && (!sourceFull || sourceOf(other.source) === own)) return other;
  }
  return undefined;
};

interface RouteState {
  readonly provisional: Set<Provisional>;
  readonly waiting: ReturnType<typeof makeWaiting>;
  readonly anonymous: ReturnType<typeof makeChannelAdmissions>;
  readonly authenticated: ReturnType<typeof makeChannelAdmissions>;
  readonly rate: ReturnType<typeof makeAdmissionRate>;
  /** Key agreements spent reading tickets that turned out false, so only a false-ticket sender runs dry. */
  readonly ticketRate: ReturnType<typeof makeAdmissionRate>;
  readonly origins: typeof MeshChannelOrigins.Service;
  readonly tickets: ReturnType<typeof makeTickets>;
  readonly key: MeshChannelKey.MeshChannelKey["Service"];
  readonly settings: ServerSettings.ServerSettingsService["Service"];
  readonly limits: Limits;
  /** Closes every channel admitted, handshaking or open. */
  readonly open: Set<() => void>;
}

const encoder = new TextEncoder();
const silent = { data: () => {}, end: () => {}, reset: () => {}, credit: () => {} };

const serveChannel = Effect.fn("MeshChannel.serve")(function* (
  state: RouteState,
  input: {
    /** Completes the upgrade, custom or WebSocket, and gives its records. */
    readonly open: Effect.Effect<MeshRecordPipe, MeshRecordPipeError, Scope.Scope>;
    readonly connection: NodeHttp.IncomingMessage["socket"];
    readonly clientAddress: string;
    readonly server: NodeHttp.Server;
    /** The admitted pool slot, if any yet; promotion swaps it for an authenticated one. */
    release: () => void;
    authenticated: boolean;
    /**
     * Marked as resuming: it holds no slot until its first handshake message, which may carry a
     * ticket, and waits for that message in `state.waiting` instead.
     */
    readonly resuming: boolean;
  },
) {
  const { key, limits } = state;
  const { connection, server } = input;
  // However the channel ends (linking off, overflow, a violation), the connection goes with it.
  const closing = yield* Queue.unbounded<void>();
  const closeNow = () => {
    Queue.offerUnsafe(closing, undefined);
  };
  state.open.add(closeNow);
  yield* Effect.addFinalizer(() => Effect.sync(() => state.open.delete(closeNow)));
  // A ticket admits a channel to the authenticated pool, but it stays only once a credential shows:
  // a ticket read off the wire buys no more than an anonymous channel's life.
  let credentialSeen = false;
  // On a ticket alone, this channel's slot is one a credentialed channel may take, from the moment
  // the ticket bought it until a credential shows.
  let provisional: Provisional | undefined;
  const holdOnTicket = (release: () => void) => {
    input.release = release;
    input.authenticated = true;
    const held: Provisional = {
      source: input.clientAddress,
      evict: () => {
        input.release();
        input.release = () => {};
        closeNow();
      },
    };
    provisional = held;
    state.provisional.add(held);
  };
  yield* Effect.addFinalizer(() =>
    Effect.sync(() => {
      if (provisional !== undefined) state.provisional.delete(provisional);
    }),
  );
  /**
   * An authenticated slot, taking one held on a ticket alone if the pool is full. Its own source
   * at its cap can gain only by freeing one of that source's; otherwise any source's will do.
   */
  const acquireAuthenticated = () => {
    const acquired = state.authenticated.acquire(input.clientAddress);
    if (acquired !== undefined) return acquired;
    const candidate = evictionFor(
      state.provisional,
      provisional,
      input.clientAddress,
      state.authenticated,
    );
    if (candidate === undefined) return undefined;
    state.provisional.delete(candidate);
    candidate.evict();
    return state.authenticated.acquire(input.clientAddress);
  };
  // A resuming upgrade waits for its first message in a stage of its own, which drops its oldest
  // waiter when full, so upgrades that never send one cannot keep out one about to show a ticket.
  let leaveWaiting = input.resuming ? state.waiting.enter(input.clientAddress, closeNow) : () => {};
  yield* Effect.addFinalizer(() => Effect.sync(() => leaveWaiting()));
  /** An anonymous slot for a resuming upgrade, spending an admission from the source's rate. */
  const takeAnonymous = () => {
    const release = state.anonymous.acquire(input.clientAddress);
    if (release === undefined) return false;
    if (!state.rate.take(input.clientAddress)) {
      release();
      return false;
    }
    input.release = release;
    return true;
  };
  /**
   * The channel's slot, decided from its first handshake message before any reply: a ticket in it
   * that is valid buys an authenticated slot and is spent in the same step; anything else needs an
   * anonymous one. Undefined when there is no slot, and the connection closes unanswered.
   */
  const admit = (first: Uint8Array) => {
    const ticketed = meshFirstMessageCarriesTicket(first);
    if (input.resuming) {
      leaveWaiting();
      leaveWaiting = () => {};
      // A ticket is read only after a key agreement, so presenting one spends a token from the
      // source's ticket rate, given back when the ticket is good: only false tickets drain it.
      if (ticketed ? !state.ticketRate.take(input.clientAddress) : !takeAnonymous()) {
        return undefined;
      }
    }
    const accepted = acceptMeshInitiator({
      staticKey: key.staticKey,
      first,
      features: state.limits.features,
      crypto: nodeMeshCrypto,
    });
    const ticket = accepted.ticket;
    if (ticket !== undefined && state.tickets.valid(ticket)) {
      // A free slot only: a ticket alone never takes another ticket-only channel's, which only a
      // credential may.
      const release = state.authenticated.acquire(input.clientAddress);
      if (release !== undefined) {
        state.tickets.spend(ticket);
        if (input.resuming) state.ticketRate.refund(input.clientAddress);
        else input.release();
        holdOnTicket(release);
      }
    }
    // A ticket that bought nothing leaves an ordinary first contact, rated as one.
    if (input.resuming && ticketed && !input.authenticated && !takeAnonymous()) {
      return undefined;
    }
    return accepted;
  };
  const writer = yield* input.open;
  // Reported as the WebSocket's close code; finalizers run last first, so this one sees the end.
  let ending: MeshChannelEnd = "closed";
  yield* Effect.addFinalizer(() => Effect.sync(() => writer.end(ending)));
  const nextRecord = writer.nextRecord;
  const handshake = yield* Effect.gen(function* () {
    yield* writer.write(yield* key.certificateRecord);
    const first = yield* nextRecord;
    const accepted = yield* Effect.try({
      try: () => admit(first),
      catch: (cause) => new MeshHandshakeRefused({ cause }),
    }).pipe(Effect.tapError(() => Effect.sync(() => (ending = "violation"))));
    if (accepted === undefined) return yield* new MeshChannelFull();
    yield* writer.write(accepted.reply);
    return accepted;
  }).pipe(
    Effect.timeout(limits.handshakeDeadline),
    Effect.raceFirst(Queue.take(closing).pipe(Effect.andThen(Effect.interrupt))),
  );
  const clock = yield* Clock.Clock;
  // Monotonic, so a wall-clock step (an NTP correction, a resumed machine) never moves a deadline.
  const now = () => monotonicMillis(clock);
  const openedAt = now();
  let lastActivity = openedAt;
  let draining = false;
  let queuedBytes = 0;
  const outbox = yield* Queue.unbounded<Uint8Array>();
  yield* Queue.take(outbox).pipe(
    Effect.flatMap((record) =>
      writer.write(record).pipe(Effect.ensuring(Effect.sync(() => (queuedBytes -= record.length)))),
    ),
    Effect.forever,
    Effect.forkScoped,
  );
  // The outer connection's client, as the server would see it there: inner forwarding headers
  // are the initiator's own words, so `auth/utils` never trusts them on a mesh stream.
  const addresses = {
    remoteAddress: input.clientAddress,
    remotePort: connection.remotePort,
    localAddress: connection.localAddress,
    localPort: connection.localPort,
  };
  const listenerKinds = meshListenerStreamKinds(handshake.features);
  const sendTicket = () => {
    channel.open("control", encoder.encode(`ticket ${state.tickets.issue()}`), silent);
  };
  /**
   * A credential seen inside: the channel is a trusted machine's. It moves to the authenticated
   * pool when it has room, and only now is handed a ticket for its next channel.
   */
  let ticketIssued = false;
  const promote = () => {
    if (channel.closed) return;
    credentialSeen = true;
    if (provisional !== undefined) state.provisional.delete(provisional);
    if (!input.authenticated) {
      // A full pool leaves it anonymous for now; a later credentialed request tries again.
      const release = acquireAuthenticated();
      if (release === undefined) return;
      input.release();
      input.release = release;
      input.authenticated = true;
    }
    if (ticketIssued) return;
    ticketIssued = true;
    sendTicket();
  };
  const channel: MeshChannel = createMeshChannel({
    transport: handshake.transport,
    features: handshake.features,
    role: "responder",
    write: (record, kind) => {
      // A pong is a keepalive's answer, never activity: keepalives alone let an idle channel close.
      if (kind === "traffic") lastActivity = now();
      queuedBytes += record.length;
      // An initiator that stops reading cannot make this machine hold its replies.
      if (queuedBytes > limits.maxQueuedBytes) {
        ending = "abandoned";
        return channel.close();
      }
      Queue.offerUnsafe(outbox, record);
    },
    accept: (streamId, kind) => {
      if (!listenerKinds.has(kind)) return undefined;
      const stream = new MeshStreamSocket(channel, addresses);
      stream.onAuthenticated = promote;
      stream.attach(streamId);
      server.emit("connection", stream);
      return stream.handlers;
    },
    onClose: (violation) => {
      if (violation !== undefined) ending = "violation";
      closeNow();
    },
  });
  yield* Effect.addFinalizer(() => Effect.sync(() => channel.close()));
  const anonymous = limits.anonymous;
  const drainAt = openedAt + Duration.toMillis(anonymous.lifetime);
  const hardAt = drainAt + Duration.toMillis(anonymous.drainGrace);
  yield* Effect.gen(function* () {
    while (!channel.closed) {
      const t = now();
      const pool = input.authenticated ? limits.authenticated : anonymous;
      const idleAt = lastActivity + Duration.toMillis(pool.idleLimit);
      if (t >= idleAt) return;
      // Anonymous, or on a ticket alone: an anonymous channel's lifetime and grace bound it.
      if (!credentialSeen || !input.authenticated) {
        if (t >= hardAt) return;
        if (t >= drainAt && !draining) {
          // Past its lifetime: no new streams, and the initiator opens another channel for them.
          draining = true;
          channel.drain();
          channel.open("control", encoder.encode("drain"), silent);
        }
        // An empty drained channel stays until its initiator closes it or the grace ends, so a
        // stream opened before the notice arrived is refused, never cut by the channel closing.
      }
      const bounded = !credentialSeen || !input.authenticated;
      const next = Math.min(idleAt, bounded ? (draining ? hardAt : drainAt) : idleAt);
      const record = yield* nextRecord.pipe(Effect.timeoutOption(Duration.millis(next - t)));
      if (Option.isNone(record)) continue;
      if (channel.receive(record.value) === "traffic") lastActivity = now();
    }
  }).pipe(Effect.raceFirst(Queue.take(closing)));
});

/** What an earlier build sent its ticket in, before tickets moved inside the channel. */
const CLEAR_TICKET_HEADER = "t3-mesh-ticket";

/**
 * Where a handshake arrived, as the Origin rule reads it: the host the browser says it dialled, and the raw socket's two ends, never the forwarded client address.
 */
export const meshHandshakeArrival = (
  headers: Readonly<Record<string, string | undefined>>,
  connection: {
    readonly localAddress?: string | undefined;
    readonly remoteAddress?: string | undefined;
  },
): MeshHandshakeArrival => ({
  host: headers.host,
  forwardedHost: headers["x-forwarded-host"],
  localAddress: connection.localAddress,
  peerAddress: connection.remoteAddress,
});

/**
 * Whether a page's handshake is refused by the Origin rule. It is decided before the handshake can take a slot, spend a ticket or cost a key agreement, from the raw socket's two ends, never the forwarded client address.
 */
const refusesPage = Effect.fn("MeshChannel.refusesPage")(function* (
  state: RouteState,
  request: HttpServerRequest.HttpServerRequest,
  connection: NodeHttp.IncomingMessage["socket"],
) {
  const origin = request.headers.origin;
  if (origin === undefined) return false;
  const arrival = meshHandshakeArrival(request.headers, connection);
  return !admitsMeshOrigin(origin, arrival, yield* state.origins.known);
});

/** An anonymous slot for an upgrade not marked as resuming, spending an admission from the source's rate; none when the pool or the rate is spent. */
const acquireSlot = (state: RouteState, clientAddress: string) => {
  const release = state.anonymous.acquire(clientAddress);
  if (release === undefined) return undefined;
  if (state.rate.take(clientAddress)) return release;
  release();
  return undefined;
};

const handler = Effect.fn("MeshChannel.handle")(function* (state: RouteState) {
  const request = yield* HttpServerRequest.HttpServerRequest;
  // Served only while linking is on, and indistinguishable from no route at all while it is off.
  const current = yield* state.settings.getSettings.pipe(Effect.orElseSucceed(() => undefined));
  if (current?.linkedEnvironmentsEnabled !== true) {
    return HttpServerResponse.text("Not Found", { status: 404 });
  }
  const upgrade = request.headers.upgrade?.toLowerCase();
  // Browsers and React Native can send only the standard WebSocket handshake.
  const webSocket = upgrade === "websocket";
  if (upgrade !== MESH_CHANNEL_PROTOCOL && !webSocket) {
    return HttpServerResponse.text("Upgrade Required", {
      status: 426,
      headers: { upgrade: MESH_CHANNEL_PROTOCOL },
    });
  }
  const offer = webSocket
    ? meshWebSocketOffer(request.headers["sec-websocket-protocol"])
    : undefined;
  if (webSocket && offer === undefined) {
    return HttpServerResponse.text("Bad Request", { status: 400 });
  }
  const incoming = NodeHttpServerRequest.toIncomingMessage(request);
  const connection = incoming.socket;
  // Node records the listener on each socket it accepts; a stream inside a channel has none.
  const server = Predicate.hasProperty(connection, "server") ? connection.server : undefined;
  const clientAddress = resolveClientIpAddress(request);
  // An upgrade, either kind, arrives only on HTTP/1.1.
  if (
    !(incoming instanceof NodeHttp.IncomingMessage) ||
    !(server instanceof NodeHttp.Server) ||
    clientAddress === undefined
  ) {
    return HttpServerResponse.text("Not Found", { status: 404 });
  }
  if (yield* refusesPage(state, request, connection)) {
    return HttpServerResponse.text("Forbidden", { status: 403 });
  }
  // A ticket travels only inside the channel now, so an initiator still offering one in the clear is
  // refused outright rather than admitted with its ticket ignored.
  if (request.headers[CLEAR_TICKET_HEADER] !== undefined) {
    return HttpServerResponse.text("Bad Request", { status: 400 });
  }
  // A resuming upgrade takes its slot at its first message; any other takes an anonymous one now.
  const resuming = offer?.resuming ?? request.headers[MESH_CHANNEL_RESUME] !== undefined;
  const release = resuming ? () => {} : acquireSlot(state, clientAddress);
  if (release === undefined) {
    return HttpServerResponse.text("Too Many Channels", {
      status: 503,
      headers: { "retry-after": "30" },
    });
  }
  const open = webSocket
    ? acceptMeshWebSocket(incoming, connection)
    : Effect.gen(function* () {
        const socket = yield* request.upgrade;
        const reader = yield* socket.reader;
        const writer = yield* socket.writer;
        return {
          nextRecord: recordsFrom(reader),
          write: (record: Uint8Array) => writer.write(record),
          // Closing the scope closes the connection; a custom upgrade has no close code.
          end: () => {},
        } satisfies MeshRecordPipe;
      });
  const admitted = {
    open,
    connection,
    clientAddress,
    server,
    release,
    authenticated: false,
    resuming,
  };
  yield* serveChannel(state, admitted).pipe(
    Effect.scoped,
    Effect.ignoreCause,
    Effect.ensuring(Effect.sync(() => admitted.release())),
  );
  // The WebSocket answered the handshake itself; nothing may follow it on the socket.
  if (webSocket) yield* socketClosed(connection);
  return HttpServerResponse.empty();
});

/** The responder: the channel's handshake, then each stream replayed into this server. */
export const layer = Layer.unwrap(
  Effect.gen(function* () {
    const key = yield* MeshChannelKey.MeshChannelKey;
    const settings = yield* ServerSettings.ServerSettingsService;
    const limits = yield* MeshChannelLimits;
    const origins = yield* MeshChannelOrigins;
    const clock = yield* Clock.Clock;
    const open = new Set<() => void>();
    // Turning linking off closes every channel admitted, handshaking ones included.
    yield* settings.streamChanges.pipe(
      Stream.runForEach((changed) =>
        Effect.sync(() => {
          if (changed.linkedEnvironmentsEnabled) return;
          for (const close of open) close();
        }),
      ),
      Effect.forkScoped,
    );
    const state: RouteState = {
      provisional: new Set(),
      waiting: makeWaiting(limits.resuming),
      anonymous: makeChannelAdmissions(limits.anonymous),
      authenticated: makeChannelAdmissions(limits.authenticated),
      // Monotonic, so a wall-clock step (an NTP correction, a resumed machine) never reaches the rate.
      rate: makeAdmissionRate(limits.anonymous, () => monotonicMillis(clock)),
      ticketRate: makeAdmissionRate(limits.anonymous, () => monotonicMillis(clock)),
      origins,
      tickets: makeTickets(limits.ticketLifetime, () => monotonicMillis(clock)),
      key,
      settings,
      limits,
      open,
    };
    return HttpRouter.add("GET", MESH_CHANNEL_ROUTE, handler(state));
  }),
);
