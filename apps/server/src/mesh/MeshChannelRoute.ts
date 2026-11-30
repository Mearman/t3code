// @effect-diagnostics nodeBuiltinImport:off - Streams go to this server's Node listener.
import * as NodeHttp from "node:http";
import * as NodeCrypto from "node:crypto";
import * as NodeNet from "node:net";

import * as NodeHttpServerRequest from "@effect/platform-node/NodeHttpServerRequest";
import { MESH_CHANNEL_PROTOCOL, MESH_CHANNEL_ROUTE } from "@t3tools/contracts";
import { meshEarlyFirstMessage, RESUME_NOTICE } from "@t3tools/shared/mesh/resumption";
import {
  acceptMeshEarlyFirstMessage,
  acceptMeshInitiator,
  createMeshChannel,
  createMeshRecordReader,
  isMeshPeerViolation,
  MESH_SUPPORTED_FEATURES,
  MESH_TICKET_BYTES,
  type MeshAcceptedInitiator,
  type MeshChannel,
  MESH_RECORD_HEADER_BYTES,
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

/** Sources whose rate is tracked at once; what happens beyond them is the rate's `overflow`. */
export const MAX_RATED_SOURCES = 4096;

/**
 * The rate of anonymous admissions per source (an IPv6 /64 counting as one): a burst, then one per refill, so a source that opens and drops channels in a loop runs a bounded number of key agreements per refill. A source is forgotten only once its bucket has refilled, when it is no different from one never seen, so forgetting gives no source a fresh burst. When the table is full and its least recent source has not refilled, `overflow` decides. With `"shared"`, a newcomer is admitted from one bucket that every untracked source shares, so the total stays bounded however many sources a sender cycles through; while a sender keeps the table full of sources still refilling, a new or forgotten legitimate source shares that bucket with the sender, so the bound is kept at the cost of such sources' first channels. With `"evict"`, the least recent source is forgotten and the newcomer starts with a full burst, so no source's take ever depends on another's: a source is refused only for its own takes, and forgetting it can only give it a fresh burst. That bounds a source only while the table still holds it: a sender cycling more sources than the table holds is forgotten before each source returns, so nothing bounds its takes but how fast it sends.
 */
export const makeAdmissionRate = (
  limits: { readonly admissionBurst: number; readonly admissionRefill: Duration.Duration },
  now: () => number,
  overflow: "shared" | "evict",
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
          overflow === "shared" &&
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
      // A source `take` did not track was charged to the shared bucket, only with `"shared"`.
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
 * in an early first message at the upgrade and is spent in the step that checks it, so no stalled
 * attempt holds one. In memory only; `now` is monotonic milliseconds, so a step moves no expiry.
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
  readonly anonymous: ReturnType<typeof makeChannelAdmissions>;
  readonly authenticated: ReturnType<typeof makeChannelAdmissions>;
  readonly rate: ReturnType<typeof makeAdmissionRate>;
  /**
   * Early first messages read per source, each one X25519 agreement, given back for good
   * tickets, so only a source sending false ones runs dry; never shared between sources.
   */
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
const decoder = new TextDecoder();
const silent = { data: () => {}, end: () => {}, reset: () => {}, credit: () => {} };

const serveChannel = Effect.fn("MeshChannel.serve")(function* (
  state: RouteState,
  input: {
    /** Completes the upgrade, custom or WebSocket, and gives its records. */
    readonly open: Effect.Effect<MeshRecordPipe, MeshRecordPipeError, Scope.Scope>;
    readonly connection: NodeHttp.IncomingMessage["socket"];
    readonly clientAddress: string;
    readonly server: NodeHttp.Server;
    /** The admitted pool slot; promotion swaps it for an authenticated one. */
    release: () => void;
    authenticated: boolean;
    /**
     * The handshake already answered at the upgrade, when an early first message brought a good
     * ticket that bought `release`, an authenticated slot: the reply goes out in place of the
     * certificate. Undefined for any other upgrade, which runs the handshake after it.
     */
    readonly resumed: MeshAcceptedInitiator | undefined;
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
  // A resumed channel's slot was bought by its ticket alone, so it is evictable from the upgrade on.
  if (input.resumed !== undefined) holdOnTicket(input.release);
  const writer = yield* input.open;
  // Reported as the WebSocket's close code; finalizers run last first, so this one sees the end.
  let ending: MeshChannelEnd = "closed";
  yield* Effect.addFinalizer(() => Effect.sync(() => writer.end(ending)));
  const nextRecord = writer.nextRecord;
  const handshake = yield* Effect.gen(function* () {
    // A resumed channel's reply goes in place of the certificate: the initiator knows it by size.
    if (input.resumed !== undefined) {
      yield* writer.write(input.resumed.reply);
      return input.resumed;
    }
    yield* writer.write(yield* key.certificateRecord);
    const first = yield* nextRecord;
    const accepted = yield* Effect.try({
      try: () =>
        acceptMeshInitiator({
          staticKey: key.staticKey,
          first,
          features: state.limits.features,
          crypto: nodeMeshCrypto,
        }),
      catch: (cause) => new MeshHandshakeRefused({ cause }),
    }).pipe(Effect.tapError(() => Effect.sync(() => (ending = "violation"))));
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
  // Sent with the certificate as it is now, so an initiator's next early message uses a current
  // expiry, however long it has resumed without a certificate on the wire.
  const certificate = Base64Url.encode(
    (yield* key.certificateRecord).subarray(MESH_RECORD_HEADER_BYTES),
  );
  const sendTicket = () => {
    channel.open(
      "control",
      encoder.encode(`ticket ${state.tickets.issue()} ${certificate}`),
      silent,
    );
  };
  // Only an initiator that said it can resume, inside the channel, is ever sent a ticket: an
  // earlier build would put any ticket it holds in the clear on its next upgrade.
  let resumable = input.resumed !== undefined;
  let ticketIssued = false;
  const offerTicket = () => {
    if (ticketIssued || !resumable || !credentialSeen || !input.authenticated || channel.closed) {
      return;
    }
    ticketIssued = true;
    sendTicket();
  };
  /**
   * A credential seen inside: the channel is a trusted machine's. It moves to the authenticated
   * pool when it has room, and only now is handed a ticket for its next channel.
   */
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
    offerTicket();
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
    accept: (streamId, kind, head) => {
      // An initiator that can resume says so once; the notice is read and refused like any other.
      if (kind === "control" && decoder.decode(head) === RESUME_NOTICE) {
        resumable = true;
        offerTicket();
        return undefined;
      }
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

/**
 * Where an upgrade carries an early first message, ticket inside (`startMeshResumption`): this
 * header, or a `t3-mesh-ticket.<field>` subprotocol from a page. An earlier build sent its ticket
 * itself here, in the clear; that value is no early message, and is ignored.
 */
const TICKET_FIELD = "t3-mesh-ticket";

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

/**
 * Reads an early first message at the upgrade. A good ticket buys a free authenticated slot, and only then is the reply written (`resumed`); a good ticket that finds the pool full, or whose reply could not be written, is returned as `good` alone, for the caller to spend unless it answers 503. A false or spent ticket costs one X25519 agreement, one ChaCha20-Poly1305 open, a 32-byte random draw and a ticket-rate token from its own source; a good one gives the token back. Undefined, the caller then admitting a first contact or answering 503, for: no early message; a source out of tokens, whose field is not read; a field that fails to read, a false or malformed one keeping its token spent, a fault on this side (the provider or the random draw) giving it back; and a false or spent ticket. A field not read leaves a good ticket in it good until it expires.
 */
const resume = (state: RouteState, clientAddress: string, early: Uint8Array | undefined) => {
  if (early === undefined || !state.ticketRate.take(clientAddress)) return undefined;
  let good: Uint8Array | undefined;
  let release: (() => void) | undefined;
  let accepted: MeshAcceptedInitiator | undefined;
  try {
    accepted = acceptMeshEarlyFirstMessage({
      staticKey: state.key.staticKey,
      first: early,
      features: state.limits.features,
      crypto: nodeMeshCrypto,
      admits: (ticket) => {
        if (!state.tickets.valid(ticket)) return false;
        good = ticket;
        state.ticketRate.refund(clientAddress);
        // A free slot only: a ticket alone never takes another ticket-only channel's, which only
        // a credential may.
        release = state.authenticated.acquire(clientAddress);
        return release !== undefined;
      },
    });
  } catch (error) {
    // After `admits` took a good ticket, only a fault on this side writing the reply: the slot
    // goes back, and the ticket is settled as one that bought none.
    release?.();
    if (good !== undefined) return { good, resumed: undefined };
    // A false or malformed field keeps its token spent. A fault on this side reading one read
    // nothing: the token goes back, and the ticket, unread, stays good.
    if (!isMeshPeerViolation(error)) state.ticketRate.refund(clientAddress);
    return undefined;
  }
  if (good === undefined) return undefined;
  return {
    good,
    resumed: accepted !== undefined && release !== undefined ? { release, accepted } : undefined,
  };
};

/** An anonymous slot for an upgrade not resumed on a ticket, spending an admission from the source's rate; none when the pool or the rate is spent. */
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
  // A page can set only a subprotocol; anything else may send the header. A value that is not an
  // early first message, an earlier build's clear ticket included, is ignored, never refused, so
  // that build's upgrade is admitted as any first contact is.
  const field = offer?.ticket ?? request.headers[TICKET_FIELD];
  const read = resume(state, clientAddress, meshEarlyFirstMessage(field));
  const resumed = read?.resumed;
  const release = resumed?.release ?? acquireSlot(state, clientAddress);
  // A good ticket read here and answered 503 stays good; answered anything else, it is spent in
  // this step. A field not read (refused before, its source's tokens spent, a fault reading it,
  // or a connection lost first) leaves its ticket good until it expires.
  if (release === undefined) {
    return HttpServerResponse.text("Too Many Channels", {
      status: 503,
      headers: { "retry-after": "30" },
    });
  }
  if (read !== undefined) state.tickets.spend(read.good);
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
    resumed: resumed?.accepted,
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
      anonymous: makeChannelAdmissions(limits.anonymous),
      authenticated: makeChannelAdmissions(limits.authenticated),
      // Monotonic, so a wall-clock step (an NTP correction, a resumed machine) never reaches the rate.
      rate: makeAdmissionRate(limits.anonymous, () => monotonicMillis(clock), "shared"),
      // Never shared between sources: a linked machine's good ticket meets only its own source's.
      ticketRate: makeAdmissionRate(limits.anonymous, () => monotonicMillis(clock), "evict"),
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
