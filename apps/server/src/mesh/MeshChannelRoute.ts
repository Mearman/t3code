// @effect-diagnostics nodeBuiltinImport:off - Streams go to this server's Node listener.
import * as NodeHttp from "node:http";
import * as NodeCrypto from "node:crypto";
import * as NodeNet from "node:net";

import * as NodeHttpServerRequest from "@effect/platform-node/NodeHttpServerRequest";
import { MESH_CHANNEL_PROTOCOL, MESH_CHANNEL_ROUTE } from "@t3tools/contracts";
import {
  acceptMeshInitiator,
  createMeshChannel,
  createMeshRecordReader,
  MESH_MAX_STREAMS,
  MESH_SUPPORTED_FEATURES,
  type MeshChannel,
} from "@t3tools/shared/mesh/channel";
import { MESH_STREAM_WINDOW_BYTES } from "@t3tools/shared/mesh/mux";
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
import * as Stream from "effect/Stream";
import * as HttpRouter from "effect/http/HttpRouter";
import * as HttpServerRequest from "effect/http/HttpServerRequest";
import * as HttpServerResponse from "effect/http/HttpServerResponse";
import type * as Socket from "effect/socket/Socket";

import { resolveClientIpAddress } from "../auth/utils.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as MeshChannelKey from "./MeshChannelKey.ts";
import { type MeshStreamAddresses, MeshStreamSocket } from "./MeshStreamSocket.ts";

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

/**
 * Attempts admitted on one ticket that may end without a finished handshake before the ticket is
 * void, so a holder that stalls its handshakes cannot keep a ticket, and its slot, for long.
 */
export const MESH_TICKET_MAX_FAILED_ATTEMPTS = 3;

/**
 * Single-use tickets for a credentialed channel's next one, past a full anonymous pool. One attempt
 * at a time claims a ticket at admission, spends it when its handshake finishes or gives it back
 * if it fails. In memory only: a restart makes the next channel anonymous again.
 */
export const makeTickets = (lifetime: Duration.Duration, now: () => number) => {
  const issued = new Map<string, number>();
  const claimed = new Set<string>();
  const failures = new Map<string, number>();
  const valid = (ticket: string | undefined): ticket is string => {
    if (ticket === undefined) return false;
    const expiry = issued.get(ticket);
    return expiry !== undefined && expiry > now();
  };
  return {
    issue() {
      const expiresAt = now() + Duration.toMillis(lifetime);
      for (const [ticket, expiry] of issued) {
        if (expiry > now()) continue;
        issued.delete(ticket);
        failures.delete(ticket);
      }
      const ticket = Base64Url.encode(NodeCrypto.randomBytes(32));
      issued.set(ticket, expiresAt);
      return ticket;
    },
    /** Whether `ticket` is one this machine issued that has neither expired nor been spent. */
    valid,
    /**
     * Claims a valid `ticket` for one channel's attempt; false if it is not valid or another
     * attempt holds it, so concurrent offers of one ticket admit at most one channel.
     */
    claim(ticket: string | undefined): ticket is string {
      if (!valid(ticket) || claimed.has(ticket)) return false;
      claimed.add(ticket);
      return true;
    },
    /** Gives up a claim that bought nothing, as when the pool was full, leaving the ticket. */
    release(ticket: string) {
      claimed.delete(ticket);
    },
    /**
     * Ends a claim whose attempt was admitted but never finished its handshake, leaving the
     * ticket for a retry until `MESH_TICKET_MAX_FAILED_ATTEMPTS` such attempts void it. A no-op
     * on a spent ticket.
     */
    fail(ticket: string) {
      if (!claimed.delete(ticket) || !issued.has(ticket)) return;
      const count = (failures.get(ticket) ?? 0) + 1;
      if (count < MESH_TICKET_MAX_FAILED_ATTEMPTS) failures.set(ticket, count);
      else {
        issued.delete(ticket);
        failures.delete(ticket);
      }
    },
    /** Spends `ticket`: it admits no further channel. */
    spend(ticket: string) {
      issued.delete(ticket);
      claimed.delete(ticket);
      failures.delete(ticket);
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

/** The pools and tickets of a route that admits channels itself; a relayed one has neither. */
interface RoutePools {
  readonly provisional: Set<Provisional>;
  readonly anonymous: ReturnType<typeof makeChannelAdmissions>;
  readonly authenticated: ReturnType<typeof makeChannelAdmissions>;
  readonly tickets: ReturnType<typeof makeTickets>;
}

export interface RouteState {
  readonly pools?: RoutePools;
  readonly key: MeshChannelKey.MeshChannelKey["Service"];
  readonly settings: ServerSettings.ServerSettingsService["Service"];
  readonly limits: Limits;
  /** Closes every channel admitted, handshaking or open. */
  readonly open: Set<() => void>;
}

const encoder = new TextEncoder();
const silent = { data: () => {}, end: () => {}, reset: () => {}, credit: () => {} };

/** Where a stream inside a channel went: the listener, and whether its channel was relayed. */
export interface MeshStreamOrigin {
  readonly server: NodeHttp.Server;
  readonly relayed: boolean;
}

const streamOrigins = new WeakMap<object, MeshStreamOrigin>();

/** The origin of `connection` when it is a stream inside a channel this server answered. */
export const meshStreamOrigin = (connection: object): MeshStreamOrigin | undefined =>
  streamOrigins.get(connection);

const TAKEN = Uint8Array.of(1);
const CONTROL_IGNORED = { data: () => {}, end: () => {}, reset: () => {}, credit: () => {} };

/** Marks `stream` as one inside a channel, so its handler never takes it for an outer socket. */
export const markMeshStream = (stream: object, origin: MeshStreamOrigin) => {
  streamOrigins.set(stream, origin);
};

/**
 * What decides a hello an initiator sends on a `control` stream: whether this machine takes the
 * channel as a route to the identity it proves. With none, every hello is refused.
 */
export const MeshInbound = Context.Reference("t3/mesh/MeshChannelRoute/MeshInbound", {
  defaultValue: () => ({
    /**
     * Decides a hello. `promote` moves the channel to the authenticated pool and says whether it
     * had room; a hello is taken only once it has, so a taken channel is never left anonymous.
     */
    hello: (_input: {
      readonly statement: Uint8Array;
      readonly handshakeHash: Uint8Array;
      readonly channel: MeshChannel;
      readonly promote: () => boolean;
      /** Runs `run` once the channel has closed and its streams are gone. */
      readonly onClosed: (run: () => void) => void;
    }): Effect.Effect<boolean> => Effect.succeed(false),
  }),
});

/**
 * Answers the channel's handshake on `request`'s upgraded connection, then hands each stream to
 * `origin.server` reporting `addresses` as its own.
 */
export const serveChannel = Effect.fn("MeshChannel.serve")(function* (
  state: RouteState,
  input: {
    readonly request: HttpServerRequest.HttpServerRequest;
    /** The source its pool slots are counted against. */
    readonly clientAddress: string;
    readonly addresses: MeshStreamAddresses;
    readonly origin: MeshStreamOrigin;
    /** The admitted pool slot; promotion swaps it for an authenticated one. */
    release: () => void;
    authenticated: boolean;
    /** The ticket this attempt claimed, spent once its handshake finishes. */
    readonly ticket: string | undefined;
    /** Decides a hello; absent for a channel that must never become a route, as a relayed one. */
    readonly inbound?: typeof MeshInbound.Service;
  },
) {
  const { key, limits } = state;
  const { addresses, origin, inbound } = input;
  const runFork = Effect.runForkWith(yield* Effect.context<never>());
  let helloSeen = false;
  // However the channel ends (linking off, overflow, a violation), the connection goes with it.
  const closing = yield* Queue.unbounded<void>();
  const closeNow = () => {
    Queue.offerUnsafe(closing, undefined);
  };
  state.open.add(closeNow);
  yield* Effect.addFinalizer(() => Effect.sync(() => state.open.delete(closeNow)));
  const { pools } = state;
  // A ticket admits a channel to the authenticated pool, but it stays only once a credential shows:
  // a ticket read off the wire buys no more than an anonymous channel's life. A channel admitted
  // elsewhere, as a relayed one is on the relay's session, needs none here.
  let credentialSeen = pools === undefined;
  // On a ticket alone, this channel's slot is one a credentialed channel may take, from admission:
  // an upgrade that never finishes its handshake holds nothing a linked machine cannot have. A
  // channel admitted elsewhere holds no slot here, so none can take it.
  const provisional: Provisional | undefined =
    pools !== undefined && input.authenticated
      ? {
          source: input.clientAddress,
          evict: () => {
            input.release();
            input.release = () => {};
            closeNow();
          },
        }
      : undefined;
  if (provisional !== undefined) pools?.provisional.add(provisional);
  yield* Effect.addFinalizer(() =>
    Effect.sync(() => {
      if (provisional !== undefined) pools?.provisional.delete(provisional);
    }),
  );
  const socket = yield* input.request.upgrade;
  const reader = yield* socket.reader;
  const writer = yield* socket.writer;
  const nextRecord = recordsFrom(reader);
  const handshake = yield* Effect.gen(function* () {
    yield* writer.write(yield* key.certificateRecord);
    const first = yield* nextRecord;
    const accepted = yield* Effect.try({
      try: () =>
        acceptMeshInitiator({
          staticKey: key.staticKey,
          first,
          features: state.limits.features,
        }),
      catch: (cause) => new MeshHandshakeRefused({ cause }),
    });
    yield* writer.write(accepted.reply);
    return accepted;
  }).pipe(
    Effect.timeout(limits.handshakeDeadline),
    Effect.raceFirst(Queue.take(closing).pipe(Effect.andThen(Effect.interrupt))),
  );
  const clock = yield* Clock.Clock;
  const now = () => clock.currentTimeMillisUnsafe();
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
  const sendTicket = () => {
    if (pools === undefined) return;
    channel.open("control", encoder.encode(`ticket ${pools.tickets.issue()}`), silent);
  };
  /**
   * An authenticated slot, taking one held on a ticket alone if the pool is full. Its own source
   * at its cap can gain only by freeing one of that source's; otherwise any source's will do.
   */
  const acquireAuthenticated = (admitting: RoutePools) => {
    const acquired = admitting.authenticated.acquire(input.clientAddress);
    if (acquired !== undefined) return acquired;
    const candidate = evictionFor(
      admitting.provisional,
      provisional,
      input.clientAddress,
      admitting.authenticated,
    );
    if (candidate === undefined) return undefined;
    admitting.provisional.delete(candidate);
    candidate.evict();
    return admitting.authenticated.acquire(input.clientAddress);
  };
  /**
   * A credential seen inside: the channel is a trusted machine's. It moves to the authenticated
   * pool when it has room, and only now is handed a ticket for its next channel.
   */
  let ticketIssued = false;
  /** Whether the channel now holds an authenticated slot; false when the pool had no room. */
  const promote = () => {
    if (channel.closed) return false;
    credentialSeen = true;
    if (provisional !== undefined) pools?.provisional.delete(provisional);
    if (!input.authenticated) {
      // A full pool leaves it anonymous for now; a later credentialed request tries again.
      const release = pools === undefined ? undefined : acquireAuthenticated(pools);
      if (release === undefined) return false;
      input.release();
      input.release = release;
      input.authenticated = true;
    }
    if (!ticketIssued) {
      ticketIssued = true;
      sendTicket();
    }
    return true;
  };
  // What a taken hello made of this channel is undone once it has closed.
  const closedHooks: Array<() => void> = [];
  const channel: MeshChannel = createMeshChannel({
    transport: handshake.transport,
    features: handshake.features,
    role: "responder",
    maxStreams: MESH_MAX_STREAMS,
    write: (record, kind) => {
      // A pong is a keepalive's answer, never activity: keepalives alone let an idle channel close.
      if (kind === "traffic") lastActivity = now();
      queuedBytes += record.length;
      // An initiator that stops reading cannot make this machine hold its replies.
      if (queuedBytes > limits.maxQueuedBytes) return channel.close();
      Queue.offerUnsafe(outbox, record);
    },
    accept: (streamId, kind, head) => {
      if (kind === "control" && inbound !== undefined && !helloSeen) {
        helloSeen = true;
        const answer = (taken: boolean) => {
          if (channel.closed) return;
          if (!taken) return channel.reset(streamId, "refused");
          channel.send(streamId, TAKEN);
          channel.end(streamId);
        };
        runFork(
          inbound
            .hello({
              statement: head,
              handshakeHash: handshake.transport.handshakeHash,
              channel,
              promote,
              onClosed: (run) => {
                if (channel.closed) run();
                else closedHooks.push(run);
              },
            })
            .pipe(Effect.match({ onFailure: () => answer(false), onSuccess: answer })),
        );
        return CONTROL_IGNORED;
      }
      if (kind !== "http") return undefined;
      const stream = new MeshStreamSocket(channel, addresses);
      stream.onAuthenticated = () => {
        promote();
      };
      stream.attach(streamId);
      markMeshStream(stream, origin);
      origin.server.emit("connection", stream);
      return stream.handlers;
    },
    onClose: closeNow,
  });
  yield* Effect.addFinalizer(() =>
    Effect.sync(() => {
      channel.close();
      for (const run of closedHooks) run();
    }),
  );
  // The handshake bought what the ticket was for, so it is spent; it never earns the next one.
  if (input.ticket !== undefined) pools?.tickets.spend(input.ticket);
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

const TICKET_HEADER = "t3-mesh-ticket";

const handler = Effect.fn("MeshChannel.handle")(function* (
  state: RouteState,
  inbound: typeof MeshInbound.Service,
) {
  const request = yield* HttpServerRequest.HttpServerRequest;
  // Served only while linking is on, and indistinguishable from no route at all while it is off.
  const current = yield* state.settings.getSettings.pipe(Effect.orElseSucceed(() => undefined));
  if (current?.linkedEnvironmentsEnabled !== true) {
    return HttpServerResponse.text("Not Found", { status: 404 });
  }
  if (request.headers.upgrade?.toLowerCase() !== MESH_CHANNEL_PROTOCOL) {
    return HttpServerResponse.text("Upgrade Required", {
      status: 426,
      headers: { upgrade: MESH_CHANNEL_PROTOCOL },
    });
  }
  const connection = NodeHttpServerRequest.toIncomingMessage(request).socket;
  // Node records the listener on each socket it accepts; a stream inside a channel has none.
  const server = Predicate.hasProperty(connection, "server") ? connection.server : undefined;
  const clientAddress = resolveClientIpAddress(request);
  if (!(server instanceof NodeHttp.Server) || clientAddress === undefined) {
    return HttpServerResponse.text("Not Found", { status: 404 });
  }
  // A ticket this attempt alone has claimed goes to the authenticated pool, or to the anonymous
  // one if that is full; an offer of a ticket another attempt holds counts as no ticket.
  const pools = state.pools;
  if (pools === undefined) return HttpServerResponse.text("Not Found", { status: 404 });
  const offered = request.headers[TICKET_HEADER];
  const ticket = pools.tickets.claim(offered) ? offered : undefined;
  const ticketSlot = ticket === undefined ? undefined : pools.authenticated.acquire(clientAddress);
  const ticketed = ticketSlot !== undefined;
  // A ticket that bought no slot stays for a later offer.
  if (ticket !== undefined && !ticketed) pools.tickets.release(ticket);
  const release = ticketSlot ?? pools.anonymous.acquire(clientAddress);
  if (release === undefined) {
    return HttpServerResponse.text("Too Many Channels", {
      status: 503,
      headers: { "retry-after": "30" },
    });
  }
  // The outer connection's client, as the server would see it there: inner forwarding headers
  // are the initiator's own words, so `auth/utils` never trusts them on a mesh stream.
  const addresses = {
    remoteAddress: clientAddress,
    remotePort: connection.remotePort,
    localAddress: connection.localAddress,
    localPort: connection.localPort,
  };
  const admitted = {
    request,
    clientAddress,
    addresses,
    origin: { server, relayed: false },
    release,
    authenticated: ticketed,
    ticket: ticketed ? ticket : undefined,
    inbound,
  };
  yield* serveChannel(state, admitted).pipe(
    Effect.scoped,
    Effect.ignoreCause,
    Effect.ensuring(
      Effect.sync(() => {
        admitted.release();
        // A no-op once the handshake has spent it; otherwise the attempt failed.
        if (admitted.ticket !== undefined) pools.tickets.fail(admitted.ticket);
      }),
    ),
  );
  return HttpServerResponse.empty();
});

/**
 * What one route answering channels holds: the channels it admitted, which turning linking off
 * closes, handshaking ones included, and with `pools` its pools and tickets. A route whose
 * channels are admitted elsewhere, as relayed ones are, has neither.
 */
export const makeRouteState = Effect.fn("MeshChannel.makeRouteState")(function* (
  key: MeshChannelKey.MeshChannelKey["Service"],
  settings: ServerSettings.ServerSettingsService["Service"],
  limits: Limits,
  withPools = true,
) {
  const clock = yield* Clock.Clock;
  const open = new Set<() => void>();
  yield* settings.streamChanges.pipe(
    Stream.runForEach((changed) =>
      Effect.sync(() => {
        if (changed.linkedEnvironmentsEnabled) return;
        for (const close of open) close();
      }),
    ),
    Effect.forkScoped,
  );
  const pools: RoutePools | undefined = withPools
    ? {
        provisional: new Set(),
        anonymous: makeChannelAdmissions(limits.anonymous),
        authenticated: makeChannelAdmissions(limits.authenticated),
        tickets: makeTickets(limits.ticketLifetime, () => clock.currentTimeMillisUnsafe()),
      }
    : undefined;
  return {
    ...(pools === undefined ? {} : { pools }),
    key,
    settings,
    limits,
    open,
  } satisfies RouteState;
});

/** The responder: the channel's handshake, then each stream replayed into this server. */
export const layer = Layer.unwrap(
  Effect.gen(function* () {
    const key = yield* MeshChannelKey.MeshChannelKey;
    const settings = yield* ServerSettings.ServerSettingsService;
    const limits = yield* MeshChannelLimits;
    const state = yield* makeRouteState(key, settings, limits);
    return HttpRouter.add("GET", MESH_CHANNEL_ROUTE, handler(state, yield* MeshInbound));
  }),
);
