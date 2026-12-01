// @effect-diagnostics nodeBuiltinImport:off - Requests ride streams via Node's HTTP client.
import * as NodeHttp from "node:http";
import * as NodeHttps from "node:https";
import type * as NodeStream from "node:stream";

import {
  type EnvironmentId,
  MESH_CHANNEL_PROTOCOL,
  MESH_CHANNEL_ROUTE,
  PeerLinkError,
  printableText,
} from "@t3tools/contracts";
import type { MeshChannel } from "@t3tools/shared/mesh/channel";
import { waitForMeshStream } from "@t3tools/shared/mesh/streamRoom";
import {
  isMeshInitiatorError,
  type MeshInitiatorFailure,
  openMeshInitiator,
} from "@t3tools/shared/mesh/initiator";
import {
  decodeMeshIdentityKey,
  meshIdentityFingerprint,
  meshIdentityFingerprintMatches,
} from "@t3tools/shared/mesh/identity";
import { meshHostFingerprint, meshOriginFor } from "@t3tools/shared/mesh/origin";
import { type MeshResumption, startMeshResumption } from "@t3tools/shared/mesh/resumption";
import {
  createMeshRouter,
  MESH_ROUTE_KIND_COST_MS,
  type MeshRouteCandidate,
  type MeshRouter,
} from "@t3tools/shared/mesh/routes";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as PubSub from "effect/PubSub";
import * as Stream from "effect/Stream";
import * as Schema from "effect/Schema";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as HttpClient from "effect/http/HttpClient";

import { nodeMeshCrypto } from "./MeshCrypto.ts";
import { meshSocketTransport } from "./MeshSocketTransport.ts";
import { makeMeshTickets } from "./MeshTickets.ts";
import { MeshStreamReset, MeshStreamSocket } from "./MeshStreamSocket.ts";

const isMeshStreamReset = Schema.is(MeshStreamReset);

/** Where an identity can be reached: the key pinned for it and the addresses to try. */
export interface MeshRoute {
  readonly environmentId: EnvironmentId;
  readonly identityPublicKey: Uint8Array;
  readonly urls: ReadonlyArray<string>;
}

/** A machine this one has heard, as the route source lists it. */
export interface MeshRouteEntry {
  readonly environmentId: EnvironmentId;
  readonly identityKey: string;
  readonly urls: ReadonlyArray<string>;
}

/** A route that dials the channel straight at one address. */
interface DirectRoute extends MeshRouteCandidate {
  readonly kind: "direct";
  readonly url: string;
}

const MeshChannelFailure = Schema.Literals([
  "no_route",
  "no_channel",
  "busy",
  "identity_refused",
  "unreachable",
]);
type MeshChannelFailure = typeof MeshChannelFailure.Type;

/** Why no channel opened. `code` is what a failed request reports as its connection error. */
export class MeshChannelError extends Schema.TaggedError<MeshChannelError>()("MeshChannelError", {
  failure: MeshChannelFailure,
}) {
  get code() {
    return `T3_MESH_${this.failure.toUpperCase()}`;
  }

  override get message() {
    return `The mesh channel did not open (${this.failure}).`;
  }
}

const channelError = (failure: MeshChannelFailure) => new MeshChannelError({ failure });
const isMeshChannelError = Schema.is(MeshChannelError);
/** A 503, after which the initiator keeps its ticket, as the responder never spends one it answers so. Anything else after the upgrade went out drops it here, though the responder leaves a ticket it did not read and spend good until it expires (`resume` in `MeshChannelRoute.ts`). */
const isBusy = (error: unknown) => isMeshChannelError(error) && error.failure === "busy";

// The most specific failure across a route's addresses is the one reported.
const FAILURE_ORDER: ReadonlyArray<MeshChannelFailure> = [
  "identity_refused",
  "no_channel",
  "busy",
  "unreachable",
  "no_route",
];

const EMPTY = new Uint8Array(0);

/** How often due routes are measured; the router decides which, within its budget. */
export const MESH_PROBE_TICK = Duration.seconds(10);
/**
 * A machine is measured only this long after a request last used it. Measuring an open channel
 * resets the machine's idle close, so an unused channel stays open for at most this window plus
 * that limit; a link used every few minutes, as by an agent between turns, keeps a measured route.
 */
export const MESH_IN_USE_WINDOW = Duration.minutes(10);
/** Machines with routing state kept at once; the least recently used idle one makes room. */
export const MESH_MAX_MACHINES = 256;
/** What a measurement over an open channel asks for: the public descriptor, small and unscoped. */
const MESH_PROBE_PATH = "/.well-known/t3/environment";
/** Addresses that completed a handshake, kept as routes after their announcement lapses. */
export const MESH_REMEMBERED_ADDRESSES = 4;

interface LiveChannel {
  readonly channel: MeshChannel;
}

/** What a responder tells the initiator on a control stream, and what the initiator holds for it. */
interface DialHooks {
  /** Bounds connecting, the answer and the handshake, on the layer's clock. */
  readonly deadlineMs: number;
  readonly onClosed: (channel: MeshChannel) => void;
  /** The channel takes no new streams: requests from now on need a fresh one. */
  readonly onDrain: () => void;
  /** The early first message this upgrade carries, built from a kept ticket, if any. */
  readonly resumption: ReturnType<typeof startMeshResumption>;
  readonly onTicket: (resumption: MeshResumption) => void;
  /** The connection is up, so the upgrade, and any early first message in it, goes out now. */
  readonly onSent: () => void;
  /** The channel missed too many keepalives in a row; it is closed after this. */
  readonly onMissed: (url: string) => void;
  /** Runs `tick` every `ms` until the returned cancel runs. */
  readonly every: (ms: number, tick: () => void) => () => void;
  /** Runs `run` once after `ms` unless the returned cancel runs first. */
  readonly after: (ms: number, run: () => void) => () => void;
}

/**
 * A route that stopped answering keepalives. `fingerprint` is the identity's, in the grouped form
 * `meshIdentityFingerprint` gives (`MeshRouteEntry.fingerprint` and the discovered listing use it),
 * and `url` the address the channel was opened at.
 */
export interface MeshRouteFailure {
  readonly fingerprint: string;
  readonly url: string;
}

// An impostor and a certificate past its date both mean the approved identity was not reached; the identity's own reply without a feature list is a build whose channel this one cannot use.
const initiatorFailure = (failure: MeshInitiatorFailure): MeshChannelFailure => {
  switch (failure) {
    case "identity_refused":
    case "certificate_expired":
      return "identity_refused";
    case "malformed_reply":
      return "no_channel";
    case "closed":
    case "random_failed":
    case "internal":
    case "invalid_input":
      return "unreachable";
  }
};

/** Opens the channel at one address, or fails with why not. Nothing but the handshake is sent. */
const dial = (url: string, route: MeshRoute, nowSeconds: number, hooks: DialHooks) =>
  new Promise<LiveChannel>((resolve, reject) => {
    const target = URL.parse(url);
    if (target === null || (target.protocol !== "http:" && target.protocol !== "https:")) {
      return reject(channelError("unreachable"));
    }
    const request = (target.protocol === "https:" ? NodeHttps : NodeHttp).request({
      host: target.hostname.replace(/^\[(.*)\]$/u, "$1"),
      port: target.port === "" ? undefined : Number(target.port),
      path: MESH_CHANNEL_ROUTE,
      headers: {
        connection: "Upgrade",
        upgrade: MESH_CHANNEL_PROTOCOL,
        // The early first message, ticket inside: nothing readable rides here.
        ...(hooks.resumption === undefined ? {} : { "t3-mesh-ticket": hooks.resumption.field }),
      },
      agent: false,
    });
    let settled = false;
    let upgraded: NodeStream.Duplex | undefined;
    const fail = (failure: MeshChannelFailure) => {
      if (settled) return;
      settled = true;
      cancelDeadline();
      request.destroy();
      upgraded?.destroy();
      reject(channelError(failure));
    };
    // Bounds connecting, the answer and the handshake on the layer's clock; an open channel may then sit idle.
    const cancelDeadline = hooks.after(hooks.deadlineMs, () => fail("unreachable"));
    request.on("error", () => fail("unreachable"));
    // Node writes the request as soon as the connection is up, TLS included.
    request.on("socket", (socket) => {
      const event = target.protocol === "https:" ? "secureConnect" : "connect";
      if (socket.connecting) socket.once(event, hooks.onSent);
      else hooks.onSent();
    });
    // A 404 is a server with no channel route, or one with linking off; a 503 is full for now.
    request.on("response", (response) => {
      response.resume();
      const status = response.statusCode;
      fail(
        status === 404 || status === 426 ? "no_channel" : status === 503 ? "busy" : "unreachable",
      );
    });
    request.on("upgrade", (_response, socket, head) => {
      upgraded = socket;
      socket.on("error", () => {});
      openMeshInitiator({
        transport: meshSocketTransport(socket, head),
        identityPublicKey: route.identityPublicKey,
        environmentId: route.environmentId,
        nowSeconds,
        crypto: nodeMeshCrypto,
        every: hooks.every,
        onDrain: hooks.onDrain,
        ...(hooks.resumption === undefined ? {} : { resumption: hooks.resumption }),
        onTicket: hooks.onTicket,
        onMissed: () => hooks.onMissed(url),
        onClose: (channel) => hooks.onClosed(channel),
      }).then(
        (channel) => {
          settled = true;
          cancelDeadline();
          resolve({ channel });
        },
        (error: unknown) =>
          fail(isMeshInitiatorError(error) ? initiatorFailure(error.failure) : "unreachable"),
      );
    });
    request.end();
  });

const responseHeaders = (raw: NodeHttp.IncomingHttpHeaders) => {
  const headers = new Headers();
  for (const [name, value] of Object.entries(raw)) {
    if (value === undefined) continue;
    for (const item of Array.isArray(value) ? value : [value]) headers.append(name, item);
  }
  return headers;
};

const bodyOf = (response: NodeHttp.IncomingMessage) =>
  new ReadableStream<Uint8Array>({
    start(controller) {
      response.on("data", (chunk: Uint8Array) => {
        controller.enqueue(new Uint8Array(chunk));
        if ((controller.desiredSize ?? 0) <= 0) response.pause();
      });
      response.on("end", () => controller.close());
      response.on("error", (error) => controller.error(error));
    },
    pull() {
      response.resume();
    },
    cancel() {
      response.destroy();
    },
  });

/** One request over a fresh stream of `channel`, answered as `fetch` would. */
const send = (channel: MeshChannel, outgoing: Request, body: Uint8Array | undefined) =>
  new Promise<Response>((resolve, reject) => {
    const url = new URL(outgoing.url);
    const method = outgoing.method;
    const stream = new MeshStreamSocket(channel);
    stream.attach(channel.open("http", EMPTY, stream.handlers));
    const request = NodeHttp.request({
      method,
      host: url.hostname,
      path: `${url.pathname}${url.search}`,
      headers: Object.fromEntries(outgoing.headers),
      createConnection: () => stream,
    });
    const signal = outgoing.signal;
    if (signal.aborted) request.destroy(signal.reason);
    signal.addEventListener("abort", () => request.destroy(signal.reason), { once: true });
    request.on("error", reject);
    request.on("response", (response) => {
      const status = response.statusCode ?? 502;
      const empty = method === "HEAD" || status === 204 || status === 205 || status === 304;
      if (empty) response.resume();
      resolve(
        new Response(empty ? null : bodyOf(response), {
          status,
          statusText: response.statusMessage ?? "",
          headers: responseHeaders(response.headers),
        }),
      );
    });
    request.end(body);
  });

interface Machine {
  readonly fingerprint: string;
  environmentId: EnvironmentId;
  identityPublicKey: Uint8Array;
  readonly router: MeshRouter<DirectRoute>;
  /** Addresses that completed a handshake, most recent first. */
  worked: ReadonlyArray<string>;
  current: { readonly channel: MeshChannel; readonly key: string } | undefined;
  /** Channels retired off a cheaper route or by a drain, by route, until they close themselves. */
  readonly retiring: Map<MeshChannel, string>;
  opening: Promise<LiveChannel> | undefined;
  usedAtMillis: number;
}

const normalisedFingerprint = (fingerprint: string) =>
  fingerprint.replace(/[\s-]/gu, "").toUpperCase();

/** What a failed dial says about its route: a busy machine was reached, anything else was not. */
const recordFailure = (machine: Machine, key: string, error: unknown, nowMs: number) => {
  if (isMeshChannelError(error) && error.failure === "busy") machine.router.busy(key, nowMs);
  else machine.router.failed(key, nowMs);
};

/**
 * Channels this machine opened, one per identity, over the route its router chose, and a `fetch`
 * that sends mesh origins through them and everything else to the global `fetch`. A mesh origin
 * never resolves, so a request for one reaches its pinned identity through a channel or fails.
 */
const makeMeshChannels = (options: {
  readonly routes: () => ReadonlyArray<MeshRouteEntry>;
  /** Whole Unix seconds, for certificate expiry. */
  readonly nowSeconds: () => number;
  /** Runs `tick` every `ms` on the layer's clock until the returned cancel runs. */
  readonly every: (ms: number, tick: () => void) => () => void;
  /** Runs `run` once after `ms` on the layer's clock unless the returned cancel runs first. */
  readonly after: (ms: number, run: () => void) => () => void;
  readonly onRouteFailed: (failure: MeshRouteFailure) => void;
  /** Monotonic milliseconds, for when routes are due; a wall clock step must not stall them. */
  readonly nowMillis: () => number;
  /** How long a measurement over an open channel may take before it counts as failed. */
  readonly probeTimeoutMs: number;
  /** How long one dial may take, from connecting to a finished handshake. */
  readonly dialTimeoutMs: number;
  /** Starts timing a handshake to `url`; what it returns gives the handshake's time once it completed. */
  readonly timeHandshake: (url: string) => () => number;
}) => {
  const machines = new Map<string, Machine>();
  const live = new Set<MeshChannel>();

  // Addresses kept with trusted links, so a link outlives discovery and the time-to-live.
  const remembered = new Map<string, MeshRouteEntry>();

  /** Where the identity of `fingerprint` was heard, then where its link last reached it. */
  const resolveRoute = (fingerprint: string): MeshRoute | undefined => {
    const matching = [...options.routes(), ...remembered.values()].flatMap((entry) => {
      const key = decodeMeshIdentityKey(entry.identityKey);
      return key !== undefined && meshIdentityFingerprintMatches(key, fingerprint)
        ? [{ entry, key }]
        : [];
    });
    const first = matching[0];
    if (first === undefined) return undefined;
    const urls = [...new Set(matching.flatMap(({ entry }) => entry.urls))];
    return { environmentId: first.entry.environmentId, identityPublicKey: first.key, urls };
  };

  const closeMachine = (machine: Machine) => {
    machine.current?.channel.close();
    for (const channel of machine.retiring.keys()) channel.close();
    machines.delete(machine.fingerprint);
  };

  const machineFor = (fingerprint: string, route: MeshRoute | undefined) => {
    const known = machines.get(fingerprint);
    if (known !== undefined || route === undefined) return known;
    if (machines.size >= MESH_MAX_MACHINES) {
      // The least recently used machine with no open channel makes room.
      const idle = [...machines.values()]
        .filter((machine) => machine.current === undefined)
        .sort((a, b) => a.usedAtMillis - b.usedAtMillis)[0];
      if (idle !== undefined) closeMachine(idle);
    }
    const machine: Machine = {
      fingerprint,
      environmentId: route.environmentId,
      identityPublicKey: route.identityPublicKey,
      router: createMeshRouter<DirectRoute>({ kindCostMs: MESH_ROUTE_KIND_COST_MS }),
      worked: [],
      current: undefined,
      retiring: new Map(),
      opening: undefined,
      usedAtMillis: options.nowMillis(),
    };
    machines.set(fingerprint, machine);
    return machine;
  };

  /** Everything known about how to reach `machine`, ranked into its router. */
  const refresh = (machine: Machine) => {
    const heard = resolveRoute(machine.fingerprint);
    if (heard !== undefined) {
      machine.environmentId = heard.environmentId;
      machine.identityPublicKey = heard.identityPublicKey;
    }
    // The route under the open channel stays a candidate however its address was learnt.
    const current = machine.current === undefined ? [] : [machine.current.key];
    const urls = new Set([...current, ...machine.worked, ...(heard?.urls ?? [])]);
    machine.router.update(
      [...urls].map((url): DirectRoute => ({ key: url, kind: "direct", url })),
      options.nowMillis(),
    );
  };

  const adopt = (machine: Machine, channel: MeshChannel, key: string) => {
    const previous = machine.current;
    machine.current = { channel, key };
    live.add(channel);
    if (previous === undefined || previous.channel === channel) return;
    // New requests take the new route; the old channel closes itself once what it carries ends.
    machine.retiring.set(previous.channel, previous.key);
    previous.channel.retire();
  };

  /**
   * Closes every channel over a route that went down, current or retiring. Streams over a dead
   * route never finish, so closing fails them at once instead of leaving them to hang.
   */
  const closeDead = (machine: Machine) => {
    const current = machine.current;
    if (current !== undefined && !machine.router.isWorking(current.key)) {
      machine.current = undefined;
      current.channel.close();
    }
    for (const [channel, key] of machine.retiring) {
      if (!machine.router.isWorking(key)) channel.close();
    }
  };

  // Only a request's dial takes a ticket: measuring moves no channel between the machine's pools.
  const tickets = makeMeshTickets();
  // Channels whose keepalives run: their misses show a dead route, whatever a handshake says.
  const keptAlive = new WeakSet<MeshChannel>();

  /** A channel that takes no new streams: requests go to a fresh one, its own streams finish. */
  const onDrain = (machine: Machine, channel: MeshChannel) => {
    if (machine.current?.channel !== channel) return;
    // Not a failed route: the machine reached it. The initiator retires the channel after this
    // hook, so it closes itself once its streams end and its waiters move to a fresh one.
    machine.retiring.set(channel, machine.current.key);
    machine.current = undefined;
  };

  const onClosed = (machine: Machine) => (channel: MeshChannel) => {
    live.delete(channel);
    machine.retiring.delete(channel);
    if (machine.current?.channel === channel) machine.current = undefined;
  };

  /**
   * One handshake over `route`, timed and recorded; nothing but the handshake is sent. A failure is
   * counted against the route unless `counted` is false, when the caller judges it.
   */
  const measure = async (
    machine: Machine,
    route: DirectRoute,
    forRequest: boolean,
    counted = true,
  ) => {
    const elapsed = options.timeHandshake(route.url);
    let opened: LiveChannel | undefined;
    // Single use: taken for the upgrade, and given back only when that upgrade never went out
    // or was answered 503, as the responder keeps it then; dropped once its certificate expired.
    const kept = forRequest ? tickets.take(machine.fingerprint, route.url) : undefined;
    const resumption =
      kept === undefined
        ? undefined
        : startMeshResumption({
            resumption: kept.resumption,
            nowSeconds: options.nowSeconds(),
            crypto: nodeMeshCrypto,
          });
    let sent = false;
    let keepalives = false;
    const onDrainOf = () => {
      if (opened !== undefined) onDrain(machine, opened.channel);
    };
    try {
      opened = await dial(
        route.url,
        {
          environmentId: machine.environmentId,
          identityPublicKey: machine.identityPublicKey,
          urls: [route.url],
        },
        options.nowSeconds(),
        {
          onClosed: onClosed(machine),
          onDrain: () => onDrainOf(),
          resumption,
          onSent: () => {
            sent = true;
          },
          onTicket: (issued) => tickets.earned(machine.fingerprint, issued, route.url),
          // The initiator schedules a check only when the responder agreed to keepalives.
          every: (ms, tick) => {
            keepalives = true;
            return options.every(ms, tick);
          },
          after: options.after,
          deadlineMs: options.dialTimeoutMs,
          onMissed: (failedUrl) => {
            // The channel missed its keepalives: its route is down now, so the next request takes
            // the standby at once instead of dialling an address that stopped answering.
            machine.router.down(route.key, options.nowMillis());
            closeDead(machine);
            options.onRouteFailed({
              fingerprint: meshIdentityFingerprint(machine.identityPublicKey),
              url: failedUrl,
            });
          },
        },
      );

      machine.router.succeeded(route.key, elapsed(), options.nowMillis());
      if (keepalives) keptAlive.add(opened.channel);
      machine.worked = [route.url, ...machine.worked.filter((url) => url !== route.url)].slice(
        0,
        MESH_REMEMBERED_ADDRESSES,
      );
      return opened.channel;
    } catch (error) {
      if (kept !== undefined && resumption !== undefined && (!sent || isBusy(error))) {
        tickets.giveBack(machine.fingerprint, kept);
      }
      if (counted) recordFailure(machine, route.key, error, options.nowMillis());
      throw error;
    }
  };

  /**
   * Checks the open channel with one ordinary request inside it, costing no handshake and no slot
   * at the machine: `answered` shows the channel works, which a handshake cannot, and `silent`
   * counts the route failed. `refused` (no stream free here, or draining there) shows nothing.
   */
  const measureOpen = async (
    machine: Machine,
    current: NonNullable<Machine["current"]>,
  ): Promise<"answered" | "silent" | "refused"> => {
    const origin = meshOriginFor(machine.fingerprint);
    const signal = AbortSignal.timeout(options.probeTimeoutMs);
    try {
      const response = await send(
        current.channel,
        new Request(`${origin}${MESH_PROBE_PATH}`, { signal }),
        undefined,
      );
      await response.arrayBuffer();
      // A request's round trip includes the machine answering it, so it is not compared with the
      // handshakes that price every other route: it only says the route still works.
      machine.router.alive(current.key, options.nowMillis());
      return "answered";
    } catch {
      // Only silence is a route failure. A stream refused or reset was answered or never sent.
      if (!signal.aborted) return "refused";
      machine.router.failed(current.key, options.nowMillis());
      return "silent";
    }
  };

  const establish = async (machine: Machine) => {
    const failures: Array<MeshChannelFailure> = [];
    const current = machine.current;
    for (const route of machine.router.dialPlan(options.nowMillis())) {
      // The open channel's route is already connected: a second channel there buys nothing.
      if (current !== undefined && route.key === current.key && !current.channel.closed) {
        return { channel: current.channel };
      }
      // Only a dial made is charged, so the routes after the first that opens stay due.
      if (!machine.router.dialing(route.key, options.nowMillis())) break;
      try {
        const channel = await measure(machine, route, true);
        adopt(machine, channel, route.key);
        return { channel };
      } catch (error) {
        failures.push(isMeshChannelError(error) ? error.failure : "unreachable");
      }
    }
    // Routes known but every one down and waiting is a machine that stopped answering.
    const fallback = machine.router.order().length > 0 ? "unreachable" : "no_route";
    const worst = FAILURE_ORDER.find((failure) => failures.includes(failure)) ?? fallback;
    throw channelError(worst);
  };

  const connect = (fingerprint: string): Promise<LiveChannel> => {
    const key = normalisedFingerprint(fingerprint);
    const machine = machineFor(key, resolveRoute(key));
    if (machine === undefined) return Promise.reject(channelError("no_route"));
    machine.usedAtMillis = options.nowMillis();
    refresh(machine);
    const current = machine.current;
    const chosen = machine.router.active;
    if (current !== undefined && (chosen === undefined || chosen.key === current.key)) {
      return Promise.resolve({ channel: current.channel });
    }
    if (machine.opening !== undefined) return machine.opening;
    const opening = establish(machine).catch((error: unknown) => {
      // Nothing better opened, so the channel still open keeps carrying requests.
      if (current !== undefined && !current.channel.closed) return { channel: current.channel };
      throw error;
    });
    machine.opening = opening;
    const settled = () => {
      if (machine.opening === opening) machine.opening = undefined;
    };
    opening.then(settled, settled);
    return opening;
  };

  /** Measures one machine's routes that are due, moving to a probe that opened the chosen one. */
  const probeMachine = async (machine: Machine) => {
    // Measuring an open channel is traffic that keeps it from the machine's idle close, so only a
    // machine a request used lately is measured, and an unused channel still reaches that close.
    if (options.nowMillis() - machine.usedAtMillis >= Duration.toMillis(MESH_IN_USE_WINDOW)) {
      if (machine.current === undefined && resolveRoute(machine.fingerprint) === undefined) {
        closeMachine(machine);
      }
      return;
    }
    refresh(machine);
    const current = machine.current;
    const nowMs = options.nowMillis();
    // The open channel's route carries the traffic, so pricing it by a handshake comes first from the budget, ahead of the other routes: while its price is short of a full window, predates a network change or is older than the re-pricing interval. The router asks for it at most once a measuring interval, so pricing that keeps failing never takes the whole budget.
    const priceOpen = current !== undefined && machine.router.askToPrice(current.key, nowMs);
    // The open channel is also checked inside it for free: only that shows the channel works.
    const free = new Set(current === undefined ? [] : [current.key]);
    const due = machine.router.dueProbes(nowMs, free);
    const openRoute = priceOpen
      ? machine.router.order().find((r) => r.key === current.key)
      : undefined;
    // Checked whenever it is priced too, since only the check can outweigh a failed handshake.
    const checked =
      current !== undefined && (openRoute !== undefined || due.some((r) => r.key === current.key))
        ? measureOpen(machine, current)
        : undefined;
    // A handshake there that fails counts against the route only when nothing shows the channel
    // alive: its check not answered and no keepalives on it. Otherwise it is new connections that
    // fail, as when the machine's handshake slots are taken, and the channel goes on working.
    const priceOpenRoute = async () => {
      if (current === undefined || openRoute === undefined) return;
      await measure(machine, openRoute, false, false).then(
        (channel) => void channel.close(),
        async (error: unknown) => {
          const alive = (await checked) === "answered" || keptAlive.has(current.channel);
          if (!alive) recordFailure(machine, current.key, error, options.nowMillis());
        },
      );
    };
    const handshaken = due.filter((route) => !free.has(route.key));
    // One handshake at a time, so probing a machine holds at most one of its per-source slots; the open channel is checked alongside, since that takes no slot. The open route's pricing goes last, so an address that leaves new handshakes unanswered until the dial deadline delays no other route's measurement.
    const handshakes = (async () => {
      for (const route of handshaken) {
        const channel = await measure(machine, route, false).catch(() => undefined);
        if (channel === undefined) continue;
        // Only a channel in use is moved; one the machine closed, at its lifetime or idle limit,
        // is reopened by the next request at the best route, so an idle machine is not kept open.
        const now = machine.current;
        const replaces =
          now !== undefined && now.key !== route.key && machine.router.active?.key === route.key;
        if (replaces) adopt(machine, channel, route.key);
        else channel.close();
      }
      await priceOpenRoute();
    })();
    await Promise.all([handshakes, checked]);
    closeDead(machine);
  };

  // Rounds run one at a time, so a caller awaiting one sees every earlier one finished. A machine
  // whose round throws is reported, and neither it nor any later round stops measuring.
  let rounds: Promise<ReadonlyArray<unknown>> = Promise.resolve([]);
  const probe = () => {
    rounds = rounds.then(async () => {
      const settled = await Promise.allSettled([...machines.values()].map(probeMachine));
      return settled.flatMap((result) => (result.status === "rejected" ? [result.reason] : []));
    });
    return rounds;
  };

  /** The interfaces changed: every route is suspect, so each in-use machine is measured now. */
  const networkChanged = () => {
    for (const machine of machines.values()) machine.router.networkChanged();
    return probe();
  };

  /**
   * One request on `first`, or on the chosen channel once `first` closes or retires while the
   * request waits at the cap both sides share, so a refusal always means a drain.
   */
  const sendOn = (
    fingerprint: string,
    first: MeshChannel,
    outgoing: Request,
    body: Uint8Array | undefined,
  ) => {
    let current = first;
    return waitForMeshStream({
      current: () => current,
      fresh: async () => {
        current = (await connect(fingerprint)).channel;
        return current;
      },
      open: (channel) => send(channel, outgoing, body),
      signal: outgoing.signal,
    });
  };

  /** A `fetch` that sends mesh origins through the channels and everything else to `base`. */
  const fetchVia =
    (base: typeof globalThis.fetch) =>
    async (input: string | URL | Request, init?: RequestInit): Promise<Response> => {
      const url = new URL(
        typeof input === "string" ? input : input instanceof URL ? input.href : input.url,
      );
      const fingerprint = meshHostFingerprint(url.hostname);
      if (fingerprint === undefined) return base(input, init);
      if (url.protocol !== "http:" || url.port !== "") throw channelError("no_route");
      // A `Request` and `init` combine as `fetch` combines them; a stream body without `duplex`
      // throws here, as it would there.
      const outgoing = new Request(input, init);
      const body =
        outgoing.body === null ? undefined : new Uint8Array(await outgoing.arrayBuffer());
      const first = (await connect(fingerprint)).channel;
      try {
        return await sendOn(fingerprint, first, outgoing, body);
      } catch (error) {
        // A refused stream never reached a listener: it crossed the drain notice, which this side
        // read first and which retired the channel, so it goes once more on a fresh one. Any
        // other reset may follow a request the responder acted on, so it is never sent again.
        if (!isMeshStreamReset(error) || error.code !== "refused") throw error;
        return sendOn(fingerprint, (await connect(fingerprint)).channel, outgoing, body);
      }
    };

  /** The addresses known for the identity of `fingerprint`, heard or remembered. */
  const addressesOf = (fingerprint: string) => resolveRoute(fingerprint)?.urls ?? [];

  /** Drops what was kept for an identity key, and the machine with it, channels and all. */
  const forget = (identityKey: string) => {
    remembered.delete(identityKey);
    const key = decodeMeshIdentityKey(identityKey);
    if (key === undefined) return;
    for (const machine of machines.values()) {
      if (meshIdentityFingerprintMatches(key, machine.fingerprint)) closeMachine(machine);
    }
  };

  /** Closes every channel, as when the process or a test ends. */
  const closeAll = () => {
    for (const channel of live) channel.close();
    live.clear();
    machines.clear();
  };

  return {
    connect,
    fetchVia,
    probe,
    networkChanged,
    closeAll,
    addressesOf,
    remember: (entry: MeshRouteEntry) => remembered.set(entry.identityKey, entry),
    forget,
  };
};

const openFailure = (failure: MeshChannelFailure, label: string) => {
  const name = printableText(label);
  switch (failure) {
    case "no_channel":
      return new PeerLinkError({
        reason: "needs_encrypted_channel",
        message: `${name} offers no encrypted mesh channel, so nothing was sent: Linked environments is off there, or it runs a version without the channel. Turn it on or update it, or link it with \`t3 environment link\` at an https address.`,
      });
    case "busy":
      return new PeerLinkError({
        reason: "unreachable",
        message: `${name} is busy with other encrypted connections. Try again shortly.`,
      });
    case "identity_refused":
      return new PeerLinkError({
        reason: "unreachable",
        message: `${name} answered, but did not prove the identity you approved, so nothing was sent there.`,
      });
    case "no_route":
      return new PeerLinkError({
        reason: "unreachable",
        message: `${name} has announced no address this machine has heard lately.`,
      });
    case "unreachable":
      return new PeerLinkError({
        reason: "unreachable",
        message: `${name} did not answer at any address known for it.`,
      });
  }
};

/**
 * How long measuring an open channel waits for its answer before counting the route failed, and how
 * long one dial may take from connecting to a finished handshake.
 */
export const MeshChannelTimings = Context.Reference("t3/mesh/MeshChannels/Timings", {
  defaultValue: () => ({ probeTimeout: Duration.seconds(10), dialTimeout: Duration.seconds(10) }),
});

/** Times handshakes on the process's monotonic clock: what prices a route is its real round trip. */
const timeOnMonotonicClock = (): ((url: string) => () => number) => () => {
  const startedAt = performance.now();
  return () => performance.now() - startedAt;
};

/**
 * Times one handshake to an address, as `timeHandshake` describes. Real time unless a test states each address's cost, so that which route is cheaper never depends on a loaded machine's jitter.
 */
export const MeshHandshakeTimer = Context.Reference("t3/mesh/MeshChannels/HandshakeTimer", {
  defaultValue: timeOnMonotonicClock,
});

/**
 * How often the layer measures the routes due, on its clock; none when a test runs each round itself through `probe`, so no round of the layer's own interleaves with the test's.
 */
export const MeshProbeTick = Context.Reference("t3/mesh/MeshChannels/ProbeTick", {
  defaultValue: (): Duration.Duration | undefined => MESH_PROBE_TICK,
});

export class MeshChannels extends Context.Service<
  MeshChannels,
  {
    /** Where routes come from: the machines this one has heard. */
    readonly setRoutes: (routes: () => ReadonlyArray<MeshRouteEntry>) => Effect.Effect<void>;
    /** Opens the channel to the identity of `fingerprint`, or reuses an open one. */
    readonly open: (fingerprint: string, label: string) => Effect.Effect<void, PeerLinkError>;
    /** Keeps a trusted link's last known addresses as a route, whatever discovery hears. */
    readonly remember: (route: MeshRouteEntry) => Effect.Effect<void>;
    /** Drops the remembered route of an identity key, as when its link goes. */
    readonly forget: (identityKey: string) => Effect.Effect<void>;
    /** Every address known for the identity of `fingerprint`, heard or remembered. */
    readonly addressesOf: (fingerprint: string) => Effect.Effect<ReadonlyArray<string>>;
    /** A `fetch` that sends mesh origins through the channels and everything else to `base`. */
    readonly fetchVia: (base: typeof globalThis.fetch) => typeof globalThis.fetch;
    /**
     * Each route whose channel missed too many keepalives in a row. The channels have already
     * counted the route down and closed the channel, so the next request takes another route.
     */
    readonly routeFailures: Stream.Stream<MeshRouteFailure>;
    /** Measures the routes due now. The layer runs it on an interval. */
    readonly probe: Effect.Effect<void>;
    /** The interfaces changed: routes are measured again at once and may move. */
    readonly networkChanged: Effect.Effect<void>;
  }
>()("t3/mesh/MeshChannels") {}

/** Runs `tick` every `ms` on the layer's clock, as a fiber, until the returned cancel runs. */
const everyOnClock = (
  ms: number,
  tick: () => void,
  runFork: <A, E>(effect: Effect.Effect<A, E>) => Fiber.Fiber<A, E>,
) => {
  const fiber = runFork(
    Effect.sleep(Duration.millis(ms)).pipe(Effect.andThen(Effect.sync(tick)), Effect.forever),
  );
  return () => {
    runFork(Fiber.interrupt(fiber));
  };
};

/**
 * When each channel's keepalive check runs: `everyOnClock` unless a test supplies a schedule it
 * steps by hand, so a check runs exactly when the test says, with no clock to settle.
 */
export const MeshKeepaliveSchedule = Context.Reference("t3/mesh/MeshChannels/KeepaliveSchedule", {
  defaultValue: () => everyOnClock,
});

/** The channels; `layerHttpClient` is the client that sends mesh origins through them. */
export const layer = Layer.unwrap(
  Effect.gen(function* () {
    const clock = yield* Clock.Clock;
    const failures = yield* PubSub.unbounded<MeshRouteFailure>();
    const schedule = yield* MeshKeepaliveSchedule;
    // Dial deadlines run as fibers on this layer's clock, so tests drive them with TestClock.
    const runFork = Effect.runForkWith(yield* Effect.context<never>());
    let routes: () => ReadonlyArray<MeshRouteEntry> = () => [];
    const timings = yield* MeshChannelTimings;
    const channels = makeMeshChannels({
      routes: () => routes(),
      nowSeconds: () => Math.floor(clock.currentTimeMillisUnsafe() / 1000),
      every: (ms, tick) => schedule(ms, tick, runFork),
      after: (ms, run) => {
        const fiber = runFork(
          Effect.sleep(Duration.millis(ms)).pipe(Effect.andThen(Effect.sync(run))),
        );
        return () => {
          runFork(Fiber.interrupt(fiber));
        };
      },
      onRouteFailed: (failure) => {
        PubSub.publishUnsafe(failures, failure);
      },
      nowMillis: () => Number(clock.monotonicTimeNanosUnsafe() / 1_000_000n),
      probeTimeoutMs: Duration.toMillis(timings.probeTimeout),
      dialTimeoutMs: Duration.toMillis(timings.dialTimeout),
      timeHandshake: yield* MeshHandshakeTimer,
    });
    yield* Effect.addFinalizer(() => Effect.sync(channels.closeAll));
    const report = (failures: ReadonlyArray<unknown>) =>
      Effect.forEach(
        failures,
        (cause) => Effect.logWarning("Mesh route measurement failed", cause),
        {
          discard: true,
        },
      );
    const probe = Effect.promise(channels.probe).pipe(Effect.flatMap(report));
    const tick = yield* MeshProbeTick;
    if (tick !== undefined)
      yield* probe.pipe(Effect.delay(tick), Effect.forever, Effect.forkScoped);
    return Layer.mergeAll(
      Layer.succeed(
        MeshChannels,
        MeshChannels.of({
          setRoutes: Effect.fn("MeshChannels.setRoutes")(function* (source) {
            yield* Effect.sync(() => {
              routes = source;
            });
          }),
          remember: Effect.fn("MeshChannels.remember")(function* (route) {
            yield* Effect.sync(() => channels.remember(route));
          }),
          forget: Effect.fn("MeshChannels.forget")(function* (identityKey) {
            yield* Effect.sync(() => channels.forget(identityKey));
          }),
          addressesOf: Effect.fn("MeshChannels.addressesOf")(function* (fingerprint) {
            return yield* Effect.sync(() => channels.addressesOf(fingerprint));
          }),
          fetchVia: (base) => channels.fetchVia(base),
          routeFailures: Stream.fromPubSub(failures),
          probe: probe.pipe(Effect.withSpan("MeshChannels.probe")),
          networkChanged: Effect.promise(channels.networkChanged).pipe(
            Effect.flatMap(report),
            Effect.withSpan("MeshChannels.networkChanged"),
          ),
          open: Effect.fn("MeshChannels.open")(function* (fingerprint, label) {
            yield* Effect.tryPromise({
              try: () => channels.connect(fingerprint),
              catch: (error) =>
                openFailure(isMeshChannelError(error) ? error.failure : "unreachable", label),
            });
          }),
        }),
      ),
    );
  }),
);

/**
 * The platform's `HttpClient` with every request routed by the channels: a mesh origin through
 * them, anything else to whatever `fetch` the request would have used, so a caller that swaps in
 * its own `fetch` keeps it. Pinned on the client, so it holds whatever fiber makes the call.
 */
export const layerHttpClient = Layer.effect(
  HttpClient.HttpClient,
  Effect.gen(function* () {
    const channels = yield* MeshChannels;
    const client = yield* HttpClient.HttpClient;
    return HttpClient.transform(client, (response) =>
      Effect.flatMap(FetchHttpClient.Fetch, (current) =>
        Effect.provideService(response, FetchHttpClient.Fetch, channels.fetchVia(current)),
      ),
    );
  }),
).pipe(Layer.provide(FetchHttpClient.layer));
