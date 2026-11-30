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
import { meshHostFingerprint } from "@t3tools/shared/mesh/origin";
import { type MeshResumption, startMeshResumption } from "@t3tools/shared/mesh/resumption";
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

const MESH_DIAL_TIMEOUT = Duration.seconds(10);
const EMPTY = new Uint8Array(0);

interface LiveChannel {
  readonly channel: MeshChannel;
}

/** What a responder tells the initiator on a control stream, and what the initiator holds for it. */
interface DialHooks {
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
    const cancelDeadline = hooks.after(Duration.toMillis(MESH_DIAL_TIMEOUT), () =>
      fail("unreachable"),
    );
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

/**
 * Channels this machine opened, one per identity, and a `fetch` that sends requests for a mesh
 * origin through them and everything else to the global `fetch`. A mesh origin never resolves, so a
 * request for one goes through the channel to its pinned identity or fails; it is never sent in
 * clear.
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
}) => {
  const open = new Map<string, Promise<LiveChannel>>();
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

  // The latest resumption each identity's responder handed out, with the route that earned it,
  // used once and only there: an address another host took gets nothing it can redeem.
  const tickets = new Map<string, { readonly resumption: MeshResumption; readonly url: string }>();

  const establish = async (
    route: MeshRoute,
    key: string,
    hooks: Omit<DialHooks, "resumption" | "onTicket" | "onSent" | "onMissed" | "every" | "after">,
  ) => {
    const failures: Array<MeshChannelFailure> = [];
    for (const url of route.urls) {
      try {
        // Single use: taken for the upgrade, and given back only when that upgrade never went out
        // (no connection) or was answered 503, as the responder keeps it then; dropped after
        // anything else, and once its certificate has expired.
        const kept = tickets.get(key);
        const resumption =
          kept?.url === url
            ? startMeshResumption({
                resumption: kept.resumption,
                nowSeconds: options.nowSeconds(),
                crypto: nodeMeshCrypto,
              })
            : undefined;
        if (resumption !== undefined || (kept !== undefined && kept.url === url))
          tickets.delete(key);
        let sent = false;
        const dialled = dial(url, route, options.nowSeconds(), {
          ...hooks,
          resumption,
          onSent: () => {
            sent = true;
          },
          onTicket: (issued) => tickets.set(key, { resumption: issued, url }),
          every: options.every,
          after: options.after,
          onMissed: (failedUrl) =>
            options.onRouteFailed({
              fingerprint: meshIdentityFingerprint(route.identityPublicKey),
              url: failedUrl,
            }),
        });
        const live = await dialled.catch((error: unknown) => {
          if (
            kept !== undefined &&
            resumption !== undefined &&
            (!sent || isBusy(error)) &&
            !tickets.has(key)
          ) {
            tickets.set(key, kept);
          }
          throw error;
        });
        return live;
      } catch (error) {
        failures.push(isMeshChannelError(error) ? error.failure : "unreachable");
      }
    }
    const worst = FAILURE_ORDER.find((failure) => failures.includes(failure)) ?? "no_route";
    throw channelError(worst);
  };

  const connect = (fingerprint: string): Promise<LiveChannel> => {
    const key = fingerprint.replace(/[\s-]/gu, "").toUpperCase();
    const current = open.get(key);
    if (current !== undefined) return current;
    const route = resolveRoute(key);
    if (route === undefined) return Promise.reject(channelError("no_route"));
    // A closed, failed or draining channel leaves the cache, so the next request opens a fresh one;
    // a draining one serves the streams already on it, and the channel closes itself once empty.
    const uncache = () => {
      if (open.get(key) === opening) open.delete(key);
    };
    // The hook runs before the initiator retires the channel, so the cache drops it before
    // waiting requests, woken by the retirement, ask for a fresh one.
    const drain = uncache;
    const forget = (closed?: MeshChannel) => {
      if (closed !== undefined) live.delete(closed);
      uncache();
    };
    const opening = establish(route, key, { onClosed: forget, onDrain: drain });
    open.set(key, opening);
    opening.then(
      ({ channel }) => {
        if (!channel.closed) live.add(channel);
      },
      () => forget(),
    );
    return opening;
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
      const live = await connect(fingerprint);
      try {
        return await sendOn(fingerprint, live.channel, outgoing, body);
      } catch (error) {
        // A refused stream never reached a listener: it crossed the drain notice, which this side
        // read first and which retired the channel, so it goes once more on a fresh one. Any
        // other reset may follow a request the responder acted on, so it is never sent again.
        if (!isMeshStreamReset(error) || error.code !== "refused") throw error;
        return sendOn(fingerprint, (await connect(fingerprint)).channel, outgoing, body);
      }
    };

  const sendOn = async (
    fingerprint: string,
    first: MeshChannel,
    outgoing: Request,
    body: Uint8Array | undefined,
  ) => {
    let current = first;
    // A request waits at the shared cap rather than fail, so a refusal here always means a drain;
    // `send` opens its stream in the turn the room was found.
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

  /** The addresses known for the identity of `fingerprint`, heard or remembered. */
  const addressesOf = (fingerprint: string) => resolveRoute(fingerprint)?.urls ?? [];

  /** Closes every channel, as when the process or a test ends. */
  const closeAll = () => {
    for (const channel of live) channel.close();
    live.clear();
    open.clear();
  };

  return {
    connect,
    fetchVia,
    closeAll,
    addressesOf,
    remember: (entry: MeshRouteEntry) => remembered.set(entry.identityKey, entry),
    forget: (identityKey: string) => remembered.delete(identityKey),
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
        message: `${name} did not answer at any address it announced.`,
      });
  }
};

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
     * Each route whose channel missed too many keepalives in a row, for whatever chooses routes to
     * mark failed. The channel is already closed, so the next request opens another.
     */
    readonly routeFailures: Stream.Stream<MeshRouteFailure>;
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
    });
    yield* Effect.addFinalizer(() => Effect.sync(channels.closeAll));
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
