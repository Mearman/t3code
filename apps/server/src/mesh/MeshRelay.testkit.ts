// @effect-diagnostics nodeBuiltinImport:off - Machines and compromised relays are modelled at sockets.
import * as NodeHttp from "node:http";
import * as NodeNet from "node:net";
import * as NodeStream from "node:stream";
import * as NodeTimers from "node:timers";

import { NodeHttpServer } from "@effect/platform-node";
import {
  type EnvironmentId,
  type ExecutionEnvironmentDescriptor,
  MESH_RELAY_PROTOCOL,
  MESH_RELAY_REFUSED_HEADER,
  MESH_RELAY_ROUTE,
  MESH_RELAY_TARGET_HEADER,
} from "@t3tools/contracts";
import {
  generateMeshIdentityKeyPair,
  meshIdentityFingerprint,
  type MeshIdentityKeyPair,
} from "@t3tools/shared/mesh/identity";
import { meshOriginFor } from "@t3tools/shared/mesh/origin";
import { MESH_RELAY_DEFAULT_LIMITS, type MeshRelayLimits } from "@t3tools/shared/mesh/relay";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Base64Url from "effect/encoding/Base64Url";
import * as Deferred from "effect/Deferred";
import * as Duration from "effect/Duration";
import * as Layer from "effect/Layer";
import * as Queue from "effect/Queue";
import * as Result from "effect/Result";
import * as Schema from "effect/Schema";

import * as ServerConfig from "../config.ts";
import { closeNonPrivateNetworkConnections } from "../startupAccess.ts";
import * as PeerLinks from "../peer/PeerLinks.ts";
import { descriptorOf, layerLinkingEnvironment, servePeer } from "../peer/PeerLinks.testkit.ts";
import { type DiscoveredEntry, trustDiscovered } from "./discoveredEnvironments.ts";
import * as MeshChannelKey from "./MeshChannelKey.ts";
import * as MeshChannelRoute from "./MeshChannelRoute.ts";
import * as MeshChannels from "./MeshChannels.ts";
import * as MeshIdentity from "./MeshIdentity.ts";
import * as MeshRelay from "./MeshRelay.ts";
import * as MeshRelayRoute from "./MeshRelayRoute.ts";
import * as MeshStanding from "./MeshStanding.ts";

// Nothing listens on port 1, so an address there is a machine on a network this one is not on.
export const NO_ROUTE = "http://127.0.0.1:1";

export type RelayClient = MeshRelay.MeshRelay["Service"];

const withIdentity = (descriptor: ExecutionEnvironmentDescriptor, identity: MeshIdentityKeyPair) =>
  ({
    ...descriptor,
    capabilities: {
      ...descriptor.capabilities,
      meshIdentityKey: Base64Url.encode(identity.publicKey),
    },
  }) satisfies ExecutionEnvironmentDescriptor;

/**
 * One machine as it runs: its links and channels, and its listener serving the channel and the
 * relay route. `relayClient` replaces what its route uses to go onward, as a compromised relay.
 * With `keepsRelays` it keeps channels to the relays it trusts, as a server does; `environmentId`
 * lets it claim another machine's environment with an identity of its own.
 */
export const machine = (
  name: string,
  options: {
    readonly relayEnabled?: boolean;
    readonly limits?: MeshRelayLimits;
    readonly privateNetworkOnly?: boolean;
    readonly relayClient?: (real: RelayClient) => RelayClient;
    readonly keepsRelays?: Partial<typeof MeshStanding.MeshStandingLimits.Service>;
    /** Decides the hellos of channels kept here, in place of the server's own. */
    readonly inbound?: typeof MeshChannelRoute.MeshInbound.Service;
    readonly channelLimits?: Partial<typeof MeshChannelRoute.MeshChannelLimits.Service>;
    readonly environmentId?: EnvironmentId;
    /** How long it waits for a relay to answer before trying the next. */
    readonly relayDeadline?: Duration.Duration;
    /** Bounds the inner handshake of channels it dials through a relay. */
    readonly handshakeDeadline?: Duration.Duration;
  } = {},
) =>
  Effect.gen(function* () {
    const identity = generateMeshIdentityKeyPair();
    const fingerprint = meshIdentityFingerprint(identity.publicKey);
    const descriptor = withIdentity(
      descriptorOf(options.environmentId ?? `environment-${name}`, name),
      identity,
    );
    const heard: Array<DiscoveredEntry> = [];
    const deadline =
      options.relayDeadline === undefined
        ? Layer.empty
        : Layer.succeed(MeshRelay.MeshRelayDeadline, options.relayDeadline);
    const handshakeDeadline =
      options.handshakeDeadline === undefined
        ? Layer.empty
        : Layer.succeed(MeshRelay.MeshRelayHandshakeDeadline, options.handshakeDeadline);
    // The keepalive clocks of the channels it dials through relays: each tick, run by the test.
    const relayedTicks: Array<() => void> = [];
    const relayedClock = Layer.effect(
      MeshChannels.MeshChannelPaths,
      MeshChannels.MeshChannelPaths.pipe(
        Effect.map((paths) => ({
          ...paths,
          setRelay: (dialer: MeshChannels.MeshRelayDialer) =>
            paths.setRelay((fingerprint, heard, onClosed, keepalive) =>
              dialer(fingerprint, heard, onClosed, {
                ...keepalive,
                every: (_ms, tick) => {
                  relayedTicks.push(tick);
                  return () => {
                    relayedTicks.splice(relayedTicks.indexOf(tick), 1);
                  };
                },
              }),
            ),
        })),
      ),
    );
    const services = yield* Layer.build(
      Layer.fresh(
        MeshRelay.layer.pipe(
          Layer.provide(deadline),
          Layer.provide(handshakeDeadline),
          Layer.provide(relayedClock),
          Layer.provideMerge(layerLinkingEnvironment(descriptor)),
        ),
      ),
    );
    // The HTTP client this machine's services dial with, for calls a test makes as they would.
    const context = Context.merge(
      services,
      yield* Layer.build(
        MeshChannels.layerHttpClient.pipe(Layer.provide(Layer.succeedContext(services))),
      ),
    );
    const links = Context.get(context, PeerLinks.PeerLinks);
    const channels = Context.get(context, MeshChannels.MeshChannels);
    const relay = Context.get(context, MeshRelay.MeshRelay);
    yield* channels.setRoutes(() => heard);
    const config =
      options.privateNetworkOnly === true
        ? Layer.effect(
            ServerConfig.ServerConfig,
            ServerConfig.ServerConfig.pipe(
              Effect.map((current) => ({ ...current, privateNetworkOnly: true })),
            ),
          )
        : Layer.empty;
    const listener = NodeHttp.createServer();
    // As `server.ts` serves a private-network-only listener: no connection from outside one.
    if (options.privateNetworkOnly === true) yield* closeNonPrivateNetworkConnections(listener);
    // Only these two come from the linking side: settings, config and environment are the served.
    const linkSide = Layer.succeedContext(
      Context.make(PeerLinks.PeerLinks, links).pipe(
        Context.add(
          MeshChannels.MeshChannelPaths,
          Context.get(context, MeshChannels.MeshChannelPaths),
        ),
      ),
    );
    // Each check the keeper makes waits for `runCheck`, which returns once that check is done,
    // and the keeper's clock moves only when `advanceKeeperClock` moves it.
    const checks = yield* Queue.unbounded<Deferred.Deferred<void>>();
    let lastCheck: Deferred.Deferred<void> | undefined;
    let keeperMillis = 0;
    const keeperEvents = yield* Queue.unbounded<"kept" | "closed">();
    const schedule = Layer.succeed(MeshStanding.MeshStandingSchedule, {
      now: () => keeperMillis,
      changed: (event) => Queue.offerUnsafe(keeperEvents, event),
      wait: () =>
        Effect.gen(function* () {
          if (lastCheck !== undefined) yield* Deferred.succeed(lastCheck, undefined);
          lastCheck = yield* Queue.take(checks);
        }),
    });
    const advanceKeeperClock = (by: Duration.Duration) =>
      Effect.sync(() => {
        keeperMillis += Duration.toMillis(by);
      });
    const runCheck = Effect.gen(function* () {
      const done = yield* Deferred.make<void>();
      yield* Queue.offer(checks, done);
      yield* Deferred.await(done);
    });
    const keeper =
      options.keepsRelays === undefined
        ? Layer.empty
        : MeshStanding.layer.pipe(
            Layer.provide(schedule),
            Layer.provide(
              Layer.succeed(MeshStanding.MeshStandingLimits, {
                ...MeshStanding.MeshStandingLimits.defaultValue(),
                ...options.keepsRelays,
              }),
            ),
            Layer.provide(Layer.succeed(MeshStanding.MeshListener, { server: listener })),
            Layer.provide(config),
          );
    const channelLimits =
      options.channelLimits === undefined
        ? Layer.empty
        : Layer.succeed(MeshChannelRoute.MeshChannelLimits, {
            ...MeshChannelRoute.MeshChannelLimits.defaultValue(),
            ...options.channelLimits,
          });
    const routes = Layer.mergeAll(
      MeshChannelRoute.layer.pipe(Layer.provide(channelLimits)),
      MeshRelayRoute.layerWith(options.limits ?? MESH_RELAY_DEFAULT_LIMITS).pipe(
        Layer.provide(config),
        Layer.provide(channelLimits),
      ),
      keeper,
    ).pipe(
      Layer.provide(
        options.inbound === undefined
          ? MeshStanding.layerInbound
          : Layer.succeed(MeshChannelRoute.MeshInbound, options.inbound),
      ),
      Layer.provide(linkSide),
      Layer.provide(
        Layer.mergeAll(
          Layer.effect(
            MeshChannelKey.MeshChannelKey,
            MeshChannelKey.makeCertified(identity, descriptor.environmentId),
          ),
          Layer.succeed(MeshIdentity.MeshIdentity, { ...identity, fingerprint }),
          Layer.succeed(MeshRelay.MeshRelay, options.relayClient?.(relay) ?? relay),
        ),
      ),
    );
    const server = yield* Layer.build(
      Layer.fresh(NodeHttpServer.layer(() => listener, { port: 0, host: "127.0.0.1" })),
    );
    const served = yield* servePeer(descriptor, Layer.empty, routes, identity).pipe(
      Effect.provideContext(server),
    );
    if (options.relayEnabled === true) {
      yield* served.settings.updateSettings({ meshRelayEnabled: true });
    }
    return {
      identity,
      fingerprint,
      descriptor,
      heard,
      context,
      links,
      relay,
      served,
      runCheck,
      /** The keepalive tick of each channel it holds through a relay, open now. */
      relayedTicks,
      advanceKeeperClock,
      /** Each time a channel it keeps opens or closes. */
      keeperEvents,
    };
  });

export type Machine = Effect.Success<ReturnType<typeof machine>>;

export const entryAt = (to: Machine, url: string): Effect.Effect<DiscoveredEntry> =>
  DateTime.now.pipe(
    Effect.map((now) => ({
      environmentId: to.descriptor.environmentId,
      label: to.descriptor.label,
      fingerprint: to.fingerprint,
      urls: [url],
      firstSeenAt: now,
      lastSeenAt: now,
      identityKey: Base64Url.encode(to.identity.publicKey),
      source: "127.0.0.1",
    })),
  );

/** `from` hears `to` at `url` and trusts it with a pairing code, as `t3 environment trust`. */
export const trust = (from: Machine, to: Machine, url = to.served.url) =>
  Effect.gen(function* () {
    const pairing = yield* to.served.auth.issuePairingCredential();
    const entry = yield* entryAt(to, url);
    from.heard.push(entry);
    const linked = yield* trustDiscovered(
      { active: true, entries: [entry] },
      {
        environmentId: entry.environmentId,
        fingerprint: entry.fingerprint,
        pairingCode: pairing.credential,
        access: "auto",
      },
      { links: from.links, channels: Context.get(from.context, MeshChannels.MeshChannels) },
    ).pipe(Effect.provide(from.context));
    return { linked, code: pairing.credential };
  });

/** `from` asks the linked machine `via` for a stream to `target`, as its dialer would. */
export const ask = (from: Machine, via: Machine, target: Machine, hops = 0) =>
  from.relay
    .openStream({ via: via.fingerprint, target: target.fingerprint, hops })
    .pipe(Effect.provide(from.context));

export const refusal = (from: Machine, via: Machine, target: Machine, hops = 0) =>
  ask(from, via, target, hops).pipe(
    Effect.flip,
    Effect.map((error) => error.refusal),
  );

export const linkedLabels = (to: Machine) =>
  to.served.linkedSessions.pipe(Effect.map((sessions) => sessions.length));

/** Every byte a relay carries, both ways, as the relay itself sees them. */
const carried = (
  socket: NodeStream.Duplex,
  seen: Array<Uint8Array>,
  alter: (chunk: Uint8Array) => Uint8Array = (chunk) => chunk,
) => {
  const outer = new NodeStream.Duplex({
    write(chunk: Uint8Array, _encoding, done) {
      const bytes = alter(chunk);
      seen.push(bytes);
      if (bytes.length === 0) return done();
      socket.write(bytes, done);
    },
    final(done) {
      socket.end();
      done();
    },
    read() {
      socket.resume();
    },
    destroy(error, done) {
      socket.destroy();
      done(error);
    },
  });
  socket.on("data", (chunk: Uint8Array) => {
    seen.push(chunk);
    if (!outer.push(chunk)) socket.pause();
  });
  socket.on("end", () => outer.push(null));
  socket.on("close", () => outer.destroy());
  return outer;
};

/** A relay that records what it carries and, through `alter`, changes it, fresh per stream. */
export const relayingThrough =
  (seen: Array<Uint8Array>, alter?: () => (chunk: Uint8Array) => Uint8Array) =>
  (real: RelayClient): RelayClient => ({
    ...real,
    openStream: (input) =>
      real.openStream(input).pipe(
        Effect.map(({ socket, head }) => {
          seen.push(head);
          return { socket: carried(socket, seen, alter?.()), head };
        }),
      ),
  });

/** Flips the last byte, inside the tag, of record `index` of a record stream. */
export const flipTagOfRecord = (index: number) => {
  let pending = new Uint8Array(0);
  let next = 0;
  return (chunk: Uint8Array) => {
    const joined = Buffer.concat([pending, chunk]);
    const records: Array<Uint8Array> = [];
    let offset = 0;
    while (joined.length - offset >= 2) {
      const end = offset + 2 + joined.readUInt16BE(offset);
      if (end > joined.length) break;
      const record = Uint8Array.from(joined.subarray(offset, end));
      if (next === index) record[record.length - 1] = (record.at(-1) ?? 0) ^ 1;
      next += 1;
      records.push(record);
      offset = end;
    }
    pending = Uint8Array.from(joined.subarray(offset));
    return Buffer.concat(records);
  };
};

/**
 * An address that forwards to `url`, counting the connections made to it; `closed` hears the
 * number of each one, counted from 1, when it closes.
 */
export const countingTo = (url: string) =>
  Effect.gen(function* () {
    const closed = yield* Queue.unbounded<number>();
    return yield* Effect.acquireRelease(
      Effect.promise(
        () =>
          new Promise<{
            readonly url: string;
            readonly connections: () => number;
            readonly closed: Queue.Dequeue<number>;
            readonly server: NodeNet.Server;
          }>((resolve) => {
            const target = new URL(url);
            let connections = 0;
            const server = NodeNet.createServer((client) => {
              connections += 1;
              const number = connections;
              const upstream = NodeNet.connect(Number(target.port), target.hostname);
              client.pipe(upstream);
              upstream.pipe(client);
              for (const socket of [client, upstream]) {
                socket.on("error", () => {});
                // Either end closing closes the other, as one connection would.
                socket.once("close", () => {
                  client.destroy();
                  upstream.destroy();
                });
              }
              client.once("close", () => Queue.offerUnsafe(closed, number));
            });
            server.listen(0, "127.0.0.1", () => {
              const address = server.address();
              const port = typeof address === "object" && address !== null ? address.port : 0;
              resolve({
                url: `http://127.0.0.1:${port}`,
                connections: () => connections,
                closed,
                server,
              });
            });
          }),
      ),
      (counting) => Effect.sync(() => counting.server.close()),
    );
  });

export const text = (chunks: ReadonlyArray<Uint8Array>) => Buffer.concat(chunks).toString("latin1");

/** A request to `url`'s relay route, sent as anything on the network could send it. */
export const rawRelayRequest = (url: string, target: string, authorization: string | undefined) =>
  Effect.promise(
    () =>
      new Promise<{ readonly status: number; readonly refused: unknown }>((resolve) => {
        const request = NodeHttp.request(`${url}${MESH_RELAY_ROUTE}`, {
          agent: false,
          headers: {
            connection: "Upgrade",
            upgrade: MESH_RELAY_PROTOCOL,
            [MESH_RELAY_TARGET_HEADER]: target,
            ...(authorization === undefined ? {} : { authorization }),
          },
        });
        request.on("response", (response) => {
          response.resume();
          resolve({
            status: response.statusCode ?? 0,
            refused: response.headers[MESH_RELAY_REFUSED_HEADER],
          });
        });
        request.on("upgrade", (_response, socket) => {
          socket.destroy();
          resolve({ status: 101, refused: undefined });
        });
        request.on("error", (error) => resolve({ status: 0, refused: error.message }));
        request.end();
      }),
  );

/**
 * An address that forwards to `url` until it is cut: then it refuses new connections and drops
 * the ones it carries, as a machine that moved behind NAT.
 */
export const cuttableTo = (url: string) =>
  Effect.acquireRelease(
    Effect.promise(
      () =>
        new Promise<{
          readonly url: string;
          readonly cut: () => void;
          readonly server: NodeNet.Server;
        }>((resolve) => {
          const target = new URL(url);
          const sockets = new Set<NodeNet.Socket>();
          const server = NodeNet.createServer((client) => {
            const upstream = NodeNet.connect(Number(target.port), target.hostname);
            client.pipe(upstream);
            upstream.pipe(client);
            for (const socket of [client, upstream]) {
              sockets.add(socket);
              socket.on("error", () => {});
              socket.on("close", () => sockets.delete(socket));
            }
          });
          server.listen(0, "127.0.0.1", () => {
            const address = server.address();
            const port = typeof address === "object" && address !== null ? address.port : 0;
            resolve({
              url: `http://127.0.0.1:${port}`,
              cut: () => {
                server.close();
                for (const socket of sockets) socket.destroy();
              },
              server,
            });
          });
        }),
    ),
    (cuttable) => Effect.sync(() => cuttable.cut()),
  );

/**
 * `from` asks `via` for a stream to `target` inside its own channel to `via`, as the dialer does,
 * but presenting `authorization` of its choosing; resolves to the refusal, or "taken".
 */
export const askInChannel = (
  from: Machine,
  via: Machine,
  target: Machine,
  authorization: string | undefined,
  /** Whether the channel to `via` may itself be relayed, as one reached through another. */
  relay = false,
  /** More headers, as a relay asking onward would send. */
  extra: Record<string, string> = {},
  /** Keeps the stream open, so it goes on holding its slot. */
  hold = false,
) =>
  Effect.gen(function* () {
    const paths = Context.get(from.context, MeshChannels.MeshChannelPaths);
    const channel = yield* paths.channel(via.fingerprint, { relay }).pipe(Effect.orDie);
    const opened = yield* Effect.tryPromise({
      try: () =>
        MeshRelay.upgradeInside(channel, meshOriginHost(via.fingerprint), {
          ...(authorization === undefined ? {} : { authorization }),
          [MESH_RELAY_TARGET_HEADER]: target.fingerprint.replaceAll("-", "").toLowerCase(),
          ...extra,
        }),
      catch: (cause) => (isRelayError(cause) ? cause.refusal : "unreachable"),
    }).pipe(Effect.result);
    if (Result.isFailure(opened)) return opened.failure;
    if (hold) {
      const { socket } = opened.success;
      yield* Effect.addFinalizer(() => Effect.sync(() => socket.destroy()));
    } else opened.success.socket.destroy();
    return "taken";
  });

const isRelayError = Schema.is(MeshRelay.MeshRelayError);
const meshOriginHost = (fingerprint: string) => new URL(meshOriginFor(fingerprint)).hostname;

/**
 * Chunks a relay carries, with `nextWithin(ms)`: true once another is carried, false if none is
 * within `ms` of real time.
 */
export const watchedChunks = () => {
  const chunks: Array<Uint8Array> = [];
  const waiting = new Set<() => void>();
  const push = chunks.push.bind(chunks);
  chunks.push = (...items) => {
    const length = push(...items);
    for (const wake of waiting) wake();
    waiting.clear();
    return length;
  };
  const nextWithin = (ms: number) =>
    Effect.promise(
      () =>
        new Promise<boolean>((resolve) => {
          const wake = () => {
            NodeTimers.clearTimeout(timer);
            resolve(true);
          };
          // @effect-diagnostics-next-line globalTimers:off - real time the relay has to carry it.
          const timer = NodeTimers.setTimeout(() => {
            waiting.delete(wake);
            resolve(false);
          }, ms);
          waiting.add(wake);
        }),
    );
  return { chunks, nextWithin };
};
