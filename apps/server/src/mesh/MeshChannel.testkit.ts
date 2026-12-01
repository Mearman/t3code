// @effect-diagnostics nodeBuiltinImport:off - A raw initiator speaks to the route over a socket.
import * as NodeCrypto from "node:crypto";
import * as NodeFS from "node:fs";
import * as NodeHttp from "node:http";
import * as NodeNet from "node:net";
import * as NodeOS from "node:os";
import * as NodeTimers from "node:timers";
import * as NodeTls from "node:tls";

import { NodeHttpServer } from "@effect/platform-node";
import * as NodeHttpServerRequest from "@effect/platform-node/NodeHttpServerRequest";
import {
  type EnvironmentId,
  type ExecutionEnvironmentDescriptor,
  MESH_CHANNEL_PROTOCOL,
  MESH_CHANNEL_ROUTE,
  type PeerLink,
  type ServerSettings as ServerSettingsValue,
} from "@t3tools/contracts";
import {
  createMeshChannel,
  createMeshRecordReader,
  decodeMeshFeatures,
  MESH_FEATURE_RESUME,
  MESH_REPLY_BYTES,
  type MeshChannel,
  meshRecord,
  parseMeshCertificate,
} from "@t3tools/shared/mesh/channel";
import {
  meshIdentityFingerprint,
  type MeshIdentityKeyPair,
  verifyMeshStaticKeyCertificate,
} from "@t3tools/shared/mesh/identity";
import { generateNoiseKeyPair } from "@t3tools/shared/mesh/keys.testkit";
import { createNkInitiatorWith, type NoiseTransport } from "@t3tools/shared/mesh/noise";
import {
  type MeshResumption,
  RESUME_NOTICE,
  startMeshResumption,
} from "@t3tools/shared/mesh/resumption";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as Duration from "effect/Duration";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import type * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as Option from "effect/Option";
import * as Base64Url from "effect/encoding/Base64Url";
import * as Result from "effect/Result";
import * as Layer from "effect/Layer";
import * as PubSub from "effect/PubSub";
import * as Stream from "effect/Stream";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as HttpRouter from "effect/http/HttpRouter";
import * as HttpServer from "effect/http/HttpServer";
import * as HttpServerRequest from "effect/http/HttpServerRequest";
import * as HttpServerResponse from "effect/http/HttpServerResponse";

import { deriveAuthClientMetadata, isDirectSameHostRequest } from "../auth/utils.ts";
import * as EffectNodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";

import * as EnvironmentAuth from "../auth/EnvironmentAuth.ts";
import * as ServerSecretStore from "../auth/ServerSecretStore.ts";
import * as ServerConfig from "../config.ts";
import * as PeerLinks from "../peer/PeerLinks.ts";
import * as Sqlite from "../persistence/Sqlite.ts";
import { layerLinkingEnvironment, servePeer } from "../peer/PeerLinks.testkit.ts";
import * as ServerSettings from "../serverSettings.ts";
import { type DiscoveredEntry, trustDiscovered } from "./discoveredEnvironments.ts";
import * as MeshChannelKey from "./MeshChannelKey.ts";
import { nodeMeshCrypto } from "./MeshCrypto.ts";
import * as MeshChannelOrigins from "./MeshChannelOrigins.ts";
import * as MeshChannelRoute from "./MeshChannelRoute.ts";
import * as MeshChannels from "./MeshChannels.ts";
import * as MeshHostGuard from "./MeshHostGuard.ts";
import {
  binaryMessage,
  clientFrame,
  createServerFrameReader,
  meshMessageCuts,
  OPCODE,
  webSocketHandshake,
} from "./MeshChannelWebSocket.testkit.ts";

export const withIdentity = (
  descriptor: ExecutionEnvironmentDescriptor,
  identity: MeshIdentityKeyPair,
) =>
  ({
    ...descriptor,
    capabilities: {
      ...descriptor.capabilities,
      meshIdentityKey: Base64Url.encode(identity.publicKey),
    },
  }) satisfies ExecutionEnvironmentDescriptor;

export const certified = (identity: MeshIdentityKeyPair, environmentId: EnvironmentId) =>
  MeshChannelKey.makeCertified(identity, environmentId);

/** Settings for the channel route whose changes are published, as the server's are. */
export const meshSettings = Effect.gen(function* () {
  const base = yield* ServerSettings.ServerSettingsService.pipe(
    Effect.provide(ServerSettings.layerTest({ linkedEnvironmentsEnabled: true })),
  );
  const changes = yield* PubSub.unbounded<ServerSettingsValue>();
  const service: ServerSettings.ServerSettingsService["Service"] = {
    ...base,
    streamChanges: Stream.fromPubSub(changes),
  };
  return {
    layer: Layer.succeed(ServerSettings.ServerSettingsService, service),
    /** Turns linking on or off at the route, publishing the change. */
    setLinking: (on: boolean) =>
      base.updateSettings({ linkedEnvironmentsEnabled: on }).pipe(
        Effect.flatMap((settings) => PubSub.publish(changes, settings)),
        Effect.orDie,
      ),
  };
});

/** What a request inside the channel looked like to the server, and an echo of its body. */
const holdListeners = new Map<string, () => void>();
const cutCounts = new Map<string, number>();
/** How many times a `/test/cut?id=<id>` request reached the server. */
export const cutCount = (id: string) => cutCounts.get(id) ?? 0;

/** Settles once `/test/hold?id=<id>` has arrived at the machine and started its wait. */
export const holdEntered = (id: string) =>
  new Promise<void>((settle) => holdListeners.set(id, settle));

const layerProbeRoutes = Layer.mergeAll(
  HttpRouter.add(
    "GET",
    "/test/client",
    Effect.gen(function* () {
      const request = yield* HttpServerRequest.HttpServerRequest;
      return yield* HttpServerResponse.json({
        direct: isDirectSameHostRequest(request),
        ip: deriveAuthClientMetadata({ request }).ipAddress ?? null,
      });
    }),
  ),
  // Answers 200 to a request presenting a link's or MCP client's bearer, 401 otherwise.
  HttpRouter.add(
    "GET",
    "/test/authenticated",
    Effect.gen(function* () {
      const request = yield* HttpServerRequest.HttpServerRequest;
      const auth = yield* EnvironmentAuth.EnvironmentAuth;
      const client = yield* auth.authenticateMcpClient(request).pipe(Effect.option);
      return HttpServerResponse.text(client._tag === "Some" ? "ok" : "no", {
        status: client._tag === "Some" ? 200 : 401,
      });
    }),
  ),
  // Answers 200 to a request presenting a client session, as the app's own requests do.
  HttpRouter.add(
    "GET",
    "/test/session",
    Effect.gen(function* () {
      const request = yield* HttpServerRequest.HttpServerRequest;
      const auth = yield* EnvironmentAuth.EnvironmentAuth;
      const session = yield* auth.authenticateHttpRequest(request).pipe(Effect.option);
      return HttpServerResponse.text(session._tag === "Some" ? "ok" : "no", {
        status: session._tag === "Some" ? 200 : 401,
      });
    }),
  ),
  // Cuts the connection under the request after it has been read, counting each one by `id`, so a
  // test can see whether a request whose stream was reset is ever sent again.
  HttpRouter.add(
    "GET",
    "/test/cut",
    Effect.gen(function* () {
      const request = yield* HttpServerRequest.HttpServerRequest;
      const id = new URL(request.url, "http://x").searchParams.get("id") ?? "";
      cutCounts.set(id, (cutCounts.get(id) ?? 0) + 1);
      NodeHttpServerRequest.toIncomingMessage(request).socket.destroy();
      return yield* Effect.never;
    }),
  ),
  // Answers after `ms` on the test clock, so a stream stays open across a deadline; `holdEntered`
  // says when it began waiting, so a test moves the clock only once the wait is on it.
  HttpRouter.add(
    "GET",
    "/test/hold",
    Effect.gen(function* () {
      const request = yield* HttpServerRequest.HttpServerRequest;
      const params = new URL(request.url, "http://x").searchParams;
      const ms = Number(params.get("ms") ?? "0");
      // The listener's promise settles in a later microtask, after this fiber has begun to sleep.
      holdListeners.get(params.get("id") ?? "")?.();
      yield* Effect.sleep(Duration.millis(ms));
      return HttpServerResponse.text("held");
    }),
  ),
  // Echoes every WebSocket message back, as a stand-in for the RPC socket at `/ws`.
  HttpRouter.add(
    "GET",
    "/test/socket",
    Effect.gen(function* () {
      const request = yield* HttpServerRequest.HttpServerRequest;
      const socket = yield* request.upgrade;
      const reader = yield* socket.reader;
      const writer = yield* socket.writer;
      while (true) {
        for (const message of yield* reader.pull) yield* writer.write(message);
      }
    }).pipe(Effect.scoped, Effect.ignoreCause, Effect.as(HttpServerResponse.empty())),
  ),
  HttpRouter.add(
    "POST",
    "/test/echo",
    Effect.gen(function* () {
      const request = yield* HttpServerRequest.HttpServerRequest;
      const body = yield* request.text;
      return yield* HttpServerResponse.json({ method: request.method, body });
    }).pipe(Effect.orDie),
  ),
);

// `NodeHttpServer.layerTest`, listening on every IPv4 address in place of loopback alone.
const layerTestOnEveryAddress = HttpServer.layerTestClient.pipe(
  Layer.provide(
    Layer.fresh(FetchHttpClient.layer).pipe(
      Layer.provide(Layer.succeed(FetchHttpClient.RequestInit)({ keepalive: false })),
    ),
  ),
  Layer.provideMerge(NodeHttpServer.layer(NodeHttp.createServer, { port: 0, host: "0.0.0.0" })),
);

/** This machine's first non-loopback IPv4 address; the tests that need one fail where none exists. */
export const lanAddress = () => {
  const address = Object.values(NodeOS.networkInterfaces())
    .flatMap((entries) => entries ?? [])
    .find((entry) => entry.family === "IPv4" && !entry.internal)?.address;
  if (address === undefined) throw new Error("This machine has no non-loopback IPv4 address.");
  return address;
};

/**
 * A machine on its own listener. `proof` signs its identity proofs; `channel` is its channel key, or none for a server without the channel, as an older or upstream one.
 */
export const serveMachine = <E = never, R = never, ET = never, RT = never>(options: {
  readonly descriptor: ExecutionEnvironmentDescriptor;
  readonly proof: MeshIdentityKeyPair;
  readonly channel: Effect.Effect<MeshChannelKey.MeshChannelKey["Service"]> | undefined;
  readonly settings?: Layer.Layer<ServerSettings.ServerSettingsService>;
  readonly limits?: Partial<typeof MeshChannelRoute.MeshChannelLimits.Service>;
  /** What the route admits a page from; by default the OS's names and the desktop renderer. */
  readonly origins?: typeof MeshChannelOrigins.MeshChannelOrigins.Service;
  /** Listens on every IPv4 address, not only loopback, so a test can arrive on another one. */
  readonly listenOnEveryAddress?: boolean;
  /** More of its routes, as a machine serving linked threads has. */
  readonly routes?: Layer.Layer<never, E, R>;
  /** Its `/mcp` tools, none by default. */
  readonly tools?: Layer.Layer<never, ET, RT>;
}) =>
  Layer.build(
    Layer.fresh(
      options.listenOnEveryAddress === true ? layerTestOnEveryAddress : NodeHttpServer.layerTest,
    ),
  ).pipe(
    Effect.flatMap((server) =>
      servePeer(
        options.descriptor,
        options.tools ?? Layer.empty,
        (options.channel === undefined
          ? Layer.merge(layerProbeRoutes, options.routes ?? Layer.empty)
          : Layer.mergeAll(
              layerProbeRoutes,
              options.routes ?? Layer.empty,
              MeshChannelRoute.layer.pipe(
                Layer.provide(Layer.effect(MeshChannelKey.MeshChannelKey, options.channel)),
                Layer.provide(options.settings ?? Layer.empty),
                Layer.provide(
                  Layer.succeed(MeshChannelRoute.MeshChannelLimits, {
                    ...MeshChannelRoute.MeshChannelLimits.defaultValue(),
                    ...options.limits,
                  }),
                ),
                Layer.provide(
                  options.origins === undefined
                    ? Layer.empty
                    : Layer.succeed(MeshChannelOrigins.MeshChannelOrigins, options.origins),
                ),
              ),
            )
        ).pipe(Layer.provide(MeshHostGuard.layer)),
        options.proof,
      ).pipe(Effect.provideContext(server)),
    ),
  );
export type ServedMachine = Effect.Success<ReturnType<typeof serveMachine>>;

/** A database and secret store that outlive one run of the linking machine, as across a restart. */
export const persistentState = Layer.build(
  Layer.mergeAll(Sqlite.layerMemory, ServerSecretStore.layer).pipe(
    Layer.provide(ServerConfig.layerTest(process.cwd(), { prefix: "t3-mesh-state-" })),
    Layer.provide(Layer.mergeAll(NodeServices.layer, EffectNodeCrypto.layer)),
  ),
).pipe(Effect.map((context) => Layer.succeedContext(context)));

/**
 * The machine that trusts: its links, and the channels every HTTP client here goes through. With
 * `state`, a fresh run over the same database and secrets, as after a restart.
 */
export const linking = (
  descriptor: ExecutionEnvironmentDescriptor,
  state?: Effect.Success<typeof persistentState>,
) =>
  Layer.build(
    Layer.fresh(
      state === undefined
        ? layerLinkingEnvironment(descriptor)
        : layerLinkingEnvironment(descriptor, state, state),
    ),
  ).pipe(
    // The HTTP client the linking machine's services use, for calls a test makes as they would.
    Effect.flatMap((context) =>
      Layer.build(
        MeshChannels.layerHttpClient.pipe(Layer.provide(Layer.succeedContext(context))),
      ).pipe(Effect.map((client) => Context.merge(context, client))),
    ),
    Effect.map((context) => ({
      context,
      links: Context.get(context, PeerLinks.PeerLinks),
      channels: Context.get(context, MeshChannels.MeshChannels),
    })),
  );
export type Linking = Effect.Success<ReturnType<typeof linking>>;

export interface Tap {
  readonly url: string;
  readonly sent: Array<Buffer>;
  readonly received: Array<Buffer>;
  readonly server: NodeNet.Server;
  readonly sockets: Set<NodeNet.Socket>;
  /** Bytes the initiator sent on each connection through the tap, in the order they opened. */
  readonly sentBy: () => ReadonlyArray<number>;
  /** Connections made through the tap, and those still open. */
  readonly connections: () => number;
  readonly open: () => number;
  readonly goDark: () => void;
  /** New connections are answered 503 by the tap itself, the next `count` or every one. */
  readonly answerBusy: (count?: number) => void;
  /** Connections the tap answered busy. */
  readonly busyAnswers: () => number;
  /**
   * Replies from the machine on the connections open now are held until `release`, so a request
   * on them stays in flight while new connections, a measuring handshake among them, carry on.
   */
  readonly hold: () => void;
  /** Replies on the next connection made are held until `release`, as `hold` does for open ones. */
  readonly holdNext: () => void;
  readonly release: () => void;
  /**
   * While on, each new connection is cut as it is accepted, before any byte crosses, as an address that stopped taking connections does; connections already open carry on.
   */
  readonly cutNew: (on: boolean) => void;
  /**
   * Connections open now carry each chunk `ms` late from here on, and new ones do not: a machine
   * slow to answer requests on its open channel while a fresh handshake is quick.
   */
  readonly slowOpen: (ms: number) => void;
  /** Connections made from now on carry each chunk `ms` late, as a path that got slower does. */
  readonly slowNew: (ms: number) => void;
  /** Runs `react` as each new connection through the tap is made, before any of its bytes. */
  readonly onConnection: (react: () => void) => void;
  /** Resolves when the dark tap next swallows bytes the initiator sent. */
  readonly swallowed: () => Promise<void>;
  /** Resolves when a held reply next arrives from the machine. */
  readonly held: () => Promise<void>;
  /** Resolves when a connection through the tap next closes, from either end. */
  readonly nextClose: () => Promise<void>;
}

/** The longest delay a Node timer keeps; a longer one fires at once. */
const MAX_TIMER_MS = 2 ** 31 - 1;

const BUSY_REPLY =
  "HTTP/1.1 503 Service Unavailable\r\ncontent-length: 0\r\nconnection: close\r\n\r\n";

/**
 * Every byte between two machines, each way, as anyone on the network could record it. A tap can go dark as a route does when its network goes away (open connections carry nothing, new ones are cut), answer busy as a full machine or a host that took the address over does, cut new connections alone, or carry new connections' chunks late, as a path that stopped answering does.
 */
export const tapTo = (url: string) =>
  Effect.acquireRelease(
    Effect.promise(
      () =>
        new Promise<Tap>((resolve) => {
          const target = new URL(url);
          const sent: Array<Buffer> = [];
          const received: Array<Buffer> = [];
          const sockets = new Set<NodeNet.Socket>();
          let connections = 0;
          let busy = 0;
          let busyAnswers = 0;
          let dark = false;
          let cutting = false;
          let holdingNext = false;
          const holding = new Set<number>();
          const heldReplies: Array<() => void> = [];
          const waiting: Array<() => void> = [];
          const holdWaiting: Array<() => void> = [];
          const closing: Array<() => void> = [];
          const slowed: Array<{ delayMs: number }> = [];
          const perConnection: Array<number> = [];
          let newLagMs = 0;
          const connectionHooks: Array<() => void> = [];
          const later = (lag: { delayMs: number }, act: () => void) => {
            if (lag.delayMs === 0) return act();
            // @effect-diagnostics-next-line globalTimers:off - a path that stopped answering.
            NodeTimers.setTimeout(act, lag.delayMs);
          };
          const server = NodeNet.createServer((client) => {
            connections += 1;
            for (const react of connectionHooks) react();
            if (busy > 0) {
              busy -= 1;
              busyAnswers += 1;
              sockets.add(client);
              client.on("error", () => {});
              client.on("close", () => sockets.delete(client));
              client.once("data", () => client.end(BUSY_REPLY));
              return;
            }
            if (dark || cutting) return client.destroy();
            const lag = { delayMs: newLagMs };
            slowed.push(lag);
            const index = perConnection.push(0) - 1;
            if (holdingNext) holding.add(index);
            holdingNext = false;
            const upstream = NodeNet.connect(Number(target.port), target.hostname);
            for (const socket of [client, upstream]) {
              sockets.add(socket);
              socket.on("error", () => {});
              socket.on("close", () => {
                sockets.delete(socket);
                client.destroy();
                upstream.destroy();
                for (const wake of closing.splice(0)) wake();
              });
            }
            client.on("data", (chunk: Buffer) => {
              if (dark) return void waiting.splice(0).forEach((wake) => wake());
              sent.push(chunk);
              perConnection[index] = (perConnection[index] ?? 0) + chunk.length;
              later(lag, () => upstream.write(chunk));
            });
            upstream.on("data", (chunk: Buffer) => {
              if (dark) return;
              received.push(chunk);
              const deliver = () => later(lag, () => client.write(chunk));
              if (!holding.has(index)) return deliver();
              heldReplies.push(deliver);
              for (const wake of holdWaiting.splice(0)) wake();
            });
          });
          server.listen(0, "127.0.0.1", () => {
            const address = server.address();
            const port = typeof address === "object" && address !== null ? address.port : 0;
            resolve({
              url: `http://127.0.0.1:${port}/`,
              sent,
              received,
              server,
              sockets,
              connections: () => connections,
              sentBy: () => [...perConnection],
              // Each connection through the tap is two sockets, one each side.
              open: () => Math.floor(sockets.size / 2),
              goDark: () => {
                dark = true;
              },
              answerBusy: (count = Number.POSITIVE_INFINITY) => {
                busy = count;
              },
              busyAnswers: () => busyAnswers,
              hold: () => {
                for (let open = 0; open < perConnection.length; open++) holding.add(open);
              },
              holdNext: () => {
                holdingNext = true;
              },
              cutNew: (on) => {
                cutting = on;
              },
              release: () => {
                holding.clear();
                for (const deliver of heldReplies.splice(0)) deliver();
              },
              onConnection: (react) => {
                connectionHooks.push(react);
              },
              slowNew: (ms) => {
                // A timer past this fires at once, which would answer what the test meant to hold.
                if (ms > MAX_TIMER_MS)
                  throw new RangeError(`A tap delay of ${ms} ms is past a timer's range.`);
                newLagMs = ms;
              },
              slowOpen: (ms) => {
                for (const lag of slowed) lag.delayMs = ms;
              },
              swallowed: () => new Promise((wake) => waiting.push(wake)),
              held: () => new Promise((wake) => holdWaiting.push(wake)),
              nextClose: () => new Promise((wake) => closing.push(wake)),
            });
          });
        }),
    ),
    (tap) =>
      Effect.sync(() => {
        for (const socket of tap.sockets) socket.destroy();
        tap.server.close();
      }),
  );

/**
 * An https route to `url`: TLS ends here with the localhost fixture certificate, trusted for the scope, and the plaintext goes on to `url`. While `breaking`, a connection is accepted and then closed before TLS completes, so the client's TCP connect succeeds and its TLS handshake fails.
 */
export const tlsTap = (url: string) =>
  Effect.acquireRelease(
    Effect.promise(async () => {
      const target = new URL(url);
      const certificate = NodeFS.readFileSync(
        new URL("../peer/fixtures/localhost-cert.pem", import.meta.url),
        "utf8",
      );
      const defaults = NodeTls.getCACertificates("default");
      NodeTls.setDefaultCACertificates([...defaults, certificate]);
      const upgrades: Array<string> = [];
      const sockets = new Set<NodeNet.Socket>();
      const keep = (socket: NodeNet.Socket) => {
        sockets.add(socket);
        socket.on("error", () => {});
        socket.on("close", () => sockets.delete(socket));
      };
      const tls = NodeTls.createServer(
        {
          key: NodeFS.readFileSync(new URL("../peer/fixtures/localhost-key.pem", import.meta.url)),
          cert: certificate,
        },
        (client) => {
          const upstream = NodeNet.connect(Number(target.port), target.hostname);
          keep(client);
          keep(upstream);
          client.on("close", () => upstream.destroy());
          upstream.on("close", () => client.destroy());
          client.once("data", (chunk: Buffer) => upgrades.push(chunk.toString("latin1")));
          client.pipe(upstream);
          upstream.pipe(client);
        },
      );
      const state = { breaking: false };
      const server = NodeNet.createServer((raw) => {
        keep(raw);
        if (state.breaking) raw.destroy();
        else tls.emit("connection", raw);
      });
      await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
      const address = server.address();
      const port = typeof address === "object" && address !== null ? address.port : 0;
      return { url: `https://127.0.0.1:${port}/`, upgrades, sockets, state, server, defaults };
    }),
    (tap) =>
      Effect.sync(() => {
        for (const socket of tap.sockets) socket.destroy();
        tap.server.close();
        NodeTls.setDefaultCACertificates(tap.defaults);
      }),
  );

/** Resolves after `ms` of real time, whatever the test clock says. */
const realDelay = (ms: number) =>
  Effect.promise(
    () =>
      new Promise<void>((wake) => {
        // @effect-diagnostics-next-line globalTimers:off - real time while the test clock is held.
        NodeTimers.setTimeout(wake, ms).unref();
      }),
  );

/** The fiber's exit if it ends within `ms` of real time, or none if it is still running. */
export const exitWithin = <A, E>(fiber: Fiber.Fiber<A, E>, ms: number) =>
  Fiber.await(fiber).pipe(
    Effect.asSome,
    Effect.raceFirst(realDelay(ms).pipe(Effect.as(Option.none<Exit.Exit<A, E>>()))),
  );

/** Everything a tap recorded, as text, to search for what must not appear in clear. */
export const concatenated = (chunks: ReadonlyArray<Buffer>) =>
  Buffer.concat(chunks).toString("latin1");

/** A discovered entry for `identity`, announcing `urls`. */
export const entryFor = (
  descriptor: ExecutionEnvironmentDescriptor,
  identity: MeshIdentityKeyPair,
  ...urls: ReadonlyArray<string>
): Effect.Effect<DiscoveredEntry> =>
  DateTime.now.pipe(
    Effect.map((now) => ({
      environmentId: descriptor.environmentId,
      label: descriptor.label,
      fingerprint: meshIdentityFingerprint(identity.publicKey),
      urls,
      firstSeenAt: now,
      lastSeenAt: now,
      identityKey: Base64Url.encode(identity.publicKey),
      source: "127.0.0.1",
    })),
  );

/** Trusts `entry` with a pairing code from `issuer`, as `t3 environment trust` does. */
export const trust = (a: Linking, entry: DiscoveredEntry, issuer: ServedMachine) =>
  Effect.gen(function* () {
    const pairing = yield* issuer.auth.issuePairingCredential();
    yield* a.channels.setRoutes(() => [entry]);
    const linked: PeerLink = yield* trustDiscovered(
      { active: true, entries: [entry] },
      {
        environmentId: entry.environmentId,
        fingerprint: entry.fingerprint,
        pairingCode: pairing.credential,
        access: "auto",
      },
      { links: a.links, channels: a.channels },
    ).pipe(Effect.provide(a.context));
    return { linked, code: pairing.credential };
  });

/** Which upgrade a raw initiator opens the channel with: the custom one, or a standard WebSocket. */
export type MeshTransport = "upgrade" | "websocket";
export const MESH_TRANSPORTS: ReadonlyArray<MeshTransport> = ["upgrade", "websocket"];

export interface RawChannel {
  /** The HTTP status line when the route answered anything but the upgrade. */
  readonly status: string | undefined;
  /** The head of the route's answer, the 101 included. */
  readonly head: string | undefined;
  readonly channel: MeshChannel | undefined;
  readonly transport: NoiseTransport | undefined;
  /** What the responder offered in its handshake reply. */
  readonly features: number | undefined;
  readonly socket: NodeNet.Socket;
  /** Writes bytes as the channel's records, framed as WebSocket messages on that transport. */
  readonly send: (bytes: Uint8Array) => void;
  /** Settles when the connection closes. */
  readonly closed: Promise<void>;
  /** The responder's WebSocket close code, or nothing once the connection closed without one. */
  readonly closeCode: Promise<number | undefined>;
  /** Records received so far, the handshake's included. */
  readonly received: () => number;
  /** Settles once `count` records have arrived in all. */
  readonly receivedAtLeast: (count: number) => Promise<void>;
  /** What the responder said on control streams: "drain", or "ticket <ticket>". */
  readonly notices: ReadonlyArray<string>;
  /** Settles once a notice starting with `prefix` has arrived. */
  readonly noticed: (prefix: string) => Promise<void>;
  /** The resumption the latest ticket notice offers, verified; undefined before one. */
  readonly resumption: () => MeshResumption | undefined;
}

/** What the hand-written initiator holds once the NK handshake has finished. */
type Established = { readonly transport: NoiseTransport; readonly features: number };

const silentHandlers = { data: () => {}, end: () => {}, reset: () => {}, credit: () => {} };

/**
 * The resumption the latest `ticket <t> <certificate>` notice offers, verified as the shared
 * initiator verifies it: the certificate is `identity`'s, current, and for `staticPublicKey`.
 */
const resumptionFrom = (
  notices: ReadonlyArray<string>,
  staticPublicKey: Uint8Array | undefined,
  identity: MeshIdentityKeyPair,
  environmentId: EnvironmentId,
  nowSeconds: number,
): MeshResumption | undefined => {
  const notice = notices.findLast((each) => each.startsWith("ticket "));
  if (notice === undefined || staticPublicKey === undefined) return undefined;
  const [, ticketField, certificateField] = notice.split(" ");
  if (ticketField === undefined || certificateField === undefined) return undefined;
  const verified = verifyMeshStaticKeyCertificate(
    parseMeshCertificate(Result.getOrThrow(Base64Url.decode(certificateField))),
    {
      identityPublicKey: identity.publicKey,
      environmentId,
      nowSeconds,
    },
  );
  if (!verified.ok) return undefined;
  return {
    ticket: Result.getOrThrow(Base64Url.decode(ticketField)),
    staticPublicKey: verified.staticPublicKey,
    notAfter: verified.notAfter,
  };
};

/**
 * A hand-written initiator, as anyone on the network could write one: it upgrades (with `transport`, the custom upgrade by default), checks the certificate against `identity` and finishes the handshake, or stops after the certificate when `handshake` is false. `headers` are added to the upgrade request, and `host` is its `Host`. Over a WebSocket it offers `protocols`, `t3-mesh` by default, and sends each turn's records cut as `meshMessageCuts` describes.
 */
export const rawChannel = (
  url: string,
  identity: MeshIdentityKeyPair,
  environmentId: EnvironmentId,
  options: {
    readonly handshake?: boolean;
    readonly headers?: string;
    readonly host?: string;
    readonly upgrade?: boolean;
    readonly transport?: MeshTransport;
    readonly protocols?: string | undefined;
    /** Resumes as a linked machine does: an early first message, ticket inside, in the upgrade. */
    readonly resumption?: MeshResumption;
    /** Says it can resume once the channel is open, when the responder offered it; true by default. */
    readonly announce?: boolean;
    /** How one turn's records become WebSocket messages; `meshMessageCuts` by default. */
    readonly cuts?: (records: ReadonlyArray<Uint8Array>) => ReadonlyArray<Uint8Array>;
  } = {},
) =>
  Effect.flatMap(Clock.currentTimeMillis, (nowMillis) =>
    Effect.promise(
      () =>
        new Promise<RawChannel>((resolve) => {
          const target = new URL(url);
          const webSocket = options.transport === "websocket";
          const early =
            options.resumption === undefined
              ? undefined
              : startMeshResumption({
                  resumption: options.resumption,
                  nowSeconds: Math.floor(nowMillis / 1000),
                  crypto: nodeMeshCrypto,
                });
          let certificateSeen = false;
          const socket = NodeNet.connect(Number(target.port), target.hostname);
          // A responder that never finishes the handshake ends the attempt, closed.
          // @effect-diagnostics-next-line globalTimers:off - real time while the test clock is held.
          const unanswered = NodeTimers.setTimeout(
            () => socket.destroy(),
            ANSWER_WITHIN_MS,
          ).unref();
          socket.once("close", () => NodeTimers.clearTimeout(unanswered));
          const closed = new Promise<void>((settle) => socket.once("close", () => settle()));
          let closeCode: number | undefined;
          const closeCodeSeen = closed.then(() => closeCode);
          const notices: Array<string> = [];
          const listeners: Array<() => void> = [];
          let received = 0;
          const arrivals: Array<() => void> = [];
          const receivedAtLeast = (count: number): Promise<void> =>
            received >= count
              ? Promise.resolve()
              : new Promise<void>((settle) => arrivals.push(settle)).then(() =>
                  receivedAtLeast(count),
                );
          const noticed = (prefix: string): Promise<void> =>
            notices.some((notice) => notice.startsWith(prefix))
              ? Promise.resolve()
              : new Promise<void>((settle) => listeners.push(settle)).then(() => noticed(prefix));
          let queued: Array<Uint8Array> = [];
          const flush = () => {
            const records = queued;
            queued = [];
            for (const message of (options.cuts ?? meshMessageCuts)(records)) {
              socket.write(binaryMessage(message));
            }
          };
          const send = (bytes: Uint8Array) => {
            if (!webSocket) {
              socket.write(bytes);
              return;
            }
            if (queued.length === 0) queueMicrotask(flush);
            queued.push(bytes);
          };
          let head: string | undefined;
          let settled = false;
          const done = (
            result: Omit<
              RawChannel,
              | "socket"
              | "closed"
              | "notices"
              | "noticed"
              | "send"
              | "closeCode"
              | "received"
              | "receivedAtLeast"
              | "head"
              | "resumption"
            >,
          ) => {
            settled = true;
            NodeTimers.clearTimeout(unanswered);
            resolve({
              ...result,
              head,
              socket,
              send,
              closed,
              closeCode: closeCodeSeen,
              received: () => received,
              receivedAtLeast,
              notices,
              noticed,
              resumption: () =>
                resumptionFrom(
                  notices,
                  staticPublicKey,
                  identity,
                  environmentId,
                  Math.floor(nowMillis / 1000),
                ),
            });
          };
          let pending = Buffer.alloc(0);
          let headDone = false;
          const split = createMeshRecordReader();
          const frames = createServerFrameReader();
          let finish: ((second: Uint8Array) => Established) | undefined;
          let channel: MeshChannel | undefined;
          let staticPublicKey: Uint8Array | undefined = early?.staticPublicKey;
          // A resumed channel's first record is the reply, shorter than any certificate.
          if (early !== undefined) {
            const { nk } = early;
            finish = (second) => {
              const established = nk.readSecond(second);
              return {
                transport: established.transport,
                features: decodeMeshFeatures(established.payload),
              };
            };
          }
          socket.on("error", () => {});
          socket.on("close", () => {
            channel?.close();
            // A connection that ends before the channel opened answers as closed, whatever it sent.
            if (!settled)
              done({
                status: "closed",
                channel: undefined,
                transport: undefined,
                features: undefined,
              });
          });
          const onRecord = (record: Uint8Array) => {
            received += 1;
            for (const arrived of arrivals.splice(0)) arrived();
            if (channel !== undefined) {
              channel.receive(record);
            } else if (
              finish === undefined ||
              (early !== undefined && record.length !== MESH_REPLY_BYTES && !certificateSeen)
            ) {
              certificateSeen = true;
              const verified = verifyMeshStaticKeyCertificate(parseMeshCertificate(record), {
                identityPublicKey: identity.publicKey,
                environmentId,
                nowSeconds: Math.floor(nowMillis / 1000),
              });
              // A certificate the pinned identity did not sign ends the attempt, as a client does.
              if (!verified.ok) return socket.destroy();
              if (options.handshake === false) {
                return done({
                  status: undefined,
                  channel: undefined,
                  transport: undefined,
                  features: undefined,
                });
              }
              const nk = createNkInitiatorWith({
                responderStaticPublicKey: verified.staticPublicKey,
                ephemeralPrivateKey: generateNoiseKeyPair().privateKey,
              });
              finish = (second) => {
                const established = nk.readSecond(second);
                return {
                  transport: established.transport,
                  features: decodeMeshFeatures(established.payload),
                };
              };
              staticPublicKey = verified.staticPublicKey;
              send(meshRecord(nk.writeFirst()));
            } else {
              let handshake: Established;
              try {
                handshake = finish(record);
              } catch {
                return socket.destroy();
              }
              const transport = handshake.transport;
              channel = createMeshChannel({
                transport,
                features: handshake.features,
                role: "initiator",
                write: send,
                accept: (_streamId, kind, head) => {
                  if (kind === "control") {
                    notices.push(new TextDecoder().decode(head));
                    for (const listener of listeners.splice(0)) listener();
                  }
                  return undefined;
                },
                onClose: () => socket.destroy(),
              });
              const opened = {
                status: undefined,
                channel,
                transport,
                features: handshake.features,
              };
              // An initiator that can resume says so, as the shared initiator does. The channel is
              // handed over once the responder has refused the notice, so a test that steps the
              // clock next never has the notice's activity land after its step.
              if ((handshake.features & MESH_FEATURE_RESUME) !== 0 && options.announce !== false) {
                channel.open("control", new TextEncoder().encode(RESUME_NOTICE), {
                  ...silentHandlers,
                  reset: () => done(opened),
                });
                // A channel that ends first is handed over as it is, for the test to see it closed.
                socket.once("close", () => settled || done(opened));
              } else {
                done(opened);
              }
            }
          };
          const onBytes = (bytes: Uint8Array) => {
            if (!webSocket) {
              for (const record of split.push(bytes)) onRecord(record);
              return;
            }
            for (const frame of frames.push(bytes)) {
              if (frame.opcode === OPCODE.binary || frame.opcode === OPCODE.continuation) {
                for (const record of split.push(frame.payload)) onRecord(record);
              } else if (frame.opcode === OPCODE.close) {
                closeCode = frame.payload.length >= 2 ? frame.payload.readUInt16BE(0) : undefined;
                // Answers the close as a browser does, then leaves.
                socket.end(clientFrame(0x80 | OPCODE.close, frame.payload.subarray(0, 2)));
                socket.destroy();
              }
            }
          };
          socket.on("data", (chunk: Buffer) => {
            let rest: Uint8Array = chunk;
            if (!headDone) {
              pending = Buffer.concat([pending, chunk]);
              const end = pending.indexOf("\r\n\r\n");
              if (end === -1) return;
              headDone = true;
              head = pending.subarray(0, end).toString();
              const status = head.slice(0, head.indexOf("\r\n"));
              if (!status.includes(" 101 ")) {
                return done({
                  status,
                  channel: undefined,
                  transport: undefined,
                  features: undefined,
                });
              }
              rest = pending.subarray(end + 4);
            }
            onBytes(rest);
          });
          const host = options.host ?? "x";
          const extra =
            (options.headers ?? "") +
            (early !== undefined && !webSocket ? `t3-mesh-ticket: ${early.field}\r\n` : "");
          if (webSocket && options.upgrade !== false) {
            socket.write(
              webSocketHandshake({
                path: MESH_CHANNEL_ROUTE,
                host,
                key: NodeCrypto.randomBytes(16).toString("base64"),
                protocols:
                  "protocols" in options
                    ? options.protocols
                    : early !== undefined
                      ? `${MESH_CHANNEL_PROTOCOL}, t3-mesh-ticket.${early.field}`
                      : MESH_CHANNEL_PROTOCOL,
                headers: extra,
              }),
            );
            return;
          }
          const upgrade =
            options.upgrade === false ? "" : "Connection: Upgrade\r\nUpgrade: t3-mesh\r\n";
          socket.write(
            `GET ${MESH_CHANNEL_ROUTE} HTTP/1.1\r\nHost: ${host}\r\n${upgrade}${extra}\r\n`,
          );
        }),
    ),
  );

/** Real time a test waits for an answer that a broken responder never gives, so it fails on its assertion. */
export const ANSWER_WITHIN_MS = 5_000;

/** `promise`, or `fallback` once `ms` of real time have passed. */
export const settlesWithin = <A>(promise: Promise<A>, ms: number, fallback: A) =>
  Promise.race([
    promise,
    new Promise<A>((settle) =>
      // @effect-diagnostics-next-line globalTimers:off - real time while the test clock is held.
      NodeTimers.setTimeout(() => settle(fallback), ms).unref(),
    ),
  ]);

/** Whether the responder sent a control notice starting with `prefix` within `ms` of real time, whatever the test clock says. */
export const noticedWithin = (raw: RawChannel, prefix: string, ms: number) =>
  Effect.promise(() =>
    settlesWithin(
      raw.noticed(prefix).then(() => true),
      ms,
      false,
    ),
  );

/** Whether the connection closed within `ms` of real time, whatever the test clock says. */
export const closesWithin = (raw: RawChannel, ms: number) =>
  Effect.promise(() =>
    Promise.race([
      raw.closed.then(() => true),
      new Promise<boolean>((settle) =>
        // @effect-diagnostics-next-line globalTimers:off - real time while the test clock is held.
        NodeTimers.setTimeout(() => settle(false), ms).unref(),
      ),
    ]),
  );

/** Sends one HTTP/1.1 request on a new stream of `channel`; resolves with the whole response. */
export const requestOver = (channel: MeshChannel, request: string) =>
  Effect.promise(
    () =>
      new Promise<string>((resolve, reject) => {
        let text = "";
        const id = channel.open("http", new Uint8Array(0), {
          data: (data) => {
            text += new TextDecoder().decode(data);
            channel.consume(id, data.length);
            const end = text.indexOf("\r\n\r\n");
            const length = /content-length: *(\d+)/iu.exec(text)?.[1];
            if (end !== -1 && length !== undefined && text.length >= end + 4 + Number(length)) {
              resolve(text);
            }
          },
          end: () => resolve(text),
          reset: (code) => reject(new Error(`reset ${code}`)),
          credit: () => {},
        });
        channel.send(id, new TextEncoder().encode(request));
      }),
  );
