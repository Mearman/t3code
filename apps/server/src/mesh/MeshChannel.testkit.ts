// @effect-diagnostics nodeBuiltinImport:off - A raw initiator speaks to the route over a socket.
import * as NodeNet from "node:net";

import { NodeHttpServer } from "@effect/platform-node";
import * as NodeHttpServerRequest from "@effect/platform-node/NodeHttpServerRequest";
import {
  type EnvironmentId,
  type ExecutionEnvironmentDescriptor,
  type PeerLink,
  type ServerSettings as ServerSettingsValue,
} from "@t3tools/contracts";
import {
  createMeshChannel,
  createMeshRecordReader,
  decodeMeshFeatures,
  type MeshChannel,
  meshRecord,
  parseMeshCertificate,
} from "@t3tools/shared/mesh/channel";
import {
  meshIdentityFingerprint,
  type MeshIdentityKeyPair,
  verifyMeshStaticKeyCertificate,
} from "@t3tools/shared/mesh/identity";
import {
  createNkInitiatorWith,
  generateNoiseKeyPair,
  type NoiseTransport,
} from "@t3tools/shared/mesh/noise";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as Duration from "effect/Duration";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Base64Url from "effect/encoding/Base64Url";
import * as Layer from "effect/Layer";
import * as PubSub from "effect/PubSub";
import * as Stream from "effect/Stream";
import * as HttpRouter from "effect/http/HttpRouter";
import * as HttpServerRequest from "effect/http/HttpServerRequest";
import * as HttpServerResponse from "effect/http/HttpServerResponse";

import { deriveAuthClientMetadata, isDirectSameHostRequest } from "../auth/utils.ts";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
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
import * as MeshChannelRoute from "./MeshChannelRoute.ts";
import * as MeshChannels from "./MeshChannels.ts";
import * as MeshHostGuard from "./MeshHostGuard.ts";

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

/**
 * A machine on its own listener. `proof` signs its identity proofs; `channel` is its channel key, or none for a server without the channel, as an older or upstream one.
 */
export const serveMachine = <E = never, R = never>(options: {
  readonly descriptor: ExecutionEnvironmentDescriptor;
  readonly proof: MeshIdentityKeyPair;
  readonly channel: Effect.Effect<MeshChannelKey.MeshChannelKey["Service"]> | undefined;
  readonly settings?: Layer.Layer<ServerSettings.ServerSettingsService>;
  readonly limits?: Partial<typeof MeshChannelRoute.MeshChannelLimits.Service>;
  /** More of its routes, as a machine serving linked threads has. */
  readonly routes?: Layer.Layer<never, E, R>;
}) =>
  Layer.build(Layer.fresh(NodeHttpServer.layerTest)).pipe(
    Effect.flatMap((server) =>
      servePeer(
        options.descriptor,
        Layer.empty,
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
    Layer.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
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

export const entryFor = (
  descriptor: ExecutionEnvironmentDescriptor,
  identity: MeshIdentityKeyPair,
  url: string,
): Effect.Effect<DiscoveredEntry> =>
  DateTime.now.pipe(
    Effect.map((now) => ({
      environmentId: descriptor.environmentId,
      label: descriptor.label,
      fingerprint: meshIdentityFingerprint(identity.publicKey),
      urls: [url],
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

export interface RawChannel {
  /** The HTTP status line when the route answered anything but the upgrade. */
  readonly status: string | undefined;
  readonly channel: MeshChannel | undefined;
  readonly transport: NoiseTransport | undefined;
  /** What the responder offered in its handshake reply. */
  readonly features: number | undefined;
  readonly socket: NodeNet.Socket;
  /** Settles when the connection closes. */
  readonly closed: Promise<void>;
  /** What the responder said on control streams: "drain", or "ticket <ticket>". */
  readonly notices: ReadonlyArray<string>;
  /** Settles once a notice starting with `prefix` has arrived. */
  readonly noticed: (prefix: string) => Promise<void>;
}

/**
 * A hand-written initiator, as anyone on the network could write one: it upgrades, checks the certificate against `identity` and finishes the handshake, or stops after the certificate when `handshake` is false. `headers` are added to the upgrade request.
 */
export const rawChannel = (
  url: string,
  identity: MeshIdentityKeyPair,
  environmentId: EnvironmentId,
  options: {
    readonly handshake?: boolean;
    readonly headers?: string;
    readonly upgrade?: boolean;
  } = {},
) =>
  Effect.flatMap(Clock.currentTimeMillis, (nowMillis) =>
    Effect.promise(
      () =>
        new Promise<RawChannel>((resolve) => {
          const target = new URL(url);
          const socket = NodeNet.connect(Number(target.port), target.hostname);
          const closed = new Promise<void>((settle) => socket.once("close", () => settle()));
          const notices: Array<string> = [];
          const listeners: Array<() => void> = [];
          const noticed = (prefix: string): Promise<void> =>
            notices.some((notice) => notice.startsWith(prefix))
              ? Promise.resolve()
              : new Promise<void>((settle) => listeners.push(settle)).then(() => noticed(prefix));
          const done = (result: Omit<RawChannel, "socket" | "closed" | "notices" | "noticed">) =>
            resolve({ ...result, socket, closed, notices, noticed });
          let head = Buffer.alloc(0);
          let headDone = false;
          const split = createMeshRecordReader();
          let finish:
            | ((second: Uint8Array) => { transport: NoiseTransport; features: number })
            | undefined;
          let channel: MeshChannel | undefined;
          socket.on("error", () => {});
          socket.on("close", () => {
            channel?.close();
            if (!headDone)
              done({
                status: "closed",
                channel: undefined,
                transport: undefined,
                features: undefined,
              });
          });
          socket.on("data", (chunk: Buffer) => {
            let rest: Uint8Array = chunk;
            if (!headDone) {
              head = Buffer.concat([head, chunk]);
              const end = head.indexOf("\r\n\r\n");
              if (end === -1) return;
              headDone = true;
              const status = head.subarray(0, head.indexOf("\r\n")).toString();
              if (!status.includes(" 101 ")) {
                return done({
                  status,
                  channel: undefined,
                  transport: undefined,
                  features: undefined,
                });
              }
              rest = head.subarray(end + 4);
            }
            for (const record of split.push(rest)) {
              if (channel !== undefined) {
                channel.receive(record);
              } else if (finish === undefined) {
                const verified = verifyMeshStaticKeyCertificate(parseMeshCertificate(record), {
                  identityPublicKey: identity.publicKey,
                  environmentId,
                  nowSeconds: Math.floor(nowMillis / 1000),
                });
                if (!verified.ok) throw new Error(verified.reason);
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
                socket.write(meshRecord(nk.writeFirst()));
              } else {
                const handshake = finish(record);
                const transport = handshake.transport;
                channel = createMeshChannel({
                  transport,
                  features: handshake.features,
                  role: "initiator",
                  write: (bytes) => socket.write(bytes),
                  accept: (_streamId, kind, head) => {
                    if (kind === "control") {
                      notices.push(new TextDecoder().decode(head));
                      for (const listener of listeners.splice(0)) listener();
                    }
                    return undefined;
                  },
                  onClose: () => socket.destroy(),
                });
                done({ status: undefined, channel, transport, features: handshake.features });
              }
            }
          });
          const upgrade =
            options.upgrade === false ? "" : "Connection: Upgrade\r\nUpgrade: t3-mesh\r\n";
          socket.write(
            `GET /.well-known/t3/mesh-channel HTTP/1.1\r\nHost: x\r\n${upgrade}${options.headers ?? ""}\r\n`,
          );
        }),
    ),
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
