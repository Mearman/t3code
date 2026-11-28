// @effect-diagnostics nodeBuiltinImport:off - A compromised relay is modelled at its sockets.
import * as NodeHttp from "node:http";
import * as NodeNet from "node:net";
import * as NodeStream from "node:stream";

import { NodeHttpServer } from "@effect/platform-node";
import {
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
import { expect, it } from "@effect/vitest";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Base64Url from "effect/encoding/Base64Url";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Ref from "effect/Ref";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientRequest from "effect/http/HttpClientRequest";

import * as ServerConfig from "../config.ts";
import * as PeerLinks from "../peer/PeerLinks.ts";
import { descriptorOf, layerLinkingEnvironment, servePeer } from "../peer/PeerLinks.testkit.ts";
import { type DiscoveredEntry, trustDiscovered } from "./discoveredEnvironments.ts";
import * as MeshChannelKey from "./MeshChannelKey.ts";
import * as MeshChannelRoute from "./MeshChannelRoute.ts";
import * as MeshChannels from "./MeshChannels.ts";
import * as MeshIdentity from "./MeshIdentity.ts";
import * as MeshRelay from "./MeshRelay.ts";
import * as MeshRelayRoute from "./MeshRelayRoute.ts";

// Nothing listens on port 1, so an address there is a machine on a network this one is not on.
const NO_ROUTE = "http://127.0.0.1:1";

type RelayClient = MeshRelay.MeshRelay["Service"];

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
 */
const machine = (
  name: string,
  options: {
    readonly relayEnabled?: boolean;
    readonly limits?: MeshRelayLimits;
    readonly privateNetworkOnly?: boolean;
    readonly relayClient?: (real: RelayClient) => RelayClient;
  } = {},
) =>
  Effect.gen(function* () {
    const identity = generateMeshIdentityKeyPair();
    const fingerprint = meshIdentityFingerprint(identity.publicKey);
    const descriptor = withIdentity(descriptorOf(`environment-${name}`, name), identity);
    const heard: Array<DiscoveredEntry> = [];
    const services = yield* Layer.build(
      Layer.fresh(MeshRelay.layer.pipe(Layer.provideMerge(layerLinkingEnvironment(descriptor)))),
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
    const routes = Layer.mergeAll(
      MeshChannelRoute.layer,
      MeshRelayRoute.layerWith(options.limits ?? MESH_RELAY_DEFAULT_LIMITS).pipe(
        Layer.provide(config),
      ),
    ).pipe(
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
    const server = yield* Layer.build(Layer.fresh(NodeHttpServer.layerTest));
    const served = yield* servePeer(descriptor, Layer.empty, routes, identity).pipe(
      Effect.provideContext(server),
    );
    if (options.relayEnabled === true) {
      yield* served.settings.updateSettings({ meshRelayEnabled: true });
    }
    return { identity, fingerprint, descriptor, heard, context, links, relay, served };
  });

type Machine = Effect.Success<ReturnType<typeof machine>>;

const entryAt = (to: Machine, url: string): Effect.Effect<DiscoveredEntry> =>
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
const trust = (from: Machine, to: Machine, url = to.served.url) =>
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
const ask = (from: Machine, via: Machine, target: Machine, hops = 0) =>
  from.relay
    .openStream({ via: via.fingerprint, target: target.fingerprint, hops })
    .pipe(Effect.provide(from.context));

const refusal = (from: Machine, via: Machine, target: Machine, hops = 0) =>
  ask(from, via, target, hops).pipe(
    Effect.flip,
    Effect.map((error) => error.refusal),
  );

const linkedLabels = (to: Machine) =>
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
const relayingThrough =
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
const flipTagOfRecord = (index: number) => {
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

/** An address that forwards to `url` and counts the connections made to it. */
const countingTo = (url: string) =>
  Effect.acquireRelease(
    Effect.promise(
      () =>
        new Promise<{
          readonly url: string;
          readonly connections: () => number;
          readonly server: NodeNet.Server;
        }>((resolve) => {
          const target = new URL(url);
          let connections = 0;
          const server = NodeNet.createServer((client) => {
            connections += 1;
            const upstream = NodeNet.connect(Number(target.port), target.hostname);
            client.pipe(upstream);
            upstream.pipe(client);
            for (const socket of [client, upstream]) socket.on("error", () => {});
          });
          server.listen(0, "127.0.0.1", () => {
            const address = server.address();
            const port = typeof address === "object" && address !== null ? address.port : 0;
            resolve({ url: `http://127.0.0.1:${port}`, connections: () => connections, server });
          });
        }),
    ),
    (counting) => Effect.sync(() => counting.server.close()),
  );

const text = (chunks: ReadonlyArray<Uint8Array>) => Buffer.concat(chunks).toString("latin1");

/** A request to `url`'s relay route, sent as anything on the network could send it. */
const rawRelayRequest = (url: string, target: string, authorization: string | undefined) =>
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

it.live("a machine with no route to another reaches it through a machine both trust", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const c = yield* machine("c");
      const b = yield* machine("b", { relayEnabled: true });
      const a = yield* machine("a");
      yield* trust(b, c);
      yield* trust(a, b);
      // A has heard C, but only at an address it cannot reach: the pairing goes through B.
      const { linked } = yield* trust(a, c, NO_ROUTE);
      expect(linked).toMatchObject({
        environmentId: c.descriptor.environmentId,
        urls: [meshOriginFor(c.fingerprint)],
        meshIdentityKey: Base64Url.encode(c.identity.publicKey),
      });
      expect(yield* linkedLabels(c)).toBe(2);

      const resolved = yield* a.links
        .resolve(c.descriptor.environmentId)
        .pipe(Effect.provide(a.context));
      const client = yield* HttpClient.HttpClient.pipe(Effect.provide(a.context));
      yield* client
        .execute(
          HttpClientRequest.get(`${resolved.url}/.well-known/t3/environment`).pipe(
            HttpClientRequest.bearerToken(resolved.token),
          ),
        )
        .pipe(Effect.provide(a.context));
      expect(yield* Ref.get(c.served.bearers)).toContain(`Bearer ${resolved.token}`);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.live("a relay sees no pairing code, token or request, only ciphertext", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const seen: Array<Uint8Array> = [];
      const c = yield* machine("c");
      const b = yield* machine("b", { relayEnabled: true, relayClient: relayingThrough(seen) });
      const a = yield* machine("a");
      yield* trust(b, c);
      yield* trust(a, b);
      const { code } = yield* trust(a, c, NO_ROUTE);
      const resolved = yield* a.links
        .resolve(c.descriptor.environmentId)
        .pipe(Effect.provide(a.context));
      const wire = text(seen);
      expect(wire.length).toBeGreaterThan(0);
      for (const secret of [code, resolved.token, "Bearer", "/.well-known/t3", "/oauth"]) {
        expect(wire).not.toContain(secret);
      }
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.live("a relay that alters one byte ends the channel before the target acts on it", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const seen: Array<Uint8Array> = [];
      const c = yield* machine("c");
      // Record 0 is the first handshake message; record 1 is the first one sealed end to end.
      const b = yield* machine("b", {
        relayEnabled: true,
        relayClient: relayingThrough(seen, () => flipTagOfRecord(1)),
      });
      const a = yield* machine("a");
      yield* trust(b, c);
      yield* trust(a, b);
      const refused = yield* trust(a, c, NO_ROUTE).pipe(Effect.flip);
      expect(refused).toMatchObject({ _tag: "PeerLinkError" });
      expect(yield* linkedLabels(c)).toBe(1);
      expect(Option.isNone(yield* a.links.get(c.descriptor.environmentId))).toBe(true);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.live("a relay that answers as the target itself cannot pass for it", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const received: Array<Uint8Array> = [];
      const c = yield* machine("c");
      // It holds a static key certified by an identity of its own, naming C's environment.
      const impostorKey = yield* MeshChannelKey.makeCertified(
        generateMeshIdentityKeyPair(),
        c.descriptor.environmentId,
      );
      const certificate = yield* impostorKey.certificateRecord;
      const b = yield* machine("b", {
        relayEnabled: true,
        relayClient: (real) => ({
          ...real,
          openStream: () =>
            Effect.sync(() => {
              const [near, far] = NodeStream.duplexPair();
              far.on("data", (chunk: Uint8Array) => received.push(chunk));
              far.write(certificate);
              return { socket: near, head: new Uint8Array(0) };
            }),
        }),
      });
      const a = yield* machine("a");
      yield* trust(b, c);
      yield* trust(a, b);
      const refused = yield* trust(a, c, NO_ROUTE).pipe(Effect.flip);
      expect(refused.message).toContain("did not prove the identity you approved");
      expect(received).toEqual([]);
      expect(yield* linkedLabels(c)).toBe(1);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.live("a relay goes only to identities it pinned, never to one it has only heard", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const c = yield* machine("c");
      const d = yield* machine("d");
      const b = yield* machine("b", { relayEnabled: true });
      const a = yield* machine("a");
      // B pinned D, and has only heard C at a working address.
      yield* trust(b, d);
      const toC = yield* countingTo(c.served.url);
      b.heard.push(yield* entryAt(c, toC.url));
      yield* trust(a, b);
      expect(yield* refusal(a, b, c)).toBe("unknown_target");
      expect(toC.connections()).toBe(0);
      expect(yield* linkedLabels(c)).toBe(0);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.live("a relay refuses a request past the hop limit, and one from inside a relayed channel", () =>
  Effect.scoped(
    Effect.gen(function* () {
      // C relays too, so only the nesting check stops a second relay inside the first.
      const c = yield* machine("c", { relayEnabled: true });
      const b = yield* machine("b", { relayEnabled: true });
      const a = yield* machine("a");
      yield* trust(b, c);
      yield* trust(a, b);
      yield* trust(c, b);
      expect(yield* refusal(a, b, c, 1)).toBe("hop_limit");
      // A's channel to C is relayed, so asking C to relay again from inside it is refused.
      yield* trust(a, c, NO_ROUTE);
      expect(yield* refusal(a, c, b)).toBe("nested");
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.live("a relay holds each source to its channels and bytes", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const c = yield* machine("c");
      const b = yield* machine("b", {
        relayEnabled: true,
        limits: { ...MESH_RELAY_DEFAULT_LIMITS, maxChannelsPerSource: 1 },
      });
      const a = yield* machine("a");
      yield* trust(b, c);
      yield* trust(a, b);
      const held = yield* ask(a, b, c);
      expect(yield* refusal(a, b, c)).toBe("limit");
      held.socket.destroy();

      const thrifty = yield* machine("thrifty", {
        relayEnabled: true,
        limits: {
          ...MESH_RELAY_DEFAULT_LIMITS,
          burstBytesPerSource: 2048,
          bytesPerSecondPerSource: 0,
        },
      });
      yield* trust(thrifty, c);
      yield* trust(a, thrifty);
      // With B unlinked, only the thrifty relay can carry the pairing, and it runs out first.
      yield* a.links.unlink(b.descriptor.environmentId).pipe(Effect.provide(a.context));
      yield* trust(a, c, NO_ROUTE).pipe(Effect.flip);
      expect(yield* refusal(a, thrifty, c)).toBe("limit");
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.live("a machine relays nothing until its owner turns relaying on", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const c = yield* machine("c");
      const b = yield* machine("b");
      const a = yield* machine("a");
      expect((yield* b.served.settings.getSettings).meshRelayEnabled).toBe(false);
      yield* trust(b, c);
      yield* trust(a, b);
      expect(yield* refusal(a, b, c)).toBe("relay_off");
      yield* trust(a, c, NO_ROUTE).pipe(Effect.flip);
      expect(yield* linkedLabels(c)).toBe(1);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.live("a relay serves only a linked machine's own session", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const c = yield* machine("c");
      const b = yield* machine("b", { relayEnabled: true });
      yield* trust(b, c);
      const target = c.fingerprint.replaceAll("-", "").toLowerCase();
      expect(yield* rawRelayRequest(b.served.url, target, undefined)).toEqual({
        status: 401,
        refused: "not_linked",
      });
      // An MCP client of B's own, such as an agent tool, is not a linked machine.
      const tool = yield* b.served.auth.issueMcpClientSession({
        label: "a tool",
        access: "auto",
        peerLink: false,
        client: { label: "a tool", deviceType: "bot" },
      });
      expect(yield* rawRelayRequest(b.served.url, target, `Bearer ${tool.token}`)).toEqual({
        status: 401,
        refused: "not_linked",
      });
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.live("a private-network machine takes relayed channels only once its owner allows them", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const c = yield* machine("c", { privateNetworkOnly: true });
      const b = yield* machine("b", { relayEnabled: true });
      const a = yield* machine("a");
      yield* trust(b, c);
      yield* trust(a, b);
      expect(yield* refusal(b, c, c, 1)).toBe("private_network_only");
      yield* trust(a, c, NO_ROUTE).pipe(Effect.flip);
      yield* c.served.settings.updateSettings({ meshRelayEnabled: true });
      yield* trust(a, c, NO_ROUTE);
      expect(yield* linkedLabels(c)).toBe(2);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);
