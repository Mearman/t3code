import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { NodeHttpServer } from "@effect/platform-node";
import * as NodeServices from "@effect/platform-node/NodeServices";
import {
  EnvironmentId,
  type ExecutionEnvironmentDescriptor,
  type ServerDirectEndpoint,
} from "@t3tools/contracts";
import {
  decodeMeshDiscoveryPacket,
  encodeMeshDiscoveryPacket,
} from "@t3tools/shared/mesh/discovery";
import {
  generateMeshIdentityKeyPair,
  meshIdentityFingerprint,
  type MeshIdentityKeyPair,
  signMeshPresence,
  verifyMeshPresence,
} from "@t3tools/shared/mesh/identity";
import { expect, it } from "@effect/vitest";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Base64Url from "effect/encoding/Base64Url";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Ref from "effect/Ref";
import * as TestClock from "effect/testing/TestClock";

import * as ServerSecretStore from "../auth/ServerSecretStore.ts";
import * as ServerConfig from "../config.ts";
import * as DirectEndpoints from "../environment/DirectEndpoints.ts";
import * as PeerLinks from "../peer/PeerLinks.ts";
import { descriptorOf, layerLinkingEnvironment, servePeer } from "../peer/PeerLinks.testkit.ts";
import * as ManagedPolicy from "../policy/ManagedPolicy.ts";
import * as ServerSettings from "../serverSettings.ts";
import {
  type DiscoveredEntry,
  MESH_ANNOUNCE_INTERVAL,
  MESH_DISCOVERED_MAX_ENTRIES,
  MESH_DISCOVERED_TTL,
  readDiscoveredFile,
  trustDiscovered,
} from "./discoveredEnvironments.ts";
import * as MeshDiscovery from "./MeshDiscovery.ts";
import type * as MeshDiscoveryTransport from "./MeshDiscoveryTransport.ts";
import { LAN, makeMemoryBus } from "./MeshDiscoveryTransport.testkit.ts";
import * as MeshIdentity from "./MeshIdentity.ts";

const NOW_MS = Date.UTC(2026, 10, 1);
const ON = { linkedEnvironmentsEnabled: true, meshDiscoveryEnabled: true };

const endpointsOf = (resolve: () => Effect.Effect<ReadonlyArray<ServerDirectEndpoint>>) =>
  Layer.succeed(DirectEndpoints.DirectEndpoints, {
    resolveAvailable: resolve,
    resolve,
  });
const noEndpoints = endpointsOf(() => Effect.succeed([]));

/** An environment that discovers on `transport`, with its own links, secrets and state. */
const discovering = (
  descriptor: ExecutionEnvironmentDescriptor,
  transport: Layer.Layer<MeshDiscoveryTransport.MeshDiscoveryTransport>,
  options: {
    readonly settings?: Parameters<typeof ServerSettings.layerTest>[0];
    readonly endpoints?: Layer.Layer<DirectEndpoints.DirectEndpoints>;
  } = {},
) =>
  MeshDiscovery.layer.pipe(
    Layer.provide(transport),
    Layer.provide(options.endpoints ?? noEndpoints),
    Layer.provide(ManagedPolicy.layerTest()),
    Layer.provideMerge(
      layerLinkingEnvironment(descriptor, undefined, undefined, options.settings ?? ON),
    ),
    Layer.provideMerge(ServerSecretStore.layer),
    Layer.provideMerge(ServerConfig.layerTest(process.cwd(), { prefix: "t3-mesh-discovery-" })),
    Layer.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
    Layer.fresh,
    Layer.build,
    Effect.map((context) => ({
      discovery: Context.get(context, MeshDiscovery.MeshDiscovery),
      identity: Context.get(context, MeshIdentity.MeshIdentity),
      links: Context.get(context, PeerLinks.PeerLinks),
      settings: Context.get(context, ServerSettings.ServerSettingsService),
      stateDir: Context.get(context, ServerConfig.ServerConfig).stateDir,
    })),
  );

const signedPresence = (
  identity: MeshIdentityKeyPair,
  environmentId: string,
  label: string,
  urls: ReadonlyArray<string>,
) => {
  const issuedAt = Math.floor(NOW_MS / 1000);
  return signMeshPresence({
    identityPrivateKey: identity.privateKey,
    environmentId: EnvironmentId.make(environmentId),
    label,
    urls,
    issuedAt,
    notAfter: issuedAt + 90,
  });
};
const presenceOf = (...input: Parameters<typeof signedPresence>) =>
  encodeMeshDiscoveryPacket({ type: "presence", presence: signedPresence(...input) })!;
const query = encodeMeshDiscoveryPacket({ type: "query" })!;

/** The presence statements on the bus that `environmentId` sent, verified. */
const presencesFrom = (bus: Effect.Success<typeof makeMemoryBus>, environmentId: EnvironmentId) =>
  bus.heard.pipe(
    Effect.map((all) =>
      all.flatMap(({ bytes, source }) => {
        const packet = decodeMeshDiscoveryPacket(bytes);
        if (packet?.type !== "presence") return [];
        const verified = verifyMeshPresence(packet.presence, Math.floor(NOW_MS / 1000));
        return verified.ok && verified.environmentId === environmentId
          ? [{ source, urls: verified.urls }]
          : [];
      }),
    ),
  );

/** The descriptor of a machine that names `identity` as its mesh identity. */
const withIdentity = (descriptor: ExecutionEnvironmentDescriptor, identity: MeshIdentityKeyPair) =>
  ({
    ...descriptor,
    capabilities: {
      ...descriptor.capabilities,
      meshIdentityKey: Base64Url.encode(identity.publicKey),
    },
  }) satisfies ExecutionEnvironmentDescriptor;

const laptop = descriptorOf("environment-laptop", "Laptop");
const box = descriptorOf("environment-box", "Box");
const labelsOf = (a: Effect.Success<ReturnType<typeof discovering>>) =>
  a.discovery.discovered.pipe(Effect.map((listed) => listed.map((entry) => entry.label)));

it.effect(
  "lists a machine heard on the network as untrusted, and trusting it pins the proven key",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        yield* TestClock.setTime(NOW_MS);
        const boxIdentity = generateMeshIdentityKeyPair();
        const b = yield* servePeer(
          withIdentity(box, boxIdentity),
          Layer.empty,
          Layer.empty,
          boxIdentity,
        );
        const bus = yield* makeMemoryBus;
        const a = yield* discovering(laptop, bus.layer());

        yield* bus.send(presenceOf(boxIdentity, box.environmentId, "Box", [b.url]));
        const fingerprint = meshIdentityFingerprint(boxIdentity.publicKey);
        expect(yield* a.discovery.discovered).toMatchObject([
          { environmentId: box.environmentId, label: "Box", fingerprint, urls: [b.url] },
        ]);
        // Being heard grants nothing: nothing was sent there and nothing is linked.
        expect(yield* Ref.get(b.bearers)).toEqual([]);
        expect(Option.isNone(yield* a.links.get(box.environmentId))).toBe(true);
        // The CLI reads what the server heard from its state directory.
        expect((yield* readDiscoveredFile(a.stateDir)).map((entry) => entry.fingerprint)).toEqual([
          fingerprint,
        ]);

        const pairing = yield* b.auth.issuePairingCredential();
        const linked = yield* a.discovery.trust({
          environmentId: box.environmentId,
          fingerprint: fingerprint.toLowerCase(),
          pairingCode: pairing.credential,
          access: "auto",
        });
        const key = Base64Url.encode(boxIdentity.publicKey);
        expect(linked).toMatchObject({ environmentId: box.environmentId, meshIdentityKey: key });
        // The approved key is stored with the link, for the encrypted channel to pin.
        expect(Option.getOrUndefined(yield* a.links.get(box.environmentId))?.meshIdentityKey).toBe(
          key,
        );
        expect((yield* b.linkedSessions).length).toBe(1);
        // Trusted now, so it is listed with the links and no longer as discovered.
        expect(yield* a.discovery.discovered).toEqual([]);
      }),
    ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("sends no pairing code to a server that names the announced key but cannot sign", () =>
  Effect.scoped(
    Effect.gen(function* () {
      yield* TestClock.setTime(NOW_MS);
      const boxIdentity = generateMeshIdentityKeyPair();
      // Its descriptor copies the box's public key; it holds a key of its own.
      const copied = yield* servePeer(withIdentity(box, boxIdentity), Layer.empty);
      // Its descriptor names a key of its own, which is not the one announced.
      const own = generateMeshIdentityKeyPair();
      const other = yield* Layer.build(Layer.fresh(NodeHttpServer.layerTest)).pipe(
        Effect.flatMap((server) =>
          servePeer(withIdentity(box, own), Layer.empty, Layer.empty, own).pipe(
            Effect.provideContext(server),
          ),
        ),
      );
      const bus = yield* makeMemoryBus;
      const a = yield* discovering(laptop, bus.layer());
      const fingerprint = meshIdentityFingerprint(boxIdentity.publicKey);
      for (const impostor of [copied, other]) {
        yield* bus.send(presenceOf(boxIdentity, box.environmentId, "Box", [impostor.url]));
        const pairing = yield* impostor.auth.issuePairingCredential();
        const refused = yield* a.discovery
          .trust({
            environmentId: box.environmentId,
            fingerprint,
            pairingCode: pairing.credential,
            access: "auto",
          })
          .pipe(Effect.flip);
        expect(refused.message).toContain("not with the identity you approved");
        expect(yield* Ref.get(impostor.bearers)).toEqual([]);
        expect(yield* impostor.linkedSessions).toEqual([]);
      }
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("trusts only a present entry, at the id and fingerprint it was heard with", () =>
  Effect.gen(function* () {
    yield* TestClock.setTime(NOW_MS);
    const boxIdentity = generateMeshIdentityKeyPair();
    const fingerprint = meshIdentityFingerprint(boxIdentity.publicKey);
    const now = yield* DateTime.now;
    const entry: DiscoveredEntry = {
      environmentId: box.environmentId,
      label: "Box",
      fingerprint,
      urls: ["http://192.168.1.20:3773"],
      firstSeenAt: now,
      lastSeenAt: now,
      identityKey: Base64Url.encode(boxIdentity.publicKey),
    };
    // Every attempt here is refused before anything would be linked.
    const attempt = (
      discovery: { active: boolean; entries: ReadonlyArray<DiscoveredEntry> },
      input: { environmentId: EnvironmentId; fingerprint: string },
    ) =>
      PeerLinks.PeerLinks.pipe(
        Effect.flatMap((links) =>
          trustDiscovered(links, discovery, { ...input, pairingCode: "unused", access: "auto" }),
        ),
        Effect.flip,
        Effect.map((error) => error.reason),
        Effect.provide(Layer.mock(PeerLinks.PeerLinks)({})),
      );
    const present = { active: true, entries: [entry] };
    expect(
      yield* attempt(present, {
        environmentId: EnvironmentId.make("environment-other"),
        fingerprint,
      }),
    ).toBe("unknown_link");
    expect(yield* attempt({ ...present, active: false }, entry)).toBe("disabled");
    const stale = { ...entry, lastSeenAt: DateTime.subtractDuration(now, MESH_DISCOVERED_TTL) };
    expect(yield* attempt({ active: true, entries: [stale] }, entry)).toBe("unknown_link");
  }),
);

it.effect("two machines on one network list each other, and neither lists itself", () =>
  Effect.scoped(
    Effect.gen(function* () {
      yield* TestClock.setTime(NOW_MS);
      const bus = yield* makeMemoryBus;
      const a = yield* discovering(laptop, bus.layer());
      // Past the laptop's own start-up query, so it answers the box's.
      yield* TestClock.adjust(MeshDiscovery.QUERY_ANSWER_SPACING);
      // The box queries on start, the laptop answers, and the box announces itself.
      const b = yield* discovering(box, bus.layer());
      expect(yield* a.discovery.discovered).toMatchObject([
        { environmentId: box.environmentId, fingerprint: b.identity.fingerprint },
      ]);
      expect(yield* b.discovery.discovered).toMatchObject([
        { environmentId: laptop.environmentId, fingerprint: a.identity.fingerprint },
      ]);
    }),
  ),
);

it.effect("lists two identities announced under one id apart, by fingerprint", () =>
  Effect.scoped(
    Effect.gen(function* () {
      yield* TestClock.setTime(NOW_MS);
      const bus = yield* makeMemoryBus;
      const a = yield* discovering(laptop, bus.layer());
      const first = generateMeshIdentityKeyPair();
      const second = generateMeshIdentityKeyPair();
      yield* bus.send(presenceOf(first, box.environmentId, "Box", []));
      yield* bus.send(presenceOf(second, box.environmentId, "Box", []));
      const listed = yield* a.discovery.discovered;
      expect(listed.map((entry) => entry.fingerprint).toSorted()).toEqual(
        [
          meshIdentityFingerprint(first.publicKey),
          meshIdentityFingerprint(second.publicKey),
        ].toSorted(),
      );
    }),
  ),
);

it.effect("answers a burst of queries once, and again once the spacing has passed", () =>
  Effect.scoped(
    Effect.gen(function* () {
      yield* TestClock.setTime(NOW_MS);
      const bus = yield* makeMemoryBus;
      yield* discovering(laptop, bus.layer());
      const before = (yield* presencesFrom(bus, laptop.environmentId)).length;
      yield* TestClock.adjust(MeshDiscovery.QUERY_ANSWER_SPACING);
      yield* bus.send(query);
      yield* bus.send(query);
      yield* bus.send(query);
      expect((yield* presencesFrom(bus, laptop.environmentId)).length).toBe(before + 1);
      yield* TestClock.adjust(MeshDiscovery.QUERY_ANSWER_SPACING);
      yield* bus.send(query);
      expect((yield* presencesFrom(bus, laptop.environmentId)).length).toBe(before + 2);
    }),
  ),
);

it.effect(
  "binds nothing and sends nothing until discovery is opted in, and stops when it is off",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        yield* TestClock.setTime(NOW_MS);
        const bus = yield* makeMemoryBus;
        // Linking alone does not announce this machine.
        const a = yield* discovering(laptop, bus.layer(), {
          settings: { linkedEnvironmentsEnabled: true, meshDiscoveryEnabled: false },
        });
        expect(yield* bus.openCount).toBe(0);
        expect(yield* bus.heard).toEqual([]);

        yield* a.settings.updateSettings({ meshDiscoveryEnabled: true });
        yield* TestClock.adjust(MESH_ANNOUNCE_INTERVAL);
        yield* bus.awaitHeard((all) => all.length > 0);
        expect((yield* presencesFrom(bus, laptop.environmentId)).length).toBeGreaterThan(0);
        yield* bus.send(presenceOf(generateMeshIdentityKeyPair(), "environment-x", "X", []));
        expect(yield* labelsOf(a)).toEqual(["X"]);

        yield* a.settings.updateSettings({ linkedEnvironmentsEnabled: false });
        yield* TestClock.adjust(MESH_ANNOUNCE_INTERVAL);
        yield* bus.awaitOpen(0);
        // Closing forgets what was heard, in the file the CLI reads too.
        expect(yield* readDiscoveredFile(a.stateDir)).toEqual([]);
        yield* a.settings.updateSettings({ linkedEnvironmentsEnabled: true });
        expect(yield* labelsOf(a)).toEqual([]);
      }),
    ).pipe(Effect.provide(NodeServices.layer)),
);

it.effect(
  "ignores what arrives after discovery is turned off and before the transport closes",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        yield* TestClock.setTime(NOW_MS);
        const bus = yield* makeMemoryBus;
        const a = yield* discovering(laptop, bus.layer());
        yield* a.settings.updateSettings({ meshDiscoveryEnabled: false });
        // No interval has passed, so the transport is still open.
        expect(yield* bus.openCount).toBe(1);
        yield* bus.send(
          presenceOf(generateMeshIdentityKeyPair(), "environment-x", "While off", []),
        );
        yield* a.settings.updateSettings({ meshDiscoveryEnabled: true });
        expect(yield* labelsOf(a)).toEqual([]);
      }),
    ),
);

it.effect("announces on each network only the addresses that belong to it", () =>
  Effect.scoped(
    Effect.gen(function* () {
      yield* TestClock.setTime(NOW_MS);
      const bus = yield* makeMemoryBus;
      const tailnet = { address: "100.100.1.2", netmask: "255.192.0.0" };
      yield* discovering(laptop, bus.layer([LAN, tailnet]), {
        endpoints: endpointsOf(() =>
          Effect.succeed([
            { kind: "lan", httpBaseUrl: "http://192.168.1.10:3773/" },
            { kind: "tailnet", httpBaseUrl: "http://100.100.1.2:3773/" },
            { kind: "tailnet", httpBaseUrl: "https://laptop.tail1234.ts.net/" },
          ]),
        ),
      });
      const sent = yield* presencesFrom(bus, laptop.environmentId);
      expect(sent.filter((presence) => presence.source === LAN.address)[0]?.urls).toEqual([
        "http://192.168.1.10:3773/",
      ]);
      expect(sent.filter((presence) => presence.source === tailnet.address)[0]?.urls).toEqual([
        "http://100.100.1.2:3773/",
      ]);
      expect(sent.flatMap((presence) => presence.urls)).not.toContain(
        "https://laptop.tail1234.ts.net/",
      );
    }),
  ),
);

it.effect("keeps announcing on network changes after one announcement fails", () =>
  Effect.scoped(
    Effect.gen(function* () {
      yield* TestClock.setTime(NOW_MS);
      const bus = yield* makeMemoryBus;
      const failNext = yield* Ref.make(false);
      yield* discovering(laptop, bus.layer(), {
        endpoints: endpointsOf(() =>
          Ref.getAndSet(failNext, false).pipe(
            Effect.flatMap((fail) =>
              fail ? Effect.die("endpoints unavailable") : Effect.succeed([]),
            ),
          ),
        ),
      });
      const before = (yield* presencesFrom(bus, laptop.environmentId)).length;
      yield* Ref.set(failNext, true);
      yield* bus.changeNetwork;
      expect((yield* presencesFrom(bus, laptop.environmentId)).length).toBe(before);
      yield* bus.changeNetwork;
      expect((yield* presencesFrom(bus, laptop.environmentId)).length).toBe(before + 1);
    }),
  ),
);

it.effect("keeps at most the cap of entries and writes the file at most once per spacing", () =>
  Effect.scoped(
    Effect.gen(function* () {
      yield* TestClock.setTime(NOW_MS);
      const bus = yield* makeMemoryBus;
      const a = yield* discovering(laptop, bus.layer());
      const flood = MESH_DISCOVERED_MAX_ENTRIES + 10;
      for (let index = 0; index < flood; index++) {
        yield* bus.send(
          presenceOf(generateMeshIdentityKeyPair(), `environment-${index}`, `Flood ${index}`, []),
        );
      }
      expect((yield* a.discovery.discovered).length).toBe(MESH_DISCOVERED_MAX_ENTRIES);
      // The first newcomer was saved at once; the rest wait for the sweep.
      expect((yield* readDiscoveredFile(a.stateDir)).length).toBe(1);
    }),
  ).pipe(Effect.provide(NodeServices.layer)),
);

it.effect("starts when another program holds the port, and binds at the next interval", () =>
  Effect.scoped(
    Effect.gen(function* () {
      yield* TestClock.setTime(NOW_MS);
      const bus = yield* makeMemoryBus;
      yield* bus.failNextOpens(1);
      const a = yield* discovering(laptop, bus.layer());
      expect(yield* bus.openCount).toBe(0);
      expect(yield* a.discovery.discovered).toEqual([]);
      yield* TestClock.adjust(MESH_ANNOUNCE_INTERVAL);
      yield* bus.awaitOpen(1);
    }),
  ),
);

it.effect("drops forged statements and forgets machines no longer heard", () =>
  Effect.scoped(
    Effect.gen(function* () {
      yield* TestClock.setTime(NOW_MS);
      const bus = yield* makeMemoryBus;
      const a = yield* discovering(laptop, bus.layer());
      const forged = signedPresence(generateMeshIdentityKeyPair(), "environment-forged", "F", []);
      const renamed = { ...forged, label: "Renamed" };
      yield* bus.send(encodeMeshDiscoveryPacket({ type: "presence", presence: renamed })!);
      yield* bus.send(
        presenceOf(generateMeshIdentityKeyPair(), "environment-honest", "Honest", []),
      );
      expect(yield* labelsOf(a)).toEqual(["Honest"]);
      yield* TestClock.adjust(Duration.sum(MESH_DISCOVERED_TTL, Duration.seconds(1)));
      expect(yield* labelsOf(a)).toEqual([]);
    }),
  ),
);
