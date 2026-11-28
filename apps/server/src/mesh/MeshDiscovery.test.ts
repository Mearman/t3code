import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { NodeHttpServer } from "@effect/platform-node";
import * as NodeServices from "@effect/platform-node/NodeServices";
import {
  EnvironmentId,
  type ExecutionEnvironmentDescriptor,
  type PeerLinkCreateInput,
  type ServerDirectEndpoint,
} from "@t3tools/contracts";
import {
  decodeMeshDiscoveryPacket,
  encodeMeshDiscoveryPacket,
} from "@t3tools/shared/mesh/discovery";
import {
  meshIdentityFingerprint,
  type MeshIdentityKeyPair,
  signMeshPresence,
  verifyMeshPresence,
} from "@t3tools/shared/mesh/identity";
import { generateMeshIdentityKeyPair } from "@t3tools/shared/mesh/keys.testkit";
import { meshOriginFor } from "@t3tools/shared/mesh/origin";
import { expect, it } from "@effect/vitest";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Clock from "effect/Clock";
import * as Effect from "effect/Effect";
import * as Base64Url from "effect/encoding/Base64Url";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Ref from "effect/Ref";
import * as SqlClient from "effect/sql/SqlClient";
import * as Stream from "effect/Stream";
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
  MESH_DISCOVERED_MAX_PER_SOURCE,
  MESH_DISCOVERED_SAVE_SPACING,
  MESH_DISCOVERED_TTL,
  readDiscoveredFile,
  trustDiscovered,
} from "./discoveredEnvironments.ts";
import * as MeshChannels from "./MeshChannels.ts";
import * as MeshDiscovery from "./MeshDiscovery.ts";
import type * as MeshDiscoveryTransport from "./MeshDiscoveryTransport.ts";
import { LAN, LINK6, makeMemoryBus } from "./MeshDiscoveryTransport.testkit.ts";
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
    /** Channels in place of the linking environment's own. */
    readonly channels?: Layer.Layer<MeshChannels.MeshChannels>;
  } = {},
) =>
  MeshDiscovery.layer.pipe(
    Layer.provide(transport),
    Layer.provide(options.channels ?? Layer.empty),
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
      sql: Context.get(context, SqlClient.SqlClient),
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

it.effect("lists a machine heard on the network as untrusted", () =>
  Effect.scoped(
    Effect.gen(function* () {
      yield* TestClock.setTime(NOW_MS);
      const boxIdentity = generateMeshIdentityKeyPair();
      const bus = yield* makeMemoryBus;
      const a = yield* discovering(laptop, bus.layer());
      // What a real announcer sends: a plain-http IPv4 address on the shared subnet.
      const announced = "http://192.168.1.20:3773/";
      yield* bus.send(
        presenceOf(boxIdentity, box.environmentId, "Box", [announced]),
        "192.168.1.20",
      );
      const fingerprint = meshIdentityFingerprint(boxIdentity.publicKey);
      expect(yield* a.discovery.discovered).toMatchObject([
        { environmentId: box.environmentId, label: "Box", fingerprint, urls: [announced] },
      ]);
      // The CLI reads what the server heard from its state directory.
      expect((yield* readDiscoveredFile(a.stateDir)).map((entry) => entry.fingerprint)).toEqual([
        fingerprint,
      ]);
      expect(Option.isNone(yield* a.links.get(box.environmentId))).toBe(true);
    }),
  ).pipe(Effect.provide(NodeServices.layer)),
);

/** Links `a` to `peer` at an approved fingerprint, as trust does inside the channel. */
const linkAtIdentity = (
  a: Effect.Success<ReturnType<typeof discovering>>,
  peer: Effect.Success<ReturnType<typeof servePeer>>,
  fingerprint: string,
) =>
  peer.auth.issuePairingCredential().pipe(
    Effect.flatMap((pairing) =>
      a.links.link({
        url: peer.url,
        pairingCode: pairing.credential,
        access: "auto",
        expectedEnvironmentId: box.environmentId,
        expectedLabel: "Box",
        expectedFingerprint: fingerprint,
      }),
    ),
  );

it.effect("links at an approved identity only once the server proves it, and pins the key", () =>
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
      const fingerprint = meshIdentityFingerprint(boxIdentity.publicKey);
      const linked = yield* linkAtIdentity(a, b, fingerprint.toLowerCase());
      const key = Base64Url.encode(boxIdentity.publicKey);
      expect(linked).toMatchObject({ environmentId: box.environmentId, meshIdentityKey: key });
      expect(Option.getOrUndefined(yield* a.links.get(box.environmentId))?.meshIdentityKey).toBe(
        key,
      );
      expect((yield* b.linkedSessions).length).toBe(1);
      // A renewal at the link's own address proves nothing new and keeps the approved key.
      const renewal = yield* b.auth.issuePairingCredential();
      yield* a.links.link({ url: b.url, pairingCode: renewal.credential, access: "auto" });
      expect(Option.getOrUndefined(yield* a.links.get(box.environmentId))?.meshIdentityKey).toBe(
        key,
      );
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect(
  "a linked machine heard at a new address keeps it on its link, for when it is unheard",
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
        yield* linkAtIdentity(a, b, meshIdentityFingerprint(boxIdentity.publicKey));
        const stored = a.sql<{ mesh_urls_json: string }>`
        SELECT mesh_urls_json FROM fork_peer_link_mesh_identity
        WHERE environment_id = ${box.environmentId}
      `.pipe(Effect.map((rows) => rows.map((row) => JSON.parse(row.mesh_urls_json))));
        expect(yield* stored).toEqual([[]]);
        yield* bus.send(
          presenceOf(boxIdentity, box.environmentId, "Box", ["http://192.168.1.20:3773/"]),
          "192.168.1.20",
        );
        expect(yield* stored).toEqual([["http://192.168.1.20:3773/"]]);
        // Another key heard under the same id is not the machine the link approved.
        yield* bus.send(
          presenceOf(generateMeshIdentityKeyPair(), box.environmentId, "Box", [
            "http://192.168.1.66:3773/",
          ]),
          "192.168.1.66",
        );
        expect(yield* stored).toEqual([["http://192.168.1.20:3773/"]]);
      }),
    ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("refuses a machine that proves another identity than the one its link approved", () =>
  Effect.scoped(
    Effect.gen(function* () {
      yield* TestClock.setTime(NOW_MS);
      const first = generateMeshIdentityKeyPair();
      const b = yield* servePeer(withIdentity(box, first), Layer.empty, Layer.empty, first);
      const second = generateMeshIdentityKeyPair();
      const reinstalled = yield* Layer.build(Layer.fresh(NodeHttpServer.layerTest)).pipe(
        Effect.flatMap((server) =>
          servePeer(withIdentity(box, second), Layer.empty, Layer.empty, second).pipe(
            Effect.provideContext(server),
          ),
        ),
      );
      const bus = yield* makeMemoryBus;
      const a = yield* discovering(laptop, bus.layer());
      yield* linkAtIdentity(a, b, meshIdentityFingerprint(first.publicKey));
      const changed = yield* linkAtIdentity(
        a,
        reinstalled,
        meshIdentityFingerprint(second.publicKey),
      ).pipe(Effect.flip);
      expect(changed).toMatchObject({ _tag: "PeerLinkError", reason: "identity_changed" });
      expect(changed.message).toContain(meshIdentityFingerprint(first.publicKey));
      expect(changed.message).toContain(meshIdentityFingerprint(second.publicKey));
      expect(yield* reinstalled.linkedSessions).toEqual([]);
      expect(Option.getOrUndefined(yield* a.links.get(box.environmentId))?.meshIdentityKey).toBe(
        Base64Url.encode(first.publicKey),
      );
      // Forgetting the link is how the new identity is accepted.
      yield* a.links.unlink(box.environmentId);
      yield* linkAtIdentity(a, reinstalled, meshIdentityFingerprint(second.publicKey));
      expect(Option.getOrUndefined(yield* a.links.get(box.environmentId))?.meshIdentityKey).toBe(
        Base64Url.encode(second.publicKey),
      );
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("sends no pairing code to a server that names the approved key but cannot sign", () =>
  Effect.scoped(
    Effect.gen(function* () {
      yield* TestClock.setTime(NOW_MS);
      const boxIdentity = generateMeshIdentityKeyPair();
      // Its descriptor copies the box's public key; it holds a key of its own.
      const copied = yield* servePeer(withIdentity(box, boxIdentity), Layer.empty);
      // Its descriptor names a key of its own, which is not the one approved.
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
        const refused = yield* linkAtIdentity(a, impostor, fingerprint).pipe(Effect.flip);
        expect(refused.message).toContain("not with the identity you approved");
        expect(yield* Ref.get(impostor.bearers)).toEqual([]);
        expect(yield* impostor.linkedSessions).toEqual([]);
      }
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect(
  "trusts only a present entry, and links it only through the channel to its identity",
  () =>
    Effect.gen(function* () {
      yield* TestClock.setTime(NOW_MS);
      const boxIdentity = generateMeshIdentityKeyPair();
      const fingerprint = meshIdentityFingerprint(boxIdentity.publicKey);
      const now = yield* DateTime.now;
      const entry: DiscoveredEntry = {
        environmentId: box.environmentId,
        label: "Box",
        fingerprint,
        urls: ["http://192.168.1.20:3773/"],
        firstSeenAt: now,
        lastSeenAt: now,
        identityKey: Base64Url.encode(boxIdentity.publicKey),
        source: "192.168.1.20",
      };
      const calls = yield* Ref.make<ReadonlyArray<string>>([]);
      const record = (call: string) => Ref.update(calls, (seen) => [...seen, call]);
      const channels = {
        setRoutes: () => Effect.void,
        remember: () => Effect.void,
        forget: () => Effect.void,
        addressesOf: () => Effect.succeed([]),
        fetchVia: (base: typeof globalThis.fetch) => base,
        routeFailures: Stream.empty,
        open: (opened: string) => record(`open ${opened}`),
      };
      const links = yield* PeerLinks.PeerLinks.pipe(
        Effect.provide(
          Layer.mock(PeerLinks.PeerLinks)({
            link: (input: PeerLinkCreateInput) =>
              record(`link ${input.url} ${input.expectedFingerprint ?? "none"}`).pipe(
                Effect.andThen(Effect.die("linked")),
              ),
          }),
        ),
      );
      const attempt = (
        discovery: { active: boolean; entries: ReadonlyArray<DiscoveredEntry> },
        input: { environmentId: EnvironmentId; fingerprint: string },
      ) =>
        trustDiscovered(
          discovery,
          { ...input, pairingCode: "code", access: "auto" },
          { links, channels },
        ).pipe(
          Effect.flip,
          Effect.map((error) => error.reason),
        );
      const present = { active: true, entries: [entry] };
      expect(
        yield* attempt(present, {
          environmentId: EnvironmentId.make("environment-other"),
          fingerprint,
        }),
      ).toBe("unknown_link");
      expect(
        yield* attempt(present, {
          environmentId: box.environmentId,
          fingerprint: meshIdentityFingerprint(generateMeshIdentityKeyPair().publicKey),
        }),
      ).toBe("unknown_link");
      expect(yield* attempt({ ...present, active: false }, entry)).toBe("disabled");
      const stale = { ...entry, lastSeenAt: DateTime.subtractDuration(now, MESH_DISCOVERED_TTL) };
      expect(yield* attempt({ active: true, entries: [stale] }, entry)).toBe("unknown_link");
      expect(yield* Ref.get(calls)).toEqual([]);
      // A present entry opens the channel first, then links at the origin naming its identity.
      yield* trustDiscovered(
        present,
        { ...entry, pairingCode: "code", access: "auto" },
        {
          links,
          channels,
        },
      ).pipe(Effect.exit);
      expect(yield* Ref.get(calls)).toEqual([
        `open ${fingerprint}`,
        `link ${meshOriginFor(fingerprint)} ${fingerprint}`,
      ]);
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

it.effect(
  "announces on an interface only an address it holds, never one in a prefix it was given",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        yield* TestClock.setTime(NOW_MS);
        const bus = yield* makeMemoryBus;
        // A router advertisement gave en0 an address in the tailnet's range, and a rogue DHCP
        // netmask widened the LAN to a /16.
        const tailnetRange = { ...LINK6, held: ["fd7a:115c:a1e0::99"] };
        const wideLan = { address: "192.168.1.10", netmask: "255.255.0.0" };
        yield* discovering(laptop, bus.layer([wideLan, tailnetRange]), {
          endpoints: endpointsOf(() =>
            Effect.succeed([
              { kind: "tailnet", httpBaseUrl: "http://[fd7a:115c:a1e0::5]:3773/" },
              { kind: "lan", httpBaseUrl: "http://192.168.2.5:3773/" },
              { kind: "lan", httpBaseUrl: "http://192.168.1.10:3773/" },
            ]),
          ),
        });
        const sent = yield* presencesFrom(bus, laptop.environmentId);
        expect(sent.find((presence) => presence.source === LINK6.address)?.urls).toEqual([]);
        expect(sent.find((presence) => presence.source === wideLan.address)?.urls).toEqual([
          "http://192.168.1.10:3773/",
        ]);
      }),
    ),
);

it.effect("announces on an IPv6 interface only the addresses it holds", () =>
  Effect.scoped(
    Effect.gen(function* () {
      yield* TestClock.setTime(NOW_MS);
      const bus = yield* makeMemoryBus;
      yield* discovering(laptop, bus.layer([LAN, LINK6]), {
        endpoints: endpointsOf(() =>
          Effect.succeed([
            { kind: "lan", httpBaseUrl: "http://192.168.1.10:3773/" },
            { kind: "lan", httpBaseUrl: "http://[fd00:1::10]:3773/" },
            // A prefix the interface is not on.
            { kind: "lan", httpBaseUrl: "http://[fd00:2::10]:3773/" },
          ]),
        ),
      });
      const sent = yield* presencesFrom(bus, laptop.environmentId);
      expect(sent.find((presence) => presence.source === LAN.address)?.urls).toEqual([
        "http://192.168.1.10:3773/",
      ]);
      expect(sent.find((presence) => presence.source === LINK6.address)?.urls).toEqual([
        "http://[fd00:1::10]:3773/",
      ]);
    }),
  ),
);

it.effect("announces each IPv6 address only on the interface that holds it", () =>
  Effect.scoped(
    Effect.gen(function* () {
      yield* TestClock.setTime(NOW_MS);
      const bus = yield* makeMemoryBus;
      const second = { ...LINK6, address: "fe80::20", zone: "en1", held: ["fd00:2::7"] };
      yield* discovering(laptop, bus.layer([LINK6, second]), {
        endpoints: endpointsOf(() =>
          Effect.succeed([
            { kind: "lan", httpBaseUrl: "http://[fd00:1::10]:3773/" },
            { kind: "lan", httpBaseUrl: "http://[fd00:2::7]:3773/" },
          ]),
        ),
      });
      const sent = yield* presencesFrom(bus, laptop.environmentId);
      expect(sent.find((presence) => presence.source === LINK6.address)?.urls).toEqual([
        "http://[fd00:1::10]:3773/",
      ]);
      expect(sent.find((presence) => presence.source === second.address)?.urls).toEqual([
        "http://[fd00:2::7]:3773/",
      ]);
    }),
  ),
);

it.effect("lists a machine heard over IPv6 and holds its source to the per-source cap", () =>
  Effect.scoped(
    Effect.gen(function* () {
      yield* TestClock.setTime(NOW_MS);
      const bus = yield* makeMemoryBus;
      const a = yield* discovering(laptop, bus.layer([LAN, LINK6]));
      const source = "fe80::66%en0";
      for (let index = 0; index < MESH_DISCOVERED_MAX_PER_SOURCE + 3; index++) {
        yield* bus.send(
          presenceOf(generateMeshIdentityKeyPair(), `environment-${index}`, `Six ${index}`, []),
          source,
        );
      }
      expect(yield* labelsOf(a)).toHaveLength(MESH_DISCOVERED_MAX_PER_SOURCE);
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

it.effect("measures routes again when the interfaces change, with no step from anyone", () =>
  Effect.scoped(
    Effect.gen(function* () {
      yield* TestClock.setTime(NOW_MS);
      const bus = yield* makeMemoryBus;
      const remeasured = yield* Ref.make(0);
      yield* discovering(laptop, bus.layer(), {
        channels: Layer.succeed(
          MeshChannels.MeshChannels,
          MeshChannels.MeshChannels.of({
            setRoutes: () => Effect.void,
            remember: () => Effect.void,
            forget: () => Effect.void,
            addressesOf: () => Effect.succeed([]),
            fetchVia: (base) => base,
            routeFailures: Stream.empty,
            open: () => Effect.void,
            probe: Effect.void,
            networkChanged: Ref.update(remeasured, (count) => count + 1),
          }),
        ),
      });
      yield* bus.changeNetwork;
      expect(yield* Ref.get(remeasured)).toBe(1);
    }),
  ),
);

it.effect(
  "a flood of fresh keys from one source neither displaces a genuine entry nor fills the list",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        yield* TestClock.setTime(NOW_MS);
        const bus = yield* makeMemoryBus;
        const a = yield* discovering(laptop, bus.layer());
        yield* bus.send(
          presenceOf(generateMeshIdentityKeyPair(), "environment-box", "Box", []),
          "192.168.1.20",
        );
        for (let index = 0; index < MESH_DISCOVERED_MAX_ENTRIES; index++) {
          yield* bus.send(
            presenceOf(generateMeshIdentityKeyPair(), `environment-${index}`, `Flood ${index}`, []),
            "192.168.1.66",
          );
        }
        const labels = yield* labelsOf(a);
        expect(labels).toContain("Box");
        expect(labels.filter((label) => label.startsWith("Flood"))).toHaveLength(
          MESH_DISCOVERED_MAX_PER_SOURCE,
        );
        // Another genuine machine still finds room.
        yield* bus.send(
          presenceOf(generateMeshIdentityKeyPair(), "environment-nas", "NAS", []),
          "192.168.1.30",
        );
        expect(yield* labelsOf(a)).toContain("NAS");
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

// Taken back by less than the presence skew allows, so statements issued at NOW_MS still verify.
const WALL_STEP_BACK_MS = 30_000;

it.effect("answers a query once the spacing has passed, even after the wall clock went back", () =>
  Effect.scoped(
    Effect.gen(function* () {
      yield* TestClock.setTime(NOW_MS);
      const bus = yield* makeMemoryBus;
      yield* discovering(laptop, bus.layer());
      const before = (yield* presencesFrom(bus, laptop.environmentId)).length;
      yield* TestClock.adjust(MeshDiscovery.QUERY_ANSWER_SPACING);
      yield* bus.send(query);
      expect((yield* presencesFrom(bus, laptop.environmentId)).length).toBe(before + 1);
      // The wall clock goes back; the spacing still passes in the time that really goes by.
      yield* TestClock.setTime(NOW_MS - WALL_STEP_BACK_MS);
      yield* TestClock.adjust(MeshDiscovery.QUERY_ANSWER_SPACING);
      yield* bus.send(query);
      expect((yield* presencesFrom(bus, laptop.environmentId)).length).toBe(before + 2);
    }),
  ),
);

it.effect(
  "saves a newcomer at once after the save spacing, even after the wall clock went back",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        yield* TestClock.setTime(NOW_MS);
        const bus = yield* makeMemoryBus;
        const a = yield* discovering(laptop, bus.layer());
        yield* bus.send(
          presenceOf(generateMeshIdentityKeyPair(), "environment-box", "Box", []),
          "192.168.1.20",
        );
        expect((yield* readDiscoveredFile(a.stateDir)).length).toBe(1);
        yield* TestClock.setTime(NOW_MS - WALL_STEP_BACK_MS);
        yield* TestClock.adjust(MESH_DISCOVERED_SAVE_SPACING);
        yield* bus.send(
          presenceOf(generateMeshIdentityKeyPair(), "environment-nas", "NAS", []),
          "192.168.1.30",
        );
        expect((yield* readDiscoveredFile(a.stateDir)).length).toBe(2);
      }),
    ).pipe(Effect.provide(NodeServices.layer)),
);

it.effect("answers its first query however little monotonic time has passed", () =>
  Effect.scoped(
    Effect.gen(function* () {
      yield* TestClock.setTime(NOW_MS);
      // Starting sends a query the bus delivers back, so a start is answered once and announced.
      const started = Effect.gen(function* () {
        const bus = yield* makeMemoryBus;
        yield* discovering(laptop, bus.layer());
        return (yield* presencesFrom(bus, laptop.environmentId)).length;
      });
      const usual = yield* started;
      // A machine just booted: its monotonic time is near zero, whatever the wall clock reads.
      const base = yield* Clock.Clock;
      const justBooted: Clock.Clock = {
        ...base,
        monotonicTimeNanos: Effect.succeed(BigInt(0)),
        monotonicTimeNanosUnsafe: () => BigInt(0),
      };
      expect(yield* started.pipe(Effect.provideService(Clock.Clock, justBooted))).toBe(usual);
    }),
  ),
);
