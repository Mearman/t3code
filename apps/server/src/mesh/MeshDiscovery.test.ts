import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { NodeHttpServer } from "@effect/platform-node";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { EnvironmentId, type ExecutionEnvironmentDescriptor } from "@t3tools/contracts";
import { encodeMeshDiscoveryPacket } from "@t3tools/shared/mesh/discovery";
import {
  generateMeshIdentityKeyPair,
  meshIdentityFingerprint,
  type MeshIdentityKeyPair,
  signMeshPresence,
} from "@t3tools/shared/mesh/identity";
import { expect, it } from "@effect/vitest";
import * as Context from "effect/Context";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Base64Url from "effect/encoding/Base64Url";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Ref from "effect/Ref";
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
  MESH_ANNOUNCE_INTERVAL,
  MESH_DISCOVERED_TTL,
  readDiscoveredFile,
} from "./discoveredEnvironments.ts";
import * as MeshDiscovery from "./MeshDiscovery.ts";
import * as MeshDiscoveryTransport from "./MeshDiscoveryTransport.ts";
import * as MeshIdentity from "./MeshIdentity.ts";

const NOW_MS = Date.UTC(2026, 10, 1);

const layerNoEndpoints = Layer.succeed(DirectEndpoints.DirectEndpoints, {
  resolveAvailable: () => Effect.succeed([]),
  resolve: () => Effect.succeed([]),
});

/** An environment that discovers on `transport`, with its own links, secrets and state. */
const discovering = (
  descriptor: ExecutionEnvironmentDescriptor,
  transport: Layer.Layer<MeshDiscoveryTransport.MeshDiscoveryTransport>,
) =>
  MeshDiscovery.layer.pipe(
    Layer.provide(transport),
    Layer.provide(layerNoEndpoints),
    Layer.provide(ManagedPolicy.layerTest()),
    Layer.provideMerge(layerLinkingEnvironment(descriptor)),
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

const presenceOf = (
  identity: MeshIdentityKeyPair,
  environmentId: string,
  label: string,
  urls: ReadonlyArray<string>,
) => {
  const issuedAt = Math.floor(NOW_MS / 1000);
  const presence = signMeshPresence({
    identityPrivateKey: identity.privateKey,
    environmentId: EnvironmentId.make(environmentId),
    label,
    urls,
    issuedAt,
    notAfter: issuedAt + 90,
  });
  return { presence, bytes: encodeMeshDiscoveryPacket({ type: "presence", presence })! };
};

/** The descriptor of a machine whose mesh identity is `identity`. */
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

it.effect(
  "lists a machine heard on the network as untrusted, and trusting it links it at that identity",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        yield* TestClock.setTime(NOW_MS);
        const boxIdentity = generateMeshIdentityKeyPair();
        const b = yield* servePeer(withIdentity(box, boxIdentity), Layer.empty);
        const bus = yield* MeshDiscoveryTransport.makeMemoryBus;
        const a = yield* discovering(laptop, bus.layer);
        const changes = yield* a.discovery.subscribeChanges;

        yield* bus.send(presenceOf(boxIdentity, box.environmentId, "Box", [b.url]).bytes);
        yield* changes.pipe(Stream.take(1), Stream.runDrain);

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
        expect(linked).toMatchObject({ environmentId: box.environmentId, urls: [b.url] });
        expect((yield* b.linkedSessions).length).toBe(1);
        // Trusted now, so it is listed with the links and no longer as discovered.
        expect(yield* a.discovery.discovered).toEqual([]);
      }),
    ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect(
  "never sends a pairing code to a machine that copied another's announcement under its name",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        yield* TestClock.setTime(NOW_MS);
        const boxIdentity = generateMeshIdentityKeyPair();
        // Answers as the box, at the address the box's real announcement names, with its own key.
        const impostor = yield* servePeer(
          withIdentity(box, generateMeshIdentityKeyPair()),
          Layer.empty,
        );
        const bus = yield* MeshDiscoveryTransport.makeMemoryBus;
        const a = yield* discovering(laptop, bus.layer);
        const changes = yield* a.discovery.subscribeChanges;
        yield* bus.send(presenceOf(boxIdentity, box.environmentId, "Box", [impostor.url]).bytes);
        yield* changes.pipe(Stream.take(1), Stream.runDrain);

        const pairing = yield* impostor.auth.issuePairingCredential();
        const refused = yield* a.discovery
          .trust({
            environmentId: box.environmentId,
            fingerprint: meshIdentityFingerprint(boxIdentity.publicKey),
            pairingCode: pairing.credential,
            access: "auto",
          })
          .pipe(Effect.flip);
        expect(refused.message).toContain("not with the identity you approved");
        expect(yield* Ref.get(impostor.bearers)).toEqual([]);
        expect(yield* impostor.linkedSessions).toEqual([]);

        // A fingerprint nobody announced names nothing to trust.
        const unknown = yield* a.discovery
          .trust({
            environmentId: box.environmentId,
            fingerprint: meshIdentityFingerprint(generateMeshIdentityKeyPair().publicKey),
            pairingCode: pairing.credential,
            access: "auto",
          })
          .pipe(Effect.flip);
        expect(unknown.reason).toBe("unknown_link");
      }),
    ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("two machines on one network list each other, and neither lists itself", () =>
  Effect.scoped(
    Effect.gen(function* () {
      yield* TestClock.setTime(NOW_MS);
      const bus = yield* MeshDiscoveryTransport.makeMemoryBus;
      const a = yield* discovering(laptop, bus.layer);
      const changes = yield* a.discovery.subscribeChanges;
      // The box queries on start, the laptop answers, and the box announces itself.
      const b = yield* discovering(box, bus.layer);
      yield* changes.pipe(Stream.take(1), Stream.runDrain);
      expect(yield* a.discovery.discovered).toMatchObject([
        { environmentId: box.environmentId, fingerprint: b.identity.fingerprint },
      ]);
      const listedAtB = yield* b.discovery.discovered;
      expect(listedAtB.map((environment) => environment.fingerprint)).not.toContain(
        b.identity.fingerprint,
      );
    }),
  ),
);

it.effect("drops forged statements, forgets everything while linking is off, and expires", () =>
  Effect.scoped(
    Effect.gen(function* () {
      yield* TestClock.setTime(NOW_MS);
      const bus = yield* MeshDiscoveryTransport.makeMemoryBus;
      const a = yield* discovering(laptop, bus.layer);
      const changes = yield* a.discovery.subscribeChanges;
      const nextChange = changes.pipe(Stream.take(1), Stream.runDrain);
      const labels = a.discovery.discovered.pipe(
        Effect.map((listed) => listed.map((environment) => environment.label)),
      );
      const forger = generateMeshIdentityKeyPair();
      const honest = generateMeshIdentityKeyPair();

      const forged = presenceOf(forger, "environment-forged", "Forged", []);
      const renamed = { ...forged.presence, label: "Renamed" };
      yield* bus.send(encodeMeshDiscoveryPacket({ type: "presence", presence: renamed })!);
      yield* bus.send(presenceOf(honest, "environment-honest", "Honest", []).bytes);
      // Datagrams are handled in order, so the forged one was handled and dropped.
      yield* nextChange;
      expect(yield* labels).toEqual(["Honest"]);

      // Off, nothing is listed, and the next sweep forgets what was heard.
      yield* a.settings.updateSettings({ linkedEnvironmentsEnabled: false });
      expect(yield* labels).toEqual([]);
      yield* TestClock.adjust(MESH_ANNOUNCE_INTERVAL);
      yield* nextChange;
      yield* a.settings.updateSettings({ linkedEnvironmentsEnabled: true });
      expect(yield* labels).toEqual([]);

      yield* bus.send(presenceOf(honest, "environment-honest", "Honest", []).bytes);
      yield* nextChange;
      expect(yield* labels).toEqual(["Honest"]);
      yield* TestClock.adjust(Duration.sum(MESH_DISCOVERED_TTL, Duration.seconds(1)));
      expect(yield* labels).toEqual([]);
    }),
  ),
);
