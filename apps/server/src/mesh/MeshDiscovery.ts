import type {
  DiscoveredEnvironment,
  PeerLink,
  PeerLinkError,
  PeerLinkTrustDiscoveredInput,
} from "@t3tools/contracts";
import {
  decodeMeshDiscoveryPacket,
  encodeMeshDiscoveryPacket,
} from "@t3tools/shared/mesh/discovery";
import {
  MESH_PRESENCE_MAX_LABEL_LENGTH,
  MESH_PRESENCE_MAX_URL_LENGTH,
  MESH_PRESENCE_MAX_URLS,
  signMeshPresence,
  verifyMeshPresence,
} from "@t3tools/shared/mesh/identity";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Base64Url from "effect/encoding/Base64Url";
import * as Layer from "effect/Layer";
import * as PubSub from "effect/PubSub";
import * as Ref from "effect/Ref";
import * as Schedule from "effect/Schedule";
import * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";

import * as ServerConfig from "../config.ts";
import * as DirectEndpoints from "../environment/DirectEndpoints.ts";
import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import * as PeerLinks from "../peer/PeerLinks.ts";
import * as ManagedLimits from "../policy/managedLimits.ts";
import * as ManagedPolicy from "../policy/ManagedPolicy.ts";
import * as ServerSettings from "../serverSettings.ts";
import {
  type DiscoveredEntry,
  listedDiscovered,
  MESH_ANNOUNCE_INTERVAL,
  MESH_DISCOVERED_TTL,
  toDiscoveredEnvironment,
  trustDiscovered,
  writeDiscoveredFile,
} from "./discoveredEnvironments.ts";
import * as MeshDiscoveryTransport from "./MeshDiscoveryTransport.ts";
import * as MeshIdentity from "./MeshIdentity.ts";

export class MeshDiscovery extends Context.Service<
  MeshDiscovery,
  {
    /** Environments heard on a shared network that are not linked: present, and untrusted. */
    readonly discovered: Effect.Effect<ReadonlyArray<DiscoveredEnvironment>, PeerLinkError>;
    /** Links a discovered environment with a pairing code from it, at the approved identity. */
    readonly trust: (input: PeerLinkTrustDiscoveredInput) => Effect.Effect<PeerLink, PeerLinkError>;
    /** Subscribes now; the stream emits after each change to what was heard is saved. */
    readonly subscribeChanges: Effect.Effect<Stream.Stream<void>, never, Scope.Scope>;
  }
>()("t3/mesh/MeshDiscovery") {}

// Two queries in quick succession get one answer, so a query storm cannot make this one loud.
const QUERY_ANSWER_SPACING = Duration.seconds(2);
const PRESENCE_LIFETIME_SECONDS = Duration.toSeconds(MESH_DISCOVERED_TTL);

const entryKey = (entry: Pick<DiscoveredEntry, "environmentId" | "fingerprint">) =>
  `${entry.environmentId}\u0000${entry.fingerprint}`;

const make = Effect.gen(function* () {
  const transport = yield* MeshDiscoveryTransport.MeshDiscoveryTransport;
  const identity = yield* MeshIdentity.MeshIdentity;
  const environment = yield* ServerEnvironment.ServerEnvironment;
  const settings = yield* ServerSettings.ServerSettingsService;
  const policy = yield* ManagedPolicy.ManagedPolicy;
  const endpoints = yield* DirectEndpoints.DirectEndpoints;
  const links = yield* PeerLinks.PeerLinks;
  const config = yield* ServerConfig.ServerConfig;
  const changes = yield* PubSub.unbounded<void>();
  const self = yield* environment.getEnvironmentId;
  const heard = yield* Ref.make(new Map<string, DiscoveredEntry>());
  const lastAnswer = yield* Ref.make(0);
  // Set when a known environment is heard again, so the next sweep saves its new time.
  const unsaved = yield* Ref.make(false);

  // Discovery leads to linking: off where linking is off or policy keeps other machines out.
  const active = settings.getSettings.pipe(
    Effect.map(
      (current) => current.linkedEnvironmentsEnabled && ManagedLimits.allowsRemoteClients(policy),
    ),
    Effect.orElseSucceed(() => false),
  );

  const persist = Ref.get(heard).pipe(
    Effect.tap(() => Ref.set(unsaved, false)),
    Effect.flatMap((entries) => writeDiscoveredFile(config.stateDir, [...entries.values()])),
    Effect.catch((cause) =>
      Effect.logWarning("Mesh discovery could not save what it heard", cause),
    ),
    Effect.andThen(PubSub.publish(changes, undefined)),
  );

  /** The statement this environment sends: as many of its addresses as fit in one datagram. */
  const presencePacket = Effect.gen(function* () {
    const descriptor = yield* environment.getDescriptor;
    const issuedAt = Math.floor((yield* Clock.currentTimeMillis) / 1000);
    const urls = (yield* endpoints.resolveAvailable())
      .map((endpoint) => endpoint.httpBaseUrl)
      .filter((url) => url.length <= MESH_PRESENCE_MAX_URL_LENGTH)
      .slice(0, MESH_PRESENCE_MAX_URLS);
    for (let count = urls.length; count >= 0; count--) {
      const presence = signMeshPresence({
        identityPrivateKey: identity.privateKey,
        environmentId: self,
        label: descriptor.label.slice(0, MESH_PRESENCE_MAX_LABEL_LENGTH),
        urls: urls.slice(0, count),
        issuedAt,
        notAfter: issuedAt + PRESENCE_LIFETIME_SECONDS,
      });
      const bytes = encodeMeshDiscoveryPacket({ type: "presence", presence });
      if (bytes !== undefined) return bytes;
    }
    return yield* Effect.die("A presence statement with no addresses does not fit a datagram.");
  });

  const announce = Effect.gen(function* () {
    if (!(yield* active)) return;
    yield* transport.broadcast(yield* presencePacket);
  });

  /** Forgets environments not heard within the TTL, and everything when discovery is off. */
  const sweep = Effect.gen(function* () {
    const now = yield* DateTime.now;
    const on = yield* active;
    const before = yield* Ref.get(heard);
    const kept = new Map(
      [...before].filter(
        ([, entry]) =>
          on &&
          DateTime.isGreaterThan(DateTime.addDuration(entry.lastSeenAt, MESH_DISCOVERED_TTL), now),
      ),
    );
    yield* Ref.set(heard, kept);
    if (kept.size !== before.size || (yield* Ref.get(unsaved))) yield* persist;
  });

  const receive = (bytes: Uint8Array) =>
    Effect.gen(function* () {
      if (!(yield* active)) return;
      const packet = decodeMeshDiscoveryPacket(bytes);
      if (packet === undefined) return;
      const nowMillis = yield* Clock.currentTimeMillis;
      if (packet.type === "query") {
        const previous = yield* Ref.getAndSet(lastAnswer, nowMillis);
        if (nowMillis - previous >= Duration.toMillis(QUERY_ANSWER_SPACING)) yield* announce;
        return;
      }
      const verified = verifyMeshPresence(packet.presence, Math.floor(nowMillis / 1000));
      if (!verified.ok || verified.environmentId === self) return;
      const now = DateTime.makeUnsafe(nowMillis);
      const key = entryKey(verified);
      const previous = (yield* Ref.get(heard)).get(key);
      const entry: DiscoveredEntry = {
        environmentId: verified.environmentId,
        label: verified.label,
        fingerprint: verified.fingerprint,
        urls: verified.urls,
        firstSeenAt: previous?.firstSeenAt ?? now,
        lastSeenAt: now,
        identityKey: Base64Url.encode(verified.identityPublicKey),
      };
      yield* Ref.update(heard, (entries) => new Map(entries).set(key, entry));
      // A newcomer is saved at once; one already known is saved at the next sweep.
      yield* previous === undefined ? persist : Ref.set(unsaved, true);
    });

  yield* transport.received.pipe(
    Stream.runForEach((bytes) =>
      receive(bytes).pipe(
        Effect.catchCause((cause) => Effect.logWarning("Mesh discovery dropped a datagram", cause)),
      ),
    ),
    Effect.forkScoped,
  );
  yield* transport.networkChanged.pipe(
    Stream.runForEach(() => announce),
    Effect.forkScoped,
  );
  yield* Effect.gen(function* () {
    // Ask first, so machines already on the network answer without waiting an interval.
    if (yield* active) {
      const query = encodeMeshDiscoveryPacket({ type: "query" });
      if (query !== undefined) yield* transport.broadcast(query);
    }
    yield* announce.pipe(
      Effect.andThen(sweep),
      Effect.catchCause((cause) => Effect.logWarning("Mesh discovery announcement failed", cause)),
      Effect.repeat(Schedule.spaced(MESH_ANNOUNCE_INTERVAL)),
    );
  }).pipe(Effect.forkScoped);

  const entries = Ref.get(heard).pipe(Effect.map((map) => [...map.values()]));

  return MeshDiscovery.of({
    discovered: Effect.gen(function* () {
      if (!(yield* active)) return [];
      const listed = yield* listedDiscovered(links, yield* entries, yield* DateTime.now);
      return listed.map(toDiscoveredEnvironment);
    }),
    trust: (input) =>
      entries.pipe(Effect.flatMap((current) => trustDiscovered(links, current, input))),
    subscribeChanges: PubSub.subscribe(changes).pipe(Effect.map(Stream.fromSubscription)),
  });
});

export const layer = Layer.effect(MeshDiscovery, make).pipe(Layer.provideMerge(MeshIdentity.layer));
