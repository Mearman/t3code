import {
  type DiscoveredEnvironment,
  MESH_PRESENCE_MAX_LABEL_LENGTH,
  MESH_PRESENCE_MAX_URLS,
  MeshAnnouncedUrl,
  type PeerLink,
  type PeerLinkError,
  type PeerLinkMigrateToMeshInput,
  type PeerLinkMigrateToMeshResult,
  type PeerLinkTrustDiscoveredInput,
} from "@t3tools/contracts";
import {
  decodeMeshDiscoveryPacket,
  encodeMeshDiscoveryPacket,
} from "@t3tools/shared/mesh/discovery";
import { signMeshPresence, verifyMeshPresence } from "@t3tools/shared/mesh/identity";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Base64Url from "effect/encoding/Base64Url";
import * as Exit from "effect/Exit";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Ref from "effect/Ref";
import * as Schema from "effect/Schema";
import * as Scope from "effect/Scope";
import * as Semaphore from "effect/Semaphore";
import * as Stream from "effect/Stream";

import * as ServerConfig from "../config.ts";
import * as DirectEndpoints from "../environment/DirectEndpoints.ts";
import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import * as PeerLinks from "../peer/PeerLinks.ts";
import * as PeerMcpClient from "../peer/PeerMcpClient.ts";
import * as ManagedPolicy from "../policy/ManagedPolicy.ts";
import * as ServerSettings from "../serverSettings.ts";
import {
  admitEntry,
  type DiscoveredEntry,
  discoveryActive,
  listedDiscovered,
  MESH_ANNOUNCE_INTERVAL,
  MESH_DISCOVERED_SAVE_SPACING,
  MESH_DISCOVERED_TTL,
  toDiscoveredEnvironment,
  trustDiscovered,
  writeDiscoveredFile,
} from "./discoveredEnvironments.ts";
import * as MeshChannels from "./MeshChannels.ts";
import { migrateToMesh } from "./meshMigration.ts";
import * as MeshDiscoveryTransport from "./MeshDiscoveryTransport.ts";
import * as MeshIdentity from "./MeshIdentity.ts";

export class MeshDiscovery extends Context.Service<
  MeshDiscovery,
  {
    /** Environments heard on a shared network that are not linked: present, and untrusted. */
    readonly discovered: Effect.Effect<ReadonlyArray<DiscoveredEnvironment>, PeerLinkError>;
    /** Links a discovered environment with a pairing code from it, at the approved identity. */
    readonly trust: (input: PeerLinkTrustDiscoveredInput) => Effect.Effect<PeerLink, PeerLinkError>;
    /** Moves tunnel links whose machines are heard onto the mesh channel, once it is verified. */
    readonly migrate: (
      input: PeerLinkMigrateToMeshInput,
    ) => Effect.Effect<PeerLinkMigrateToMeshResult, PeerLinkError>;
  }
>()("t3/mesh/MeshDiscovery") {}

// Two queries in quick succession get one answer, so a query storm cannot make this one loud.
export const QUERY_ANSWER_SPACING = Duration.seconds(2);
const PRESENCE_LIFETIME_SECONDS = Duration.toSeconds(MESH_DISCOVERED_TTL);
const isAnnouncedUrl = Schema.is(MeshAnnouncedUrl);

// One machine may hold two identities for one id, as after a reinstall: both are listed.
const entryKey = (entry: Pick<DiscoveredEntry, "environmentId" | "fingerprint">) =>
  `${entry.environmentId}\u0000${entry.fingerprint}`;

/**
 * The addresses announced on `via`: those the interface holds. A host name, an address on another
 * network (a tailnet address, say) or one that merely falls in a prefix a router advertisement or
 * DHCP netmask put on the interface never goes out on it.
 */
const urlsFor = (urls: ReadonlyArray<string>, via: MeshDiscoveryTransport.MeshInterface) =>
  urls
    .filter((url) => {
      // An IPv6 host is bracketed in a URL.
      const host = URL.parse(url)?.hostname.replace(/^\[(.*)\]$/u, "$1");
      return (
        host !== undefined && isAnnouncedUrl(url) && MeshDiscoveryTransport.holdsAddress(via, host)
      );
    })
    .slice(0, MESH_PRESENCE_MAX_URLS);

interface Session {
  readonly scope: Scope.Closeable;
  readonly broadcast: MeshDiscoveryTransport.MeshDiscoverySession["broadcast"];
}

const make = Effect.gen(function* () {
  const transport = yield* MeshDiscoveryTransport.MeshDiscoveryTransport;
  const identity = yield* MeshIdentity.MeshIdentity;
  const environment = yield* ServerEnvironment.ServerEnvironment;
  const settings = yield* ServerSettings.ServerSettingsService;
  const policy = yield* ManagedPolicy.ManagedPolicy;
  const endpoints = yield* DirectEndpoints.DirectEndpoints;
  const links = yield* PeerLinks.PeerLinks;
  const channels = yield* MeshChannels.MeshChannels;
  const mcp = yield* PeerMcpClient.PeerMcpClient;
  const config = yield* ServerConfig.ServerConfig;
  const self = yield* environment.getEnvironmentId;
  const heard = yield* Ref.make<ReadonlyMap<string, DiscoveredEntry>>(new Map());
  // Channels reach what was heard here; turning discovery off forgets it, and so the routes.
  yield* channels.setRoutes(() => [...Ref.getUnsafe(heard).values()]);
  // Monotonic times, so a wall-clock step never holds back an answer or a save; none yet at first.
  const lastAnswer = yield* Ref.make<bigint | undefined>(undefined);
  const lastWrite = yield* Ref.make<bigint | undefined>(undefined);
  /** Whether `spacing` has passed on the monotonic clock since `since`, or nothing came before. */
  const spaced = (since: bigint | undefined, spacing: Duration.Duration) =>
    Effect.map(
      Clock.monotonicTimeNanos,
      (now) => since === undefined || now - since >= Duration.toNanosUnsafe(spacing),
    );
  // Set when what was heard changed without a write, so the next sweep saves it.
  const unsaved = yield* Ref.make(false);
  const session = yield* Ref.make(Option.none<Session>());
  const reconciling = yield* Semaphore.make(1);
  // The file is written from the transport's handlers, which run outside this layer's context.
  const files = yield* Effect.context<FileSystem.FileSystem | Path.Path>();

  const active = settings.getSettings.pipe(
    Effect.map((current) => discoveryActive(current, policy)),
    Effect.orElseSucceed(() => false),
  );

  const persist = Effect.gen(function* () {
    yield* Ref.set(unsaved, false);
    yield* Ref.set(lastWrite, yield* Clock.monotonicTimeNanos);
    yield* writeDiscoveredFile(config.stateDir, [...(yield* Ref.get(heard)).values()]);
  }).pipe(
    Effect.provideContext(files),
    Effect.catch((cause) =>
      Effect.logWarning("Mesh discovery could not save what it heard", cause),
    ),
  );

  /** This environment's statement for one interface, naming only addresses on that network. */
  const presenceFor = (
    label: string,
    urls: ReadonlyArray<string>,
    issuedAt: number,
    via: MeshDiscoveryTransport.MeshInterface,
  ) => {
    const reachable = urlsFor(urls, via);
    for (let count = reachable.length; count >= 0; count--) {
      const presence = signMeshPresence({
        identityPrivateKey: identity.privateKey,
        environmentId: self,
        label,
        urls: reachable.slice(0, count),
        issuedAt,
        notAfter: issuedAt + PRESENCE_LIFETIME_SECONDS,
      });
      const bytes = encodeMeshDiscoveryPacket({ type: "presence", presence });
      if (bytes !== undefined) return bytes;
    }
    return undefined;
  };

  const announce = Effect.gen(function* () {
    const current = yield* Ref.get(session);
    if (Option.isNone(current)) return;
    const descriptor = yield* environment.getDescriptor;
    // The label is the machine's chosen name; anything unprintable in it is not sent.
    const label = descriptor.label
      .replace(/[\u0000-\u001f\u007f-\u009f]/gu, "")
      .slice(0, MESH_PRESENCE_MAX_LABEL_LENGTH);
    const urls = (yield* endpoints.resolveAvailable()).map((endpoint) => endpoint.httpBaseUrl);
    const issuedAt = Math.floor((yield* Clock.currentTimeMillis) / 1000);
    yield* current.value.broadcast((via) => presenceFor(label, urls, issuedAt, via));
  });

  /** Forgets environments not heard within the time-to-live, then saves what changed. */
  const sweep = Effect.gen(function* () {
    const now = yield* DateTime.now;
    const before = yield* Ref.get(heard);
    const kept = new Map(
      [...before].filter(([, entry]) =>
        DateTime.isGreaterThan(DateTime.addDuration(entry.lastSeenAt, MESH_DISCOVERED_TTL), now),
      ),
    );
    yield* Ref.set(heard, kept);
    if (kept.size !== before.size || (yield* Ref.get(unsaved))) yield* persist;
  });

  const receive = Effect.fn("MeshDiscovery.receive")(function* (bytes: Uint8Array, source: string) {
    // A datagram that arrives between turning discovery off and the session closing is ignored.
    if (!(yield* active)) return;
    const packet = decodeMeshDiscoveryPacket(bytes);
    if (packet === undefined) return;
    const nowMillis = yield* Clock.currentTimeMillis;
    if (packet.type === "query") {
      if (!(yield* spaced(yield* Ref.get(lastAnswer), QUERY_ANSWER_SPACING))) return;
      yield* Ref.set(lastAnswer, yield* Clock.monotonicTimeNanos);
      return yield* announce;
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
      source,
    };
    // A linked machine heard somewhere new keeps that address on its link, for when it is unheard.
    if (previous === undefined || previous.urls.join("\n") !== entry.urls.join("\n")) {
      yield* links.recordMeshAddresses({
        environmentId: entry.environmentId,
        identityKey: entry.identityKey,
        urls: entry.urls,
      });
    }
    const before = yield* Ref.get(heard);
    const after = admitEntry(before, key, entry, now);
    if (after === before) return;
    yield* Ref.set(heard, after);
    // A newcomer is saved at once unless the file was just written; the sweep saves the rest.
    const saveNow = yield* spaced(yield* Ref.get(lastWrite), MESH_DISCOVERED_SAVE_SPACING);
    yield* previous === undefined && saveNow ? persist : Ref.set(unsaved, true);
  });

  const handlers: MeshDiscoveryTransport.MeshDiscoveryHandlers = {
    onDatagram: (bytes, source) =>
      receive(bytes, source).pipe(
        Effect.catchCause((cause) => Effect.logWarning("Mesh discovery dropped a datagram", cause)),
      ),
    // Routes are measured again too, so channels leave an address the change took away.
    onNetworkChange: announce.pipe(
      Effect.catchCause((cause) => Effect.logWarning("Mesh discovery announcement failed", cause)),
      Effect.andThen(channels.networkChanged),
    ),
  };

  /** Opens the transport while discovery is on and closes it, forgetting, when it goes off. */
  const reconcile = reconciling
    .withPermits(1)(
      Effect.gen(function* () {
        const on = yield* active;
        const current = yield* Ref.get(session);
        if (on && Option.isNone(current)) {
          const scope = yield* Scope.make();
          const opened = yield* transport.open(handlers).pipe(Scope.provide(scope), Effect.exit);
          if (Exit.isFailure(opened)) {
            yield* Scope.close(scope, opened);
            return yield* Effect.logWarning(
              "Mesh discovery could not start; retrying",
              opened.cause,
            );
          }
          yield* Ref.set(session, Option.some({ scope, broadcast: opened.value.broadcast }));
          // Ask first, so machines already on the network answer without waiting an interval.
          const query = encodeMeshDiscoveryPacket({ type: "query" });
          if (query !== undefined) yield* opened.value.broadcast(() => query);
          yield* announce;
        } else if (!on && Option.isSome(current)) {
          yield* Ref.set(session, Option.none());
          // Forgotten before the transport closes, so a closed transport means an empty file.
          yield* Ref.set(heard, new Map());
          yield* persist;
          yield* Scope.close(current.value.scope, Exit.void);
        }
      }),
    )
    .pipe(
      Effect.catchCause((cause) => Effect.logWarning("Mesh discovery could not change", cause)),
    );

  yield* Effect.addFinalizer(() =>
    Ref.get(session).pipe(
      Effect.flatMap(
        Option.match({
          onNone: () => Effect.void,
          onSome: ({ scope }) => Scope.close(scope, Exit.void),
        }),
      ),
    ),
  );
  yield* reconcile;
  yield* settings.streamChanges.pipe(
    Stream.runForEach(() => reconcile),
    Effect.forkScoped,
  );
  yield* Effect.gen(function* () {
    yield* reconcile;
    yield* announce.pipe(
      Effect.andThen(sweep),
      Effect.catchCause((cause) => Effect.logWarning("Mesh discovery announcement failed", cause)),
    );
  }).pipe(Effect.delay(MESH_ANNOUNCE_INTERVAL), Effect.forever, Effect.forkScoped);

  const entries = Ref.get(heard).pipe(Effect.map((map) => [...map.values()]));

  return MeshDiscovery.of({
    discovered: Effect.gen(function* () {
      if (!(yield* active)) return [];
      const listed = yield* listedDiscovered(links, yield* entries, yield* DateTime.now);
      return listed.map(toDiscoveredEnvironment);
    }),
    trust: Effect.fn("MeshDiscovery.trust")(function* (input) {
      return yield* trustDiscovered({ active: yield* active, entries: yield* entries }, input, {
        links,
        channels,
      });
    }),
    migrate: Effect.fn("MeshDiscovery.migrateLinks")(function* (input) {
      return yield* migrateToMesh({ active: yield* active, entries: yield* entries }, input, {
        links,
        channels,
        mcp,
      });
    }),
  });
});

export const layer = Layer.effect(MeshDiscovery, make).pipe(Layer.provideMerge(MeshIdentity.layer));
