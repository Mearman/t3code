import {
  DiscoveredEnvironment,
  PeerLinkError,
  type PeerLinkTrustDiscoveredInput,
  printableText,
  type ServerSettings,
} from "@t3tools/contracts";
import { writeFileStringAtomically } from "@t3tools/shared/atomicWrite";
import {
  decodeMeshIdentityKey,
  meshIdentityFingerprintMatches,
} from "@t3tools/shared/mesh/identity";
import { meshOriginFor } from "@t3tools/shared/mesh/origin";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";

import type * as PeerLinks from "../peer/PeerLinks.ts";
import type * as MeshChannels from "./MeshChannels.ts";
import * as ManagedLimits from "../policy/managedLimits.ts";

/** How often an environment announces itself. */
export const MESH_ANNOUNCE_INTERVAL = Duration.seconds(30);
/** Three missed announcements and an environment is no longer listed as present. */
export const MESH_DISCOVERED_TTL = Duration.times(MESH_ANNOUNCE_INTERVAL, 3);
/**
 * The most environments kept at once. Once full, newcomers are refused until an entry lapses:
 * evicting live entries would let a flood push every real machine out.
 */
export const MESH_DISCOVERED_MAX_ENTRIES = 64;
/**
 * The most entries one source address may hold, so one sender cannot fill the list. It counts
 * environments, so a host running more than this many has the rest refused (issue 75).
 */
export const MESH_DISCOVERED_MAX_PER_SOURCE = 4;
/** A newcomer is saved at once unless the file was written this recently; the sweep saves it. */
export const MESH_DISCOVERED_SAVE_SPACING = Duration.seconds(5);

/**
 * Whether discovery runs: it needs linked environments, its own opt-in (it announces this
 * machine's name and addresses), and a policy that lets other machines in.
 */
export const discoveryActive = (
  settings: Pick<ServerSettings, "linkedEnvironmentsEnabled" | "meshDiscoveryEnabled">,
  policy: ManagedLimits.PolicyDocument,
) =>
  settings.linkedEnvironmentsEnabled &&
  settings.meshDiscoveryEnabled &&
  ManagedLimits.allowsRemoteClients(policy);

export const DISCOVERY_OFF_MESSAGE =
  'Discovery is off here. Set "linkedEnvironmentsEnabled" and "meshDiscoveryEnabled" to true in userdata/settings.json in this T3 home.';

/** One discovered environment as this one keeps it: what is listed, plus the key it announced. */
export const DiscoveredEntry = Schema.Struct({
  ...DiscoveredEnvironment.fields,
  identityKey: Schema.String,
  /** The address the announcement came from, for the per-source cap. */
  source: Schema.String,
});
export type DiscoveredEntry = typeof DiscoveredEntry.Type;

/**
 * The server keeps what it hears in this file so `t3 environment` lists it without asking the
 * server. Only presence is stored here; nothing in it is trusted or used to authorise anything.
 */
const DiscoveredFile = Schema.Struct({
  version: Schema.Literal(2),
  environments: Schema.Array(DiscoveredEntry),
});
// Through the JSON codec, so times are stored as ISO strings.
const DiscoveredFileJson = Schema.fromJsonString(Schema.toCodecJson(DiscoveredFile));
const decodeFile = Schema.decodeUnknownEffect(DiscoveredFileJson);
const encodeFile = Schema.encodeEffect(DiscoveredFileJson);

const discoveredFilePath = (stateDir: string) =>
  Path.Path.pipe(Effect.map((path) => path.join(stateDir, "mesh-discovered.json")));

const storageFailure = (cause: unknown) =>
  new PeerLinkError({
    reason: "storage",
    message: "Discovered environments could not be read or saved here. The server log has details.",
    cause,
  });

export const writeDiscoveredFile = Effect.fn("MeshDiscovery.writeFile")(function* (
  stateDir: string,
  entries: ReadonlyArray<DiscoveredEntry>,
) {
  const filePath = yield* discoveredFilePath(stateDir);
  const contents = yield* encodeFile({ version: 2, environments: entries });
  yield* writeFileStringAtomically({ filePath, contents: `${contents}\n` });
});

/** What the server last heard, or nothing when it has never written the file. */
export const readDiscoveredFile = Effect.fn("MeshDiscovery.readFile")(function* (stateDir: string) {
  const fs = yield* FileSystem.FileSystem;
  const filePath = yield* discoveredFilePath(stateDir);
  const text = yield* fs.readFileString(filePath).pipe(
    Effect.asSome,
    Effect.catchIf(
      (error) => error.reason._tag === "NotFound",
      () => Effect.succeed(Option.none<string>()),
    ),
    Effect.mapError(storageFailure),
  );
  if (Option.isNone(text)) return [];
  const decoded = yield* decodeFile(text.value).pipe(Effect.mapError(storageFailure));
  return decoded.environments;
});

/**
 * The entries still present at `now` and not linked, as they are listed: a linked environment is
 * trusted and listed with the links instead.
 */
export const listedDiscovered = Effect.fn("MeshDiscovery.listed")(function* (
  links: PeerLinks.PeerLinks["Service"],
  entries: ReadonlyArray<DiscoveredEntry>,
  now: DateTime.Utc,
) {
  const listed = yield* Effect.filter(presentAt(entries, now), (entry) =>
    links.get(entry.environmentId).pipe(Effect.map(Option.isNone)),
  );
  return listed;
});

/** The entries heard within the time-to-live before `now`. */
export const presentAt = (entries: ReadonlyArray<DiscoveredEntry>, now: DateTime.Utc) =>
  entries.filter((entry) =>
    DateTime.isGreaterThan(DateTime.addDuration(entry.lastSeenAt, MESH_DISCOVERED_TTL), now),
  );

/**
 * `entries` with `entry` added or refreshed. A known entry is always refreshed. A newcomer is
 * admitted only while the list and its source have room among entries still present at `now`;
 * lapsed entries make room, live ones are never evicted.
 */
export const admitEntry = (
  entries: ReadonlyMap<string, DiscoveredEntry>,
  key: string,
  entry: DiscoveredEntry,
  now: DateTime.Utc,
): ReadonlyMap<string, DiscoveredEntry> => {
  if (entries.has(key)) return new Map(entries).set(key, entry);
  const live = new Map(
    [...entries].filter(([, candidate]) => presentAt([candidate], now).length > 0),
  );
  const fromSource = [...live.values()].filter((candidate) => candidate.source === entry.source);
  if (
    live.size >= MESH_DISCOVERED_MAX_ENTRIES ||
    fromSource.length >= MESH_DISCOVERED_MAX_PER_SOURCE
  ) {
    return entries;
  }
  return live.set(key, entry);
};

/** Text from the network as a terminal may print it: control characters become U+FFFD. */
export const printable = printableText;

/** The untrusted list as `t3 environment` prints it, every network-supplied string printable. */
export const formatDiscovered = (environments: ReadonlyArray<DiscoveredEnvironment>) =>
  environments
    .map((environment) => {
      const id = printable(environment.environmentId);
      const urls = environment.urls.map(printable).join(", ");
      return [
        `${printable(environment.label)} (${id})`,
        `  fingerprint ${printable(environment.fingerprint)}, last heard ${DateTime.formatIso(environment.lastSeenAt)}`,
        `  ${environment.urls.length === 0 ? "announced no address" : urls}`,
        // Names and ids come from the network, so no command is printed for a shell to run.
        "  Once its fingerprint matches the one it shows, trust it with `t3 environment trust`.",
      ].join("\n");
    })
    .join("\n\n");

export const toDiscoveredEnvironment = (entry: DiscoveredEntry): DiscoveredEnvironment => ({
  environmentId: entry.environmentId,
  label: entry.label,
  fingerprint: entry.fingerprint,
  urls: entry.urls,
  firstSeenAt: entry.firstSeenAt,
  lastSeenAt: entry.lastSeenAt,
});

/** The entry heard as `environmentId` with the identity of `fingerprint`, if any. */
export const heardWith = (
  entries: ReadonlyArray<DiscoveredEntry>,
  environmentId: string,
  fingerprint: string,
) =>
  entries.find((candidate) => {
    const key = decodeMeshIdentityKey(candidate.identityKey);
    return (
      candidate.environmentId === environmentId &&
      key !== undefined &&
      meshIdentityFingerprintMatches(key, fingerprint)
    );
  });

/**
 * Trusting a discovered environment: refused while discovery is off or for an entry not present
 * at that fingerprint. Otherwise the encrypted channel to that identity opens first, and the link,
 * pairing code included, travels only inside it, at the mesh origin that names the identity.
 */
export const trustDiscovered = Effect.fn("MeshDiscovery.trust")(function* (
  discovery: { readonly active: boolean; readonly entries: ReadonlyArray<DiscoveredEntry> },
  input: PeerLinkTrustDiscoveredInput,
  mesh: {
    readonly links: PeerLinks.PeerLinks["Service"];
    readonly channels: Pick<MeshChannels.MeshChannels["Service"], "open">;
  },
) {
  if (!discovery.active) {
    return yield* new PeerLinkError({ reason: "disabled", message: DISCOVERY_OFF_MESSAGE });
  }
  // Only what is still present: an entry past its time-to-live may name addresses since reused.
  const entries = presentAt(discovery.entries, yield* DateTime.now);
  const entry = heardWith(entries, input.environmentId, input.fingerprint);
  if (entry === undefined) {
    return yield* new PeerLinkError({
      reason: "unknown_link",
      message: `No environment ${input.environmentId} with fingerprint ${input.fingerprint} has been discovered here.`,
    });
  }
  const label = entry.label.trim();
  yield* mesh.channels.open(entry.fingerprint, label === "" ? entry.environmentId : label);
  return yield* mesh.links.link({
    url: meshOriginFor(entry.fingerprint),
    pairingCode: input.pairingCode,
    access: input.access,
    expectedEnvironmentId: entry.environmentId,
    expectedFingerprint: entry.fingerprint,
    ...(label === "" ? {} : { expectedLabel: label }),
  });
});
