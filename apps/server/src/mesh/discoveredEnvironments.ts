import {
  DiscoveredEnvironment,
  PeerLinkError,
  type PeerLinkTrustDiscoveredInput,
} from "@t3tools/contracts";
import { writeFileStringAtomically } from "@t3tools/shared/atomicWrite";
import {
  decodeMeshIdentityKey,
  meshIdentityFingerprintMatches,
} from "@t3tools/shared/mesh/identity";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";

import type * as PeerLinks from "../peer/PeerLinks.ts";

/** How often an environment announces itself. */
export const MESH_ANNOUNCE_INTERVAL = Duration.seconds(30);
/** Three missed announcements and an environment is no longer listed as present. */
export const MESH_DISCOVERED_TTL = Duration.times(MESH_ANNOUNCE_INTERVAL, 3);

/** One discovered environment as this one keeps it: what is listed, plus the key it announced. */
export const DiscoveredEntry = Schema.Struct({
  ...DiscoveredEnvironment.fields,
  identityKey: Schema.String,
});
export type DiscoveredEntry = typeof DiscoveredEntry.Type;

/**
 * The server keeps what it hears in this file so `t3 environment` lists it without asking the
 * server. Only presence is stored here; nothing in it is trusted or used to authorise.
 */
const DiscoveredFile = Schema.Struct({
  version: Schema.Literal(1),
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
  const contents = yield* encodeFile({ version: 1, environments: entries });
  yield* writeFileStringAtomically({ filePath, contents: `${contents}\n` });
});

/** What the server last heard, or nothing when it has never written the file. */
export const readDiscoveredFile = Effect.fn("MeshDiscovery.readFile")(function* (stateDir: string) {
  const fs = yield* FileSystem.FileSystem;
  const filePath = yield* discoveredFilePath(stateDir);
  const text = yield* fs.readFileString(filePath).pipe(
    Effect.map(Option.some),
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
  const present = entries.filter((entry) =>
    DateTime.isGreaterThan(DateTime.addDuration(entry.lastSeenAt, MESH_DISCOVERED_TTL), now),
  );
  const listed = yield* Effect.filter(present, (entry) =>
    links.get(entry.environmentId).pipe(Effect.map(Option.isNone)),
  );
  return listed;
});

export const toDiscoveredEnvironment = (entry: DiscoveredEntry): DiscoveredEnvironment => ({
  environmentId: entry.environmentId,
  label: entry.label,
  fingerprint: entry.fingerprint,
  urls: entry.urls,
  firstSeenAt: entry.firstSeenAt,
  lastSeenAt: entry.lastSeenAt,
});

/**
 * Trusts a discovered environment by linking it with a pairing code from it, through the addresses
 * it announced. The link refuses any address that answers without the approved identity, so an
 * environment that only copied another's announcement never gets the code.
 */
export const trustDiscovered = Effect.fn("MeshDiscovery.trust")(function* (
  links: PeerLinks.PeerLinks["Service"],
  entries: ReadonlyArray<DiscoveredEntry>,
  input: PeerLinkTrustDiscoveredInput,
) {
  const entry = entries.find((candidate) => {
    const key = decodeMeshIdentityKey(candidate.identityKey);
    return (
      candidate.environmentId === input.environmentId &&
      key !== undefined &&
      meshIdentityFingerprintMatches(key, input.fingerprint)
    );
  });
  if (entry === undefined) {
    return yield* new PeerLinkError({
      reason: "unknown_link",
      message: `No environment ${input.environmentId} with fingerprint ${input.fingerprint} has been discovered here.`,
    });
  }
  const [url, ...alternateUrls] = entry.urls;
  if (url === undefined) {
    return yield* new PeerLinkError({
      reason: "unreachable",
      message: `${entry.label} announced no address this environment can link at.`,
    });
  }
  return yield* links.link({
    url,
    alternateUrls,
    pairingCode: input.pairingCode,
    access: input.access,
    expectedEnvironmentId: entry.environmentId,
    expectedLabel: entry.label.trim().length > 0 ? entry.label.trim() : entry.environmentId,
    expectedFingerprint: entry.fingerprint,
  });
});
