import * as Schema from "effect/Schema";

import { AuthMcpClientAccess } from "./auth.ts";
import { EnvironmentId, ForwardCompatibleArray, TrimmedNonEmptyString } from "./baseSchemas.ts";

export const MESH_PRESENCE_MAX_LABEL_LENGTH = 128;
export const MESH_PRESENCE_MAX_URLS = 8;
export const MESH_PRESENCE_MAX_URL_LENGTH = 256;

// C0, DEL and C1: a terminal or log reading them could be made to show or do something else.
const CONTROL_CHARACTERS = /[\u0000-\u001f\u007f-\u009f]/u;
const CONTROL_CHARACTERS_GLOBAL = new RegExp(CONTROL_CHARACTERS.source, "gu");

/** Whether text another machine supplied holds a character a terminal would act on. */
export const containsControlCharacters = (text: string) => CONTROL_CHARACTERS.test(text);

/** Text from another machine as a terminal may print it: control characters become U+FFFD. */
export const printableText = (text: string) => text.replace(CONTROL_CHARACTERS_GLOBAL, "\ufffd");

const hasNoControlCharacters = Schema.makeFilter((text: string) =>
  containsControlCharacters(text) ? "must not contain control characters" : undefined,
);

/**
 * A name a machine announced, as signed and as stored: the one schema both use, so whatever
 * verifies can be stored and listed.
 */
export const MeshAnnouncedLabel = Schema.String.check(
  Schema.isMaxLength(MESH_PRESENCE_MAX_LABEL_LENGTH),
  hasNoControlCharacters,
);

/** An address a machine announced: non-blank, already trimmed, so decoding never changes it. */
export const MeshAnnouncedUrl = Schema.String.check(
  Schema.isNonEmpty(),
  Schema.isMaxLength(MESH_PRESENCE_MAX_URL_LENGTH),
  Schema.isPattern(/^\S(?:.*\S)?$/su),
  hasNoControlCharacters,
);

export const MeshAnnouncedUrls = Schema.Array(MeshAnnouncedUrl).check(
  Schema.isMaxLength(MESH_PRESENCE_MAX_URLS),
);

/**
 * Another environment this one heard announce itself on a network they share. It is not trusted:
 * nothing here reaches it, and it reaches nothing here, until the user links it with a pairing code
 * from that environment. The fingerprint names the identity key that signed the announcement, for
 * the user to compare with the one that environment shows.
 */
export const DiscoveredEnvironment = Schema.Struct({
  environmentId: EnvironmentId,
  label: MeshAnnouncedLabel,
  fingerprint: TrimmedNonEmptyString,
  /** Addresses it says it serves at, as it announced them. */
  urls: MeshAnnouncedUrls,
  firstSeenAt: Schema.DateTimeUtc,
  lastSeenAt: Schema.DateTimeUtc,
});
export type DiscoveredEnvironment = typeof DiscoveredEnvironment.Type;

/** Trusting a discovered environment: linking it over the channel at the addresses it announced. */
export const PeerLinkTrustDiscoveredInput = Schema.Struct({
  environmentId: EnvironmentId,
  /**
   * The fingerprint the user approved. The pairing code travels only inside the encrypted channel
   * to a static key that the identity key of that fingerprint certified.
   */
  fingerprint: TrimmedNonEmptyString,
  /** A pairing code from that environment (`t3 pair` there, or its Connections settings). */
  pairingCode: TrimmedNonEmptyString,
  access: AuthMcpClientAccess,
});
export type PeerLinkTrustDiscoveredInput = typeof PeerLinkTrustDiscoveredInput.Type;

/** Which links a move onto the mesh covers: one linked machine, or every one. */
export const PeerLinkMeshMigrationScope = Schema.Union([
  Schema.TaggedStruct("one", {
    environmentId: EnvironmentId,
    /** The fingerprint the user approved; without it the key the tunnel proves is pinned. */
    fingerprint: Schema.optionalKey(TrimmedNonEmptyString),
  }),
  Schema.TaggedStruct("all", {}),
]);
export type PeerLinkMeshMigrationScope = typeof PeerLinkMeshMigrationScope.Type;

/** Moving links onto the mesh channel. A dry run changes nothing and sends no credential. */
export const PeerLinkMigrateToMeshInput = Schema.Struct({
  scope: PeerLinkMeshMigrationScope,
  dryRun: Schema.Boolean,
});
export type PeerLinkMigrateToMeshInput = typeof PeerLinkMigrateToMeshInput.Type;

export const PeerLinkMeshMigrationOutcome = Schema.Literals([
  "migrated",
  "would_migrate",
  "already_on_mesh",
  /** It has no loopback tunnel address, so there is nothing to move. */
  "not_a_tunnel_link",
  "not_heard",
  "identity_mismatch",
  "verification_failed",
  /** Checked, but the link changed or was unlinked before it could be moved. */
  "changed",
  /** Checked, but saving the move failed. */
  "write_failed",
  /** A stored column or key of it cannot be read, or the link could not be read again while it was checked. */
  "unreadable",
  /** The link expired, so it needs a new pairing code before anything can move it. */
  "expired",
  /** Its token is no longer in this machine's secret store, so it needs linking again. */
  "credential_lost",
  /** Something unexpected went wrong; the server log has the details. */
  "failed",
]);
export type PeerLinkMeshMigrationOutcome = typeof PeerLinkMeshMigrationOutcome.Type;

/** What happened to one link. Only `migrated` is a change this run made to it. */
export const PeerLinkMeshMigration = Schema.Struct({
  /** The stored id as it is; an `unreadable` row's may not be a valid environment id, and a row holding none is given a placeholder. */
  environmentId: Schema.String,
  label: Schema.String,
  outcome: PeerLinkMeshMigrationOutcome,
  /** Why, in a sentence, naming any machine only as printable text. */
  message: Schema.String,
  /** The identity the link moved, or would move, to. */
  fingerprint: Schema.optionalKey(Schema.String),
  /** The tunnel addresses dropped from the link, or that a dry run would drop. */
  droppedUrls: Schema.Array(Schema.String),
});
export type PeerLinkMeshMigration = typeof PeerLinkMeshMigration.Type;

export const PeerLinkMigrateToMeshResult = Schema.Struct({
  // A newer server's outcome is dropped rather than failing the whole answer.
  results: ForwardCompatibleArray(PeerLinkMeshMigration),
});
export type PeerLinkMigrateToMeshResult = typeof PeerLinkMigrateToMeshResult.Type;

/**
 * A linking environment asks the one it is about to send a pairing code to for proof that it
 * holds the private half of its announced mesh identity key.
 */
export const MESH_IDENTITY_PROOF_ROUTE = "/.well-known/t3/mesh-identity-proof";

/** Where the encrypted mesh channel is served: an HTTP upgrade to `MESH_CHANNEL_PROTOCOL`. */
export const MESH_CHANNEL_ROUTE = "/.well-known/t3/mesh-channel";
export const MESH_CHANNEL_PROTOCOL = "t3-mesh";

/** The longest origin a proof request may name, so the whole request is a few hundred bytes. */
export const MESH_IDENTITY_PROOF_MAX_ORIGIN_LENGTH = 256;

export const MeshIdentityProofRequest = Schema.Struct({
  /** 32 fresh random bytes, base64url. */
  nonce: Schema.String.check(Schema.isPattern(/^[A-Za-z0-9_-]{43}$/u)),
  /**
   * The address the caller says it used. The signature covers it, but the server cannot check
   * it, so it binds nothing against a relay; the encrypted channel binds the proof instead.
   */
  origin: Schema.String.check(
    Schema.isNonEmpty(),
    Schema.isMaxLength(MESH_IDENTITY_PROOF_MAX_ORIGIN_LENGTH),
  ),
});
export type MeshIdentityProofRequest = typeof MeshIdentityProofRequest.Type;

export const MeshIdentityProof = Schema.Struct({
  environmentId: EnvironmentId,
  signature: TrimmedNonEmptyString,
});
export type MeshIdentityProof = typeof MeshIdentityProof.Type;
