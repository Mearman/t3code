import * as Schema from "effect/Schema";

import { AuthMcpClientAccess } from "./auth.ts";
import { EnvironmentId, TrimmedNonEmptyString } from "./baseSchemas.ts";

/**
 * Another environment this one heard announce itself on a network they share. It is not trusted:
 * nothing here reaches it, and it reaches nothing here, until the user links it with a pairing code
 * from that environment. The fingerprint names the identity key that signed the announcement, for
 * the user to compare with the one that environment shows.
 */
export const DiscoveredEnvironment = Schema.Struct({
  environmentId: EnvironmentId,
  label: Schema.String,
  fingerprint: TrimmedNonEmptyString,
  /** Addresses it says it serves at, as it announced them. */
  urls: Schema.Array(TrimmedNonEmptyString),
  firstSeenAt: Schema.DateTimeUtc,
  lastSeenAt: Schema.DateTimeUtc,
});
export type DiscoveredEnvironment = typeof DiscoveredEnvironment.Type;

/** Trusting a discovered environment: linking it, through the addresses it announced. */
export const PeerLinkTrustDiscoveredInput = Schema.Struct({
  environmentId: EnvironmentId,
  /**
   * The fingerprint the user approved. Linking refuses an environment that answers with another
   * identity, so what the user compared is what gets linked.
   */
  fingerprint: TrimmedNonEmptyString,
  /** A pairing code from that environment (`t3 pair` there, or its Connections settings). */
  pairingCode: TrimmedNonEmptyString,
  access: AuthMcpClientAccess,
});
export type PeerLinkTrustDiscoveredInput = typeof PeerLinkTrustDiscoveredInput.Type;
