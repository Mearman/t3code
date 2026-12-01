import {
  AuthMcpClientAccess,
  AuthMcpRegistrationError,
  AuthMcpTokenError,
  EnvironmentHttpApi,
  EnvironmentId,
  type ExecutionEnvironmentCapabilities,
  type ExecutionEnvironmentDescriptor,
  MCP_PEER_LINK_SOFTWARE_ID,
  type PeerLink,
  type PeerLinkCreateInput,
  PeerLinkError,
  type PeerLinkName,
  containsControlCharacters,
  printableText,
  type PeerLinkSummary,
} from "@t3tools/contracts";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import * as Cause from "effect/Cause";
import * as Context from "effect/Context";
import * as Digest from "effect/crypto/Digest";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Base64Url from "effect/encoding/Base64Url";
import * as Hex from "effect/encoding/Hex";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Predicate from "effect/Predicate";
import * as Redacted from "effect/Redacted";
import * as Result from "effect/Result";
import * as Schedule from "effect/Schedule";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientError from "effect/http/HttpClientError";
import * as HttpApi from "effect/http-api/HttpApi";
import * as HttpApiClient from "effect/http-api/HttpApiClient";
import { isLocalLoopbackHost, isTailnetHost } from "@t3tools/shared/hostClassification";
import { meshOriginFingerprint, meshOriginFor } from "@t3tools/shared/mesh/origin";
import * as MeshChannels from "../mesh/MeshChannels.ts";
import type { MeshRouteEntry } from "../mesh/MeshChannels.ts";
import {
  decodeMeshIdentityKey,
  MESH_IDENTITY_PROOF_NONCE_BYTES,
  meshIdentityFingerprint,
  meshIdentityFingerprintMatches,
  verifyMeshIdentityProof,
} from "@t3tools/shared/mesh/identity";

import * as ServerSecretStore from "../auth/ServerSecretStore.ts";
import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import * as ServerSettings from "../serverSettings.ts";
import { PRODUCT_NAME, UPSTREAM_PRODUCT_NAME } from "@t3tools/shared/productName";

const PeerHttpApi = HttpApi.make(EnvironmentHttpApi.identifier)
  .add(EnvironmentHttpApi.groups.metadata)
  .add(EnvironmentHttpApi.groups.meshIdentity)
  .add(EnvironmentHttpApi.groups.mcpOAuth)
  .annotateMerge(EnvironmentHttpApi.annotations);

/** The redirect registered for a link. Nothing ever listens there: the code comes back in the response. */
const LINK_REDIRECT_URI = "http://127.0.0.1/t3code-peer-link";
/**
 * How long a peer's descriptor or MCP handshake may take before a route counts
 * as unreachable. A tailnet or relayed route to a machine that is waking up takes longer.
 */
export const probeTimeout = (origin: string) =>
  isLocalLoopbackHost(new URL(origin).hostname) ? Duration.seconds(3) : Duration.seconds(10);
/** How long a listing waits on a link's addresses; a real call still gives a waking peer `probeTimeout`. */
const LIST_PROBE_TIMEOUT = Duration.seconds(3);

/** Node's TLS verification code in a failed request's cause chain, if any. */
export const certificateErrorCode = (error: unknown) => {
  let current = error;
  for (let depth = 0; depth < 6 && Predicate.isObject(current); depth++) {
    if (
      Predicate.hasProperty(current, "code") &&
      typeof current.code === "string" &&
      /CERT|SELF_SIGNED|UNABLE_TO_(GET|VERIFY)|INVALID_(CA|PURPOSE)|PATH_LENGTH_EXCEEDED|HOSTNAME_MISMATCH/.test(
        current.code,
      )
    )
      return current.code;
    current = Predicate.hasProperty(current, "cause") ? current.cause : undefined;
  }
  return undefined;
};

/** A usable link: where to reach the peer and the token to send there. */
export interface ResolvedPeerLink {
  readonly link: PeerLink;
  /** The first address that answered as this peer. */
  readonly url: string;
  readonly token: string;
  /** What the peer said it can do when it answered. */
  readonly capabilities: ExecutionEnvironmentCapabilities;
}

/** A stored link, or a row with any column that does not decode, named by its raw id and label. */
export type StoredPeerLink =
  | { readonly _tag: "readable"; readonly link: PeerLink }
  | { readonly _tag: "unreadable"; readonly environmentId: string; readonly label: string };

/** A link resolved at the mesh origin of the identity its machine proved. */
export interface MeshResolvedPeerLink extends ResolvedPeerLink {
  readonly identity: MeshIdentity;
  /** Where its token is kept: a new link in the meantime keeps its token under another name. */
  readonly secretName: string;
}

/** A stored mesh identity key and what derives from it; undefined when it does not decode. */
export const meshIdentityOf = (encoded: string) => {
  const key = decodeMeshIdentityKey(encoded);
  if (key === undefined) return undefined;
  const fingerprint = meshIdentityFingerprint(key);
  return { encoded, key, fingerprint, origin: meshOriginFor(fingerprint) };
};
export type MeshIdentity = NonNullable<ReturnType<typeof meshIdentityOf>>;

/**
 * A link's addresses split into tunnels (loopback ones, forwarded to the machine) and the rest;
 * undefined when a stored address does not parse.
 */
export const linkAddresses = (urls: ReadonlyArray<string>) => {
  const tunnels: Array<string> = [];
  const others: Array<string> = [];
  for (const url of urls) {
    const parsed = URL.parse(url);
    if (parsed === null) return undefined;
    (isLocalLoopbackHost(parsed.hostname) ? tunnels : others).push(url);
  }
  return { tunnels, others };
};

/** Where a link reaches its machine once on the mesh: its mesh origin, then every non-tunnel. */
const meshRouteUrls = (
  addresses: NonNullable<ReturnType<typeof linkAddresses>>,
  origin: string,
) => [origin, ...addresses.others.filter((url) => url !== origin)];

/** What a link's session is called in the peer's Connections, before this environment's label. */
const LINK_CLIENT_NAME_PREFIX = `${PRODUCT_NAME} · `;
// A peer built under upstream's name still labels its links this way.
const UPSTREAM_LINK_CLIENT_NAME_PREFIX = `${UPSTREAM_PRODUCT_NAME} · `;

/** A link session's label without the prefix either side's build puts before the label. */
export function linkClientVia(label: string): string {
  for (const prefix of [LINK_CLIENT_NAME_PREFIX, UPSTREAM_LINK_CLIENT_NAME_PREFIX]) {
    if (label.startsWith(prefix)) return label.slice(prefix.length);
  }
  return label;
}

export const LINKED_ENVIRONMENTS_OFF =
  "Linked environments is off on this machine. Turn it on in Settings → Labs.";

/**
 * Links from this environment to others. Linking signs this environment in to
 * the peer's `/mcp` as an outside agent with a pairing code from the peer, the
 * same MCP OAuth flow an outside agent uses, without a browser. The peer's
 * session token is kept in the server secret store; the table keeps the rest.
 */
export class PeerLinks extends Context.Service<
  PeerLinks,
  {
    /** Whether the Linked environments beta (Settings → Labs) is on here. */
    readonly enabled: Effect.Effect<boolean>;
    readonly link: (input: PeerLinkCreateInput) => Effect.Effect<PeerLink, PeerLinkError>;
    /**
     * Links like `link`, except that a machine whose link has not expired is
     * left as it is, with its pairing code unused.
     */
    readonly linkUnlessLinked: (
      input: PeerLinkCreateInput,
    ) => Effect.Effect<{ readonly link: PeerLink; readonly alreadyLinked: boolean }, PeerLinkError>;
    readonly list: Effect.Effect<ReadonlyArray<PeerLinkSummary>, PeerLinkError>;
    /** The unexpired links' names, from what is stored, without asking any peer. */
    readonly names: Effect.Effect<ReadonlyArray<PeerLinkName>, PeerLinkError>;
    /**
     * Every stored link, expired ones too, without asking any machine. A row with any column that
     * does not decode is listed by its raw id and label alone, so one bad row hides no other link.
     */
    readonly stored: Effect.Effect<ReadonlyArray<StoredPeerLink>, PeerLinkError>;
    /** The stored link, without asking the peer whether it answers. */
    readonly get: (
      environmentId: EnvironmentId,
    ) => Effect.Effect<Option.Option<PeerLink>, PeerLinkError>;
    /** Forgets the link here, then asks the peer to end the link's session. */
    readonly unlink: (
      environmentId: EnvironmentId,
    ) => Effect.Effect<{ readonly removed: boolean; readonly endedThere: boolean }, PeerLinkError>;
    /** An address that answers as the linked peer, with its token, ready to call. */
    readonly resolve: (
      environmentId: EnvironmentId,
    ) => Effect.Effect<ResolvedPeerLink, PeerLinkError>;
    /** Records the outcome of a call, so listing shows whether the peer answered last time. */
    readonly recordOutcome: (
      environmentId: EnvironmentId,
      outcome: { readonly error: string | null },
    ) => Effect.Effect<void>;
    /**
     * Keeps where discovery heard a linked machine with its approved key, so its link reaches it
     * there through the mesh channel even once discovery is off or no longer hears it.
     */
    readonly recordMeshAddresses: (route: MeshRouteEntry) => Effect.Effect<void>;
    /**
     * The mesh identity key of the linked machine: the one stored on its link, or else the one the
     * machine proves now over the link's loopback tunnel addresses, never its others, which anyone
     * on that network could answer at. No credential is sent for it.
     */
    readonly linkIdentity: (environmentId: EnvironmentId) => Effect.Effect<string, PeerLinkError>;
    /**
     * The link ready to call at the mesh origin of `identityKey`, from `linkIdentity`, once the
     * machine answered there as itself. Nothing about the link is changed.
     */
    readonly resolveAtMesh: (
      environmentId: EnvironmentId,
      identity: MeshIdentity,
    ) => Effect.Effect<MeshResolvedPeerLink, PeerLinkError>;
    /**
     * Moves a link resolved by `resolveAtMesh` onto its mesh origin, dropping its tunnel addresses
     * and keeping its token, access and dates. Refused with `unknown_link` if the link was changed,
     * linked again, unlinked or pinned to another key since it was resolved, or its stored addresses
     * do not parse; `storage` if the write failed.
     */
    readonly adoptMeshRoute: (
      resolved: MeshResolvedPeerLink,
    ) => Effect.Effect<PeerLink, PeerLinkError>;
    /** Records a later end the peer gives the link's session: using a link renews it there. */
    readonly recordExpiry: (
      environmentId: EnvironmentId,
      expiresAt: DateTime.Utc,
    ) => Effect.Effect<void>;
  }
>()("t3/peer/PeerLinks") {}

interface PeerLinkRow {
  /** The table's text primary key allows NULL, which only damage puts there. */
  readonly environment_id: string | null;
  readonly secret_name: string;
  readonly label: string;
  readonly urls_json: string;
  readonly access: string;
  readonly linked_at: string;
  readonly expires_at: string;
  readonly last_reached_at: string | null;
  readonly last_error: string | null;
  readonly fenced: number;
  readonly mesh_identity_key: string | null;
  readonly mesh_urls_json: string | null;
}

const decodeUrls = Schema.decodeUnknownEffect(Schema.fromJsonString(Schema.Array(Schema.String)));
const encodeUrls = Schema.encodeEffect(Schema.fromJsonString(Schema.Array(Schema.String)));
const decodeAccess = Schema.decodeUnknownEffect(AuthMcpClientAccess);
const decodeStoredId = Schema.decodeUnknownEffect(
  Schema.String.check(Schema.isTrimmed(), Schema.isNonEmpty()),
);
/** A stored environment id exactly as its row holds it, failing as a typed error on one that is NULL, blank or padded: decoding a padded id would trim it into the name of a row that does not exist. */
const decodeStoredEnvironmentId = (stored: string | null) =>
  decodeStoredId(stored).pipe(Effect.map((id) => EnvironmentId.make(id)));
/** What a link whose row holds no id at all is called. */
const UNNAMED_LINK_ID = "(no environment id)";
/** A stored timestamp, failing as a typed error rather than throwing when it does not parse. */
const decodeDate = (text: string) => Effect.fromOption(DateTime.make(text));

/** Fails with a fixed storage error that keeps its cause; the log gets the details. */
const failStorage = (cause: unknown) =>
  Effect.logWarning("Peer link storage failed", cause).pipe(
    Effect.andThen(
      Effect.fail(
        new PeerLinkError({
          reason: "storage",
          message:
            "Linked environments could not be read or saved here. The server log has details.",
          cause,
        }),
      ),
    ),
  );

/**
 * The base URL a peer is reached at, normalised to its origin. The pairing
 * code and then the link's token travel to it, so plain http is accepted only
 * where the network already encrypts: this machine, a Tailscale address, or a
 * mesh origin, which only the encrypted channel to its identity reaches.
 */
const peerOrigin = (url: string) => {
  if (meshOriginFingerprint(url) !== undefined) return Effect.succeed(new URL(url).origin);
  const parsed = URL.parse(url);
  if (parsed === null || (parsed.protocol !== "https:" && parsed.protocol !== "http:")) {
    return Effect.fail(
      new PeerLinkError({
        reason: "unreachable",
        // Never the address as given: it may hold a username, password or query.
        message: "That address is not an http or https address.",
      }),
    );
  }
  if (
    parsed.protocol === "http:" &&
    !isLocalLoopbackHost(parsed.hostname) &&
    // Kept while machines that are never heard cannot link through the channel (issue 89).
    !isTailnetHost(parsed.hostname)
  ) {
    return Effect.fail(
      new PeerLinkError({
        reason: "unreachable",
        message: `${parsed.origin} is plain http, which would send the link's credentials unencrypted. Use its https address, or its Tailscale address.`,
      }),
    );
  }
  return Effect.succeed(parsed.origin);
};

/** The system error under a failed connection, such as ECONNREFUSED or ENOTFOUND. */
const connectionCode = (cause: unknown) =>
  [cause, Predicate.hasProperty(cause, "cause") ? cause.cause : undefined]
    .map((error) => (Predicate.hasProperty(error, "code") ? error.code : undefined))
    .find(Predicate.isString);

/** Why `origin` did not answer as T3 Code, short enough for a toast. Never echoes a body. */
const probeFailure = (
  origin: string,
  error: HttpClientError.HttpClientError | Schema.SchemaError | Cause.TimeoutError,
  timeout: Duration.Duration,
) => {
  const unreachable = (message: string) => new PeerLinkError({ reason: "unreachable", message });
  const certificate = certificateErrorCode(error);
  if (certificate !== undefined) {
    return unreachable(`${origin} presented a certificate this machine rejected (${certificate}).`);
  }
  if (Cause.isTimeoutError(error)) {
    return unreachable(`${origin} did not answer within ${Duration.toSeconds(timeout)} seconds.`);
  }
  if (HttpClientError.isHttpClientError(error) && error.reason._tag === "TransportError") {
    const code = connectionCode(error.reason.cause);
    return unreachable(
      code === undefined ? `${origin} did not answer.` : `${origin} did not answer (${code}).`,
    );
  }
  return new PeerLinkError({
    reason: "not_a_t3_environment",
    message: `${origin} answered, but not as a T3 Code environment this version understands.`,
  });
};

const normalisedFingerprint = (fingerprint: string) =>
  fingerprint.replace(/[\s-]/gu, "").toUpperCase();

/** Whether a host is this machine's own loopback. Tests serve their peers there, so they narrow it. */
export const LoopbackHost = Context.Reference<(host: string) => boolean>(
  "t3/peer/PeerLinks/LoopbackHost",
  { defaultValue: () => isLocalLoopbackHost },
);

/** The mesh identity key a descriptor names, when its fingerprint is the one the user approved. */
const approvedIdentityKey = (
  peer: { readonly capabilities: ExecutionEnvironmentCapabilities },
  fingerprint: string,
) => {
  const encoded = peer.capabilities.meshIdentityKey;
  const key = encoded === undefined ? undefined : decodeMeshIdentityKey(encoded);
  return key !== undefined && meshIdentityFingerprintMatches(key, fingerprint) ? key : undefined;
};

const identityRefused = (origin: string, label: string) =>
  new PeerLinkError({
    reason: "unreachable",
    message: `${origin} answered as ${printableText(label)}, but not with the identity you approved, so nothing was sent there.`,
  });

/** The fingerprint of a stored key, for messages; the key's own text when it does not decode. */
const fingerprintOf = (encoded: string) =>
  meshIdentityOf(encoded)?.fingerprint ?? printableText(encoded);

/** Whether a peer holds a linked agent to its limits and keeps its work within its link. */
const linkLimitsHold = (peer: { readonly capabilities: ExecutionEnvironmentCapabilities }) =>
  peer.capabilities.mcpModeLimitHeader === true && peer.capabilities.linkFence === true;

const make = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  const secrets = yield* ServerSecretStore.ServerSecretStore;
  const random = yield* SecureRandom.SecureRandom;
  const digest = yield* Digest.Digest;
  const httpClient = yield* HttpClient.HttpClient;
  const environment = yield* ServerEnvironment.ServerEnvironment;
  const serverSettings = yield* ServerSettings.ServerSettingsService;
  const isOwnLoopback = yield* LoopbackHost;
  const channels = yield* MeshChannels.MeshChannels;
  const enabled = serverSettings.getSettings.pipe(
    Effect.map((settings) => settings.linkedEnvironmentsEnabled),
    Effect.orElseSucceed(() => false),
  );

  /** A fresh name for one link's token; the row records it. */
  const newSecretName = random.randomBytes(16).pipe(
    Effect.map((bytes) => `peer-link-${Hex.encode(bytes)}`),
    Effect.orDie,
  );

  // Only the origin `peerOrigin` checked may receive a pairing code or token:
  // a redirect could forward them anywhere, including plain http.
  const peerHttpClient = HttpClient.transform(httpClient, (response) =>
    Effect.provideService(response, FetchHttpClient.RequestInit, { redirect: "manual" }),
  );

  const clientFor = (origin: string) =>
    HttpApiClient.make(PeerHttpApi, { baseUrl: origin }).pipe(
      Effect.provideService(HttpClient.HttpClient, peerHttpClient),
    );

  /** The environment answering at `origin`, or why nothing there answers as T3 Code. */
  const probe = (origin: string) => {
    const timeout = probeTimeout(origin);
    return clientFor(origin).pipe(
      Effect.flatMap((client) => client.metadata.descriptor()),
      // A brief network drop must not list a live peer as down; the timeout still bounds both
      // tries.
      Effect.retry({
        times: 1,
        schedule: Schedule.spaced("1 second"),
        while: (error) => certificateErrorCode(error) === undefined,
      }),
      Effect.timeout(timeout),
      // No cause: a decode error can carry the response body to the client.
      Effect.mapError((error) => probeFailure(origin, error, timeout)),
      // Its name is printed in terminals and messages here, so one that could act on them is
      // refused.
      Effect.filterOrFail(
        (descriptor) => !containsControlCharacters(descriptor.label),
        () =>
          new PeerLinkError({
            reason: "not_a_t3_environment",
            message: `${origin} answered with a name holding control characters, so it is not used.`,
          }),
      ),
    );
  };

  /**
   * The approved identity key, once the server at `origin` has signed a fresh nonce with its
   * private half. A descriptor's key is public, so naming it proves nothing on its own.
   */
  const provenIdentity = Effect.fn("PeerLinks.provenIdentity")(function* (
    origin: string,
    peer: ExecutionEnvironmentDescriptor,
    fingerprint: string,
  ) {
    const refused = identityRefused(origin, peer.label);
    const key = approvedIdentityKey(peer, fingerprint);
    if (key === undefined) return yield* refused;
    const nonce = yield* random.randomBytes(MESH_IDENTITY_PROOF_NONCE_BYTES).pipe(Effect.orDie);
    const proof = yield* clientFor(origin).pipe(
      Effect.flatMap((client) =>
        client.meshIdentity.proof({ payload: { nonce: Base64Url.encode(nonce), origin } }),
      ),
      Effect.timeout(probeTimeout(origin)),
      Effect.mapError(() => refused),
    );
    const proven =
      proof.environmentId === peer.environmentId &&
      verifyMeshIdentityProof({
        identityPublicKey: key,
        environmentId: peer.environmentId,
        nonce,
        origin,
        signature: proof.signature,
      });
    if (!proven) return yield* refused;
    return Base64Url.encode(key);
  });

  /** Whether `url` answers as `environmentId`, counting any failure as no. */
  const answersAs = Effect.fn("PeerLinks.answersAs")(function* (
    url: string,
    environmentId: EnvironmentId,
  ) {
    const found = yield* probe(url).pipe(Effect.option);
    return Option.filter(found, (peer) => peer.environmentId === environmentId);
  });

  /** Gives the channels the route a mesh link keeps, whether or not discovery hears it. */
  const rememberRoute = Effect.fn("PeerLinks.rememberRoute")(function* (
    environmentId: string | null,
    identityKey: string | null,
    urlsJson: string | null,
  ) {
    if (identityKey === null || urlsJson === null) return;
    const urls = yield* decodeUrls(urlsJson);
    if (urls.length === 0) return;
    yield* channels.remember({
      environmentId: yield* decodeStoredEnvironmentId(environmentId),
      identityKey,
      urls,
    });
  }, Effect.catch(failStorage));

  const toLink = Effect.fn("PeerLinks.toLink")(function* (row: PeerLinkRow) {
    yield* rememberRoute(row.environment_id, row.mesh_identity_key, row.mesh_urls_json);
    return {
      environmentId: yield* decodeStoredEnvironmentId(row.environment_id),
      label: row.label,
      urls: yield* decodeUrls(row.urls_json),
      access: yield* decodeAccess(row.access),
      linkedAt: yield* decodeDate(row.linked_at),
      // Its token predates link fencing, so the peer would not fence its work:
      // like an expired link, only a new pairing code brings it back.
      expiresAt: yield* decodeDate(row.fenced === 1 ? row.expires_at : row.linked_at),
      lastReachedAt: row.last_reached_at === null ? null : yield* decodeDate(row.last_reached_at),
      lastError: row.last_error,
      ...(row.mesh_identity_key === null ? {} : { meshIdentityKey: row.mesh_identity_key }),
    } satisfies PeerLink;
  }, Effect.catch(failStorage));

  // The approved key lives in the fork's own table, so an upstream rebuild of the link table keeps
  // it.
  const readRows = sql<PeerLinkRow>`
    SELECT link.*, identity.mesh_identity_key, identity.mesh_urls_json
    FROM peer_environment_links AS link
    LEFT JOIN fork_peer_link_mesh_identity AS identity USING (environment_id)
    ORDER BY link.label, link.environment_id
  `.pipe(NodeSqliteClient.readOnly, Effect.catch(failStorage));

  const readRow = (environmentId: EnvironmentId) =>
    sql<PeerLinkRow>`
      SELECT link.*, identity.mesh_identity_key, identity.mesh_urls_json
      FROM peer_environment_links AS link
      LEFT JOIN fork_peer_link_mesh_identity AS identity USING (environment_id)
      WHERE link.environment_id = ${environmentId}
    `.pipe(
      NodeSqliteClient.readOnly,
      Effect.catch(failStorage),
      Effect.map((rows) => Option.fromNullishOr(rows[0])),
    );

  /** Signs in to the peer's `/mcp` with a pairing code: register, decide, exchange. */
  const signIn = Effect.fn("PeerLinks.signIn")(
    function* (origin: string, input: PeerLinkCreateInput, clientName: string) {
      const client = yield* clientFor(origin);
      // Only the peer's own refusals are rejections. A dropped connection or
      // an answer this version cannot read is classified below.
      const registered = yield* client.mcpOAuth
        .register({
          payload: {
            client_name: clientName,
            redirect_uris: [LINK_REDIRECT_URI],
            software_id: MCP_PEER_LINK_SOFTWARE_ID,
          },
        })
        .pipe(
          // A plain Schema.Error has no tag to catch by.
          Effect.catchIf(Schema.is(AuthMcpRegistrationError), (error) =>
            Effect.fail(
              new PeerLinkError({
                reason: "pairing_rejected",
                message: `The peer refused to register this environment: ${error.message}`,
              }),
            ),
          ),
        );
      const verifier = Base64Url.encode(yield* random.randomBytes(32));
      const challenge = Base64Url.encode(
        yield* digest.digest(Digest.sha256, new TextEncoder().encode(verifier)).pipe(Effect.orDie),
      );
      const state = Base64Url.encode(yield* random.randomBytes(16));
      const resource = `${origin}/mcp`;
      const decided = yield* client.mcpOAuth
        .decision({
          headers: {},
          payload: {
            authorization: {
              response_type: "code",
              client_id: registered.client_id,
              redirect_uri: LINK_REDIRECT_URI,
              code_challenge: challenge,
              code_challenge_method: "S256",
              state: Redacted.make(state),
              resource,
            },
            decision: { _tag: "pairing-code", access: input.access, code: input.pairingCode },
          },
        })
        .pipe(
          Effect.catchTags({
            AuthMcpApprovalError: (error) =>
              Effect.fail(
                new PeerLinkError({ reason: "pairing_rejected", message: error.message }),
              ),
          }),
        );
      const redirect = URL.parse(decided.redirectTo);
      if (redirect === null) {
        return yield* new PeerLinkError({
          reason: "incompatible",
          message: `${origin} answered the sign-in with an address this version cannot read. Update both environments.`,
        });
      }
      const code = redirect.searchParams.get("code");
      if (code === null || redirect.searchParams.get("state") !== state) {
        return yield* new PeerLinkError({
          reason: "pairing_rejected",
          message:
            redirect.searchParams.get("error_description") ??
            "The peer did not approve the link. Check the pairing code and try again.",
        });
      }
      return yield* client.mcpOAuth
        .token({
          payload: {
            grant_type: "authorization_code",
            code: Redacted.make(code),
            redirect_uri: LINK_REDIRECT_URI,
            client_id: registered.client_id,
            code_verifier: Redacted.make(verifier),
            resource,
          },
        })
        .pipe(
          Effect.catchIf(Schema.is(AuthMcpTokenError), (error) =>
            Effect.fail(
              new PeerLinkError({
                reason: "pairing_rejected",
                message: `The peer refused the sign-in: ${error.message}`,
              }),
            ),
          ),
        );
    },
    (effect, origin) =>
      effect.pipe(
        // Endpoint errors are mapped above; what is left is the transport or an
        // answer this version cannot decode.
        Effect.catchTags({
          SchemaError: (cause) =>
            Effect.fail(
              new PeerLinkError({
                reason: "incompatible",
                message: `${origin} answered in a shape this version does not understand. Update both environments.`,
                cause,
              }),
            ),
          HttpClientError: (cause) =>
            Effect.fail(
              new PeerLinkError({
                reason: "unreachable",
                message: `${origin} stopped answering while linking.`,
                cause,
              }),
            ),
        }),
      ),
  );

  /**
   * The addresses that answer as `environmentId`, in the order given, with
   * what the first one answered. Addresses this environment would not send
   * credentials to are skipped; when none answers as it, the failure says why
   * for each.
   */
  const answeringAs = Effect.fn("PeerLinks.answeringAs")(function* (
    urls: ReadonlyArray<string>,
    environmentId: EnvironmentId,
    name: string,
    fingerprint: string | undefined,
  ) {
    const checked = yield* Effect.forEach(
      urls,
      (url) =>
        Effect.gen(function* () {
          const origin = yield* peerOrigin(url);
          // Loopback is this machine, where anything may answer as the one picked.
          if (isOwnLoopback(new URL(origin).hostname)) {
            return yield* new PeerLinkError({
              reason: "unreachable",
              message: `${origin} is this machine, not ${name}.`,
            });
          }
          const descriptor = yield* probe(origin);
          if (descriptor.environmentId !== environmentId) {
            return yield* new PeerLinkError({
              reason: "unreachable",
              message: `${origin} answered as another environment, ${printableText(descriptor.label)}.`,
              answeredAs: descriptor.label,
            });
          }
          const identityKey =
            fingerprint === undefined
              ? undefined
              : yield* provenIdentity(origin, descriptor, fingerprint);
          return { origin, descriptor, identityKey };
        }).pipe(Effect.result),
      { concurrency: "unbounded" },
    );
    const matching = checked.flatMap((result) =>
      Result.isSuccess(result) ? [result.success] : [],
    );
    const first = matching[0];
    if (first === undefined) {
      const failures = checked.flatMap((result) =>
        Result.isFailure(result) ? [result.failure] : [],
      );
      const answeredAs = failures.find((failure) => failure.answeredAs !== undefined)?.answeredAs;
      return yield* new PeerLinkError({
        reason: "unreachable",
        message: `This environment could not reach ${name}: ${failures.map((failure) => failure.message).join(" ")}`,
        ...(answeredAs === undefined ? {} : { answeredAs }),
      });
    }
    // Each address is kept once, even when two spellings share an origin.
    const origins = [...new Set(matching.map((found) => found.origin))];
    return {
      primary: first.origin,
      peer: first.descriptor,
      origins,
      identityKey: first.identityKey,
    };
  });

  /** The peer at `url`, with every address checked for credentials first. */
  const answeringAt = Effect.fn("PeerLinks.answeringAt")(function* (
    urls: ReadonlyArray<string>,
    fingerprint: string | undefined,
  ) {
    const origins = yield* Effect.forEach(urls, peerOrigin);
    const primary = origins[0]!;
    const peer = yield* probe(primary);
    const identityKey =
      fingerprint === undefined ? undefined : yield* provenIdentity(primary, peer, fingerprint);
    return { primary, peer, origins, identityKey };
  });

  const linkWith = Effect.fn("PeerLinks.link")(function* (
    input: PeerLinkCreateInput,
    keepLinked: boolean,
  ) {
    if (!(yield* enabled)) {
      return yield* new PeerLinkError({ reason: "disabled", message: LINKED_ENVIRONMENTS_OFF });
    }
    const urls = [input.url, ...(input.alternateUrls ?? [])];
    // A mesh origin names its identity, so it links only at that identity: never at an approved
    // fingerprint the channel did not reach, where a relay could answer the proof for it.
    const unpinned = urls.some((url) => {
      const named = meshOriginFingerprint(url);
      return (
        named !== undefined &&
        (input.expectedFingerprint === undefined ||
          normalisedFingerprint(input.expectedFingerprint) !== normalisedFingerprint(named))
      );
    });
    if (unpinned) {
      return yield* new PeerLinkError({
        reason: "pairing_rejected",
        message:
          "A mesh address is linked only at the identity it names; trust the discovered machine instead.",
      });
    }
    // The user picked a machine: link through the addresses that answer as
    // it, so one that now answers as another never receives the pairing code.
    const { primary, peer, origins, identityKey } =
      input.expectedEnvironmentId === undefined
        ? yield* answeringAt(urls, input.expectedFingerprint)
        : yield* answeringAs(
            urls,
            input.expectedEnvironmentId,
            input.expectedLabel ?? input.expectedEnvironmentId,
            input.expectedFingerprint,
          );
    const row = yield* readRow(peer.environmentId);
    const stored = Option.isSome(row) ? yield* toLink(row.value) : undefined;
    const current =
      stored !== undefined && DateTime.isGreaterThan(stored.expiresAt, yield* DateTime.now)
        ? stored
        : undefined;
    if (keepLinked && current !== undefined) return { link: current, alreadyLinked: true };
    // Anything can answer as a linked machine, so an address alone renews its
    // link only where the link already reaches it, and never moves it.
    if (
      input.expectedEnvironmentId === undefined &&
      current !== undefined &&
      !current.urls.includes(primary)
    ) {
      return yield* new PeerLinkError({
        reason: "pairing_rejected",
        message: `${primary} answers as ${current.label}, which is already linked at another address. If ${current.label} moved, forget that link first.`,
      });
    }
    const self = yield* environment.getDescriptor;
    if (peer.environmentId === self.environmentId) {
      return yield* new PeerLinkError({
        reason: "self",
        message: "That address is this environment.",
      });
    }
    if (!linkLimitsHold(peer)) {
      return yield* new PeerLinkError({
        reason: "incompatible",
        message: `${peer.label} runs a T3 Code version that cannot keep a linked agent's limits. Update it, then link again.`,
      });
    }
    // A new key for a machine already approved is surfaced, never taken: unlinking and linking
    // again is how the user accepts it. Checked before the pairing code is sent.
    const approvedKey = stored?.meshIdentityKey;
    if (identityKey !== undefined && approvedKey !== undefined && identityKey !== approvedKey) {
      return yield* new PeerLinkError({
        reason: "identity_changed",
        message: `${printableText(peer.label)} now proves the identity ${fingerprintOf(identityKey)}, not ${fingerprintOf(approvedKey)} approved for its link, so nothing was sent. If it was reinstalled, forget its link and trust it again.`,
      });
    }
    const issued = yield* signIn(primary, input, `${LINK_CLIENT_NAME_PREFIX}${self.label}`);
    // A link through the channel keeps every address known for its machine when it links, heard or
    // remembered, not only the one that answered: each is in the machine's own signed statement,
    // and one that failed now is how the link recovers after the network changes.
    const meshFingerprint = meshOriginFingerprint(primary);
    const meshUrls =
      meshFingerprint === undefined ? [] : yield* channels.addressesOf(meshFingerprint);
    const meshUrlsJson = yield* encodeUrls(meshUrls).pipe(Effect.catch(failStorage));
    const now = yield* DateTime.now;
    const pinnedKey = identityKey ?? approvedKey;
    const linked: PeerLink = {
      environmentId: peer.environmentId,
      label: peer.label,
      urls: origins,
      access: input.access,
      linkedAt: now,
      expiresAt: DateTime.add(now, { seconds: issued.expires_in }),
      lastReachedAt: now,
      lastError: null,
      ...(pinnedKey === undefined ? {} : { meshIdentityKey: pinnedKey }),
    };
    // The token goes under a name of its own before the row points at it,
    // so the row and its token are replaced together.
    const secretName = yield* newSecretName;
    yield* secrets
      .set(secretName, new TextEncoder().encode(issued.access_token))
      .pipe(Effect.catch(failStorage));
    // A token no row names could never be removed. The link row and its approved key commit
    // together, so a failure leaves neither; the token is then removed and its session ended.
    const previous = yield* Effect.gen(function* () {
      const urlsJson = yield* encodeUrls(origins).pipe(Effect.catch(failStorage));
      const previous = yield* readRow(peer.environmentId);
      yield* sql`
        INSERT INTO peer_environment_links (
          environment_id, secret_name, label, urls_json, access, linked_at, expires_at,
          last_reached_at, last_error, fenced
        ) VALUES (
          ${linked.environmentId}, ${secretName}, ${linked.label}, ${urlsJson}, ${linked.access},
          ${DateTime.formatIso(linked.linkedAt)}, ${DateTime.formatIso(linked.expiresAt)},
          ${DateTime.formatIso(now)}, NULL, 1
        )
        ON CONFLICT (environment_id) DO UPDATE SET
          secret_name = excluded.secret_name,
          fenced = excluded.fenced,
          label = excluded.label,
          urls_json = excluded.urls_json,
          access = excluded.access,
          linked_at = excluded.linked_at,
          expires_at = excluded.expires_at,
          last_reached_at = excluded.last_reached_at,
          last_error = NULL
      `.pipe(Effect.catch(failStorage));
      // A renewal at a known address proves no key, so it leaves the approved one as it is.
      if (identityKey !== undefined) {
        yield* sql`
          INSERT INTO fork_peer_link_mesh_identity (environment_id, mesh_identity_key, mesh_urls_json)
          VALUES (${linked.environmentId}, ${identityKey}, ${meshUrlsJson})
          ON CONFLICT (environment_id) DO UPDATE SET
            mesh_identity_key = excluded.mesh_identity_key,
            mesh_urls_json = excluded.mesh_urls_json
        `.pipe(Effect.catch(failStorage));
      }
      return previous;
    }).pipe(
      sql.withTransaction,
      Effect.catchTags({ SqlError: failStorage }),
      Effect.onError(() =>
        secrets.remove(secretName).pipe(
          Effect.ignore,
          Effect.andThen(
            encodeUrls(origins).pipe(
              Effect.flatMap((urlsJson) =>
                revokeAtPeer(peer.environmentId, urlsJson, issued.access_token),
              ),
              Effect.ignore,
            ),
          ),
        ),
      ),
    );
    // Linking again replaces the old token. A racing link may leave its own
    // behind; it is unused either way.
    if (Option.isSome(previous) && previous.value.secret_name !== secretName) {
      yield* secrets.remove(previous.value.secret_name).pipe(Effect.ignore);
    }
    return { link: linked, alreadyLinked: false };
  });

  const link: PeerLinks["Service"]["link"] = (input) =>
    linkWith(input, false).pipe(Effect.map((result) => result.link));
  const linkUnlessLinked: PeerLinks["Service"]["linkUnlessLinked"] = (input) =>
    linkWith(input, true);

  /** A peer's label follows its machine name, so the link takes the one its own address answers with. */
  const withLabel = (link: PeerLink, label: string) =>
    label === link.label
      ? Effect.succeed(link)
      : sql`
          UPDATE peer_environment_links SET label = ${label}
          WHERE environment_id = ${link.environmentId}
        `.pipe(Effect.ignoreCause({ log: true }), Effect.as({ ...link, label }));

  const statusOf = Effect.fn("PeerLinks.statusOf")(function* (
    link: PeerLink,
    now: DateTime.Utc,
  ): Effect.fn.Return<PeerLinkSummary> {
    if (DateTime.isLessThanOrEqualTo(link.expiresAt, now)) return { ...link, status: "expired" };
    // A race over no addresses never settles.
    if (link.urls.length === 0) return { ...link, status: "unreachable" };
    const answered = yield* Effect.raceAll(
      link.urls.map((url) =>
        answersAs(url, link.environmentId).pipe(Effect.flatMap(Effect.fromOption)),
      ),
    ).pipe(Effect.timeoutOption(LIST_PROBE_TIMEOUT), Effect.orElseSucceed(Option.none));
    if (Option.isNone(answered)) return { ...link, status: "unreachable" };
    return { ...(yield* withLabel(link, answered.value.label)), status: "reachable" };
  });

  const list: PeerLinks["Service"]["list"] = Effect.gen(function* () {
    const links = yield* Effect.forEach(yield* readRows, toLink);
    const now = yield* DateTime.now;
    return yield* Effect.forEach(links, (link) => statusOf(link, now), {
      concurrency: "unbounded",
    });
  });

  const stored: PeerLinks["Service"]["stored"] = Effect.suspend(() => readRows).pipe(
    Effect.flatMap((rows) =>
      Effect.forEach(rows, (row) =>
        toLink(row).pipe(
          Effect.match({
            onSuccess: (link): StoredPeerLink => ({ _tag: "readable", link }),
            onFailure: (): StoredPeerLink => ({
              _tag: "unreadable",
              environmentId: row.environment_id ?? UNNAMED_LINK_ID,
              label: row.label,
            }),
          }),
        ),
      ),
    ),
  );

  const names: PeerLinks["Service"]["names"] = Effect.gen(function* () {
    const links = yield* Effect.forEach(yield* readRows, toLink);
    const now = yield* DateTime.now;
    return links.flatMap((link) =>
      DateTime.isGreaterThan(link.expiresAt, now)
        ? [{ environmentId: link.environmentId, label: link.label }]
        : [],
    );
  });

  const get: PeerLinks["Service"]["get"] = (environmentId) =>
    readRow(environmentId).pipe(
      Effect.flatMap(
        Option.match({
          onNone: () => Effect.succeedNone,
          onSome: (row) => Effect.asSome(toLink(row)),
        }),
      ),
    );

  /** Best effort: a peer that is gone or too old to revoke lets its session expire instead. */
  const revokeAtPeer = Effect.fn("PeerLinks.revokeAtPeer")(
    function* (environmentId: EnvironmentId, urlsJson: string, token: string) {
      const urls = yield* decodeUrls(urlsJson);
      // A race over no addresses never settles.
      if (urls.length === 0) return false;
      yield* Effect.raceAll(
        urls.map((url) =>
          // An address can change hands after linking; only the linked peer may see the token.
          answersAs(url, environmentId).pipe(
            Effect.flatMap(Effect.fromOption),
            Effect.andThen(clientFor(url)),
            Effect.flatMap((client) =>
              client.mcpOAuth
                .revoke({ payload: { token: Redacted.make(token) } })
                .pipe(Effect.timeout(probeTimeout(url))),
            ),
          ),
        ),
      );
      return true;
    },
    Effect.catchCause((cause) =>
      Effect.logDebug("The unlinked peer did not revoke the link's session", { cause }).pipe(
        Effect.as(false),
      ),
    ),
  );

  const unlink: PeerLinks["Service"]["unlink"] = Effect.fn("PeerLinks.unlink")(
    function* (environmentId) {
      // The row and its approved key go together, so a failure keeps the link whole.
      const deleted = yield* Effect.gen(function* () {
        const rows = yield* sql<{ secret_name: string; urls_json: string }>`
          DELETE FROM peer_environment_links WHERE environment_id = ${environmentId}
          RETURNING secret_name, urls_json
        `;
        const identities = yield* sql<{ mesh_identity_key: string; mesh_urls_json: string }>`
          DELETE FROM fork_peer_link_mesh_identity WHERE environment_id = ${environmentId}
          RETURNING mesh_identity_key, mesh_urls_json
        `;
        return { rows, identity: identities[0] };
      }).pipe(sql.withTransaction, Effect.catch(failStorage));
      // A mesh link's session is ended through the channel, so its route lasts until then.
      const identity = deleted.identity;
      if (identity !== undefined) {
        yield* rememberRoute(environmentId, identity.mesh_identity_key, identity.mesh_urls_json);
      }
      let endedThere = false;
      for (const row of deleted.rows) {
        // Unreadable only skips the revocation; the secret is still removed below.
        const token = yield* secrets
          .get(row.secret_name)
          .pipe(
            Effect.catch((cause) =>
              Effect.logWarning("Could not read the unlinked peer's token", { cause }).pipe(
                Effect.as(Option.none()),
              ),
            ),
          );
        yield* secrets.remove(row.secret_name).pipe(Effect.catch(failStorage));
        if (Option.isSome(token)) {
          endedThere = yield* revokeAtPeer(
            environmentId,
            row.urls_json,
            new TextDecoder().decode(token.value),
          );
        }
      }
      if (identity !== undefined) yield* channels.forget(identity.mesh_identity_key);
      return { removed: deleted.rows.length > 0, endedThere };
    },
  );

  /** A stored link that has not expired, with its token; `notLinked` says why when it is gone. */
  const usableLink = Effect.fn("PeerLinks.usableLink")(function* (
    environmentId: EnvironmentId,
    notLinked = `This environment is not linked to ${environmentId}.`,
  ) {
    const gone = new PeerLinkError({ reason: "unknown_link", message: notLinked });
    const row = yield* readRow(environmentId);
    if (Option.isNone(row)) return yield* gone;
    const link = yield* toLink(row.value);
    if (DateTime.isLessThanOrEqualTo(link.expiresAt, yield* DateTime.now)) {
      return yield* new PeerLinkError({
        reason: "expired",
        message: `The link to ${link.label} expired. Link it again with a new pairing code from ${link.label}.`,
      });
    }
    const stored = yield* secrets.get(row.value.secret_name).pipe(Effect.catch(failStorage));
    if (Option.isNone(stored)) {
      // An unlink between the two reads removes the row before its secret.
      if (Option.isNone(yield* readRow(environmentId))) return yield* gone;
      return yield* new PeerLinkError({
        reason: "unknown_link",
        message: `The link to ${link.label} lost its credential. Link it again.`,
      });
    }
    return {
      link,
      token: new TextDecoder().decode(stored.value),
      secretName: row.value.secret_name,
    };
  });

  const resolve: PeerLinks["Service"]["resolve"] = Effect.fn("PeerLinks.resolve")(
    function* (environmentId) {
      const { link, token } = yield* usableLink(
        environmentId,
        `This environment is not linked to ${environmentId}. t3_environment_links lists the linked ones.`,
      );
      // The token goes only to an address that still answers as this peer,
      // so one that now answers as another machine never receives it. The
      // addresses race, so a silent one never delays one that answers.
      const answered =
        link.urls.length === 0
          ? Option.none()
          : yield* Effect.raceAll(
              link.urls.map((url) =>
                answersAs(url, environmentId).pipe(
                  Effect.flatMap(Effect.fromOption),
                  Effect.map((peer) => ({ url, peer })),
                ),
              ),
            ).pipe(Effect.option);
      if (Option.isNone(answered)) {
        return yield* new PeerLinkError({
          reason: "unreachable",
          message: `${link.label} did not answer at ${link.urls.join(", ")}.`,
        });
      }
      const { url, peer } = answered.value;
      // A link made before the peer had to fence linked work, or a peer moved
      // back to such a version, would carry work past those limits.
      if (!linkLimitsHold(peer)) {
        return yield* new PeerLinkError({
          reason: "incompatible",
          message: `${link.label} runs a T3 Code version that cannot keep a linked agent's limits. Update it, then link again.`,
        });
      }
      return {
        link: yield* withLabel(link, peer.label),
        url,
        token,
        capabilities: peer.capabilities,
      };
    },
  );

  const linkIdentity: PeerLinks["Service"]["linkIdentity"] = Effect.fn("PeerLinks.linkIdentity")(
    function* (environmentId) {
      const { link } = yield* usableLink(environmentId);
      if (link.meshIdentityKey !== undefined) return link.meshIdentityKey;
      const unproven = new PeerLinkError({
        reason: "unreachable",
        message: `${printableText(link.label)} did not prove a mesh identity at its tunnel address.`,
      });
      // Only a tunnel is this machine's own route to the linked one; a race over none never settles.
      const addresses = linkAddresses(link.urls);
      if (addresses === undefined || addresses.tunnels.length === 0) return yield* unproven;
      const origins = addresses.tunnels.map((url) => new URL(url).origin);
      return yield* Effect.raceAll(
        origins.map((origin) =>
          Effect.gen(function* () {
            const peer = yield* probe(origin);
            const named = peer.capabilities.meshIdentityKey;
            const key = named === undefined ? undefined : decodeMeshIdentityKey(named);
            if (peer.environmentId !== environmentId || key === undefined) return yield* unproven;
            return yield* provenIdentity(origin, peer, meshIdentityFingerprint(key));
          }),
        ),
      ).pipe(Effect.mapError(() => unproven));
    },
  );

  const resolveAtMesh: PeerLinks["Service"]["resolveAtMesh"] = Effect.fn("PeerLinks.resolveAtMesh")(
    function* (environmentId, identity) {
      const { link, token, secretName } = yield* usableLink(environmentId);
      const { fingerprint, origin } = identity;
      const peer = yield* probe(origin);
      if (peer.environmentId !== environmentId) {
        return yield* new PeerLinkError({
          reason: "unreachable",
          message: `The identity ${fingerprint} answered as another environment, ${printableText(peer.label)}.`,
        });
      }
      // No second proof: a mesh origin is reached only through a channel that ends at that key.
      if (!linkLimitsHold(peer)) {
        return yield* new PeerLinkError({
          reason: "incompatible",
          message: `${link.label} runs a T3 Code version that cannot keep a linked agent's limits. Update it, then link again.`,
        });
      }
      return { link, url: origin, token, capabilities: peer.capabilities, identity, secretName };
    },
  );

  const adoptMeshRoute: PeerLinks["Service"]["adoptMeshRoute"] = Effect.fn(
    "PeerLinks.adoptMeshRoute",
  )(function* (resolved) {
    const { link, identity } = resolved;
    const identityKey = identity.encoded;
    const changed = new PeerLinkError({
      reason: "unknown_link",
      message: `The link to ${printableText(link.label)} was changed, linked again or unlinked while it was being checked, so this run did not move it.`,
    });
    const addresses = linkAddresses(link.urls);
    if (addresses === undefined) return yield* changed;
    const routeUrls = meshRouteUrls(addresses, identity.origin);
    const expectedJson = yield* encodeUrls(link.urls).pipe(Effect.catch(failStorage));
    const urlsJson = yield* encodeUrls(routeUrls).pipe(Effect.catch(failStorage));
    const meshUrls = yield* channels.addressesOf(identity.fingerprint);
    const meshUrlsJson = yield* encodeUrls(meshUrls).pipe(Effect.catch(failStorage));
    // Both rows change together or not at all, so a failure keeps the tunnel link whole.
    yield* Effect.gen(function* () {
      const moved = yield* sql<{ environment_id: string }>`
        UPDATE peer_environment_links SET urls_json = ${urlsJson}
        WHERE environment_id = ${link.environmentId}
          AND urls_json = ${expectedJson}
          AND linked_at = ${DateTime.formatIso(link.linkedAt)}
          AND secret_name = ${resolved.secretName}
          AND NOT EXISTS (
            SELECT 1 FROM fork_peer_link_mesh_identity
            WHERE environment_id = ${link.environmentId} AND mesh_identity_key != ${identityKey}
          )
        RETURNING environment_id
      `;
      if (moved.length === 0) return yield* changed;
      yield* sql`
        INSERT INTO fork_peer_link_mesh_identity (environment_id, mesh_identity_key, mesh_urls_json)
        VALUES (${link.environmentId}, ${identityKey}, ${meshUrlsJson})
        ON CONFLICT (environment_id) DO UPDATE SET mesh_urls_json = excluded.mesh_urls_json
      `;
    }).pipe(sql.withTransaction, Effect.catchTags({ SqlError: failStorage }));
    return { ...link, urls: routeUrls, meshIdentityKey: identityKey } satisfies PeerLink;
  });

  const recordOutcome: PeerLinks["Service"]["recordOutcome"] = (environmentId, outcome) =>
    DateTime.now.pipe(
      Effect.flatMap((now) =>
        outcome.error === null
          ? sql`
              UPDATE peer_environment_links
              SET last_reached_at = ${DateTime.formatIso(now)}, last_error = NULL
              WHERE environment_id = ${environmentId}
            `
          : sql`
              UPDATE peer_environment_links SET last_error = ${outcome.error}
              WHERE environment_id = ${environmentId}
            `,
      ),
      Effect.asVoid,
      Effect.ignoreCause({ log: true }),
    );

  const recordExpiry: PeerLinks["Service"]["recordExpiry"] = (environmentId, expiresAt) =>
    sql`
      UPDATE peer_environment_links SET expires_at = ${DateTime.formatIso(expiresAt)}
      WHERE environment_id = ${environmentId} AND expires_at < ${DateTime.formatIso(expiresAt)}
    `.pipe(Effect.asVoid, Effect.ignoreCause({ log: true }));

  const recordMeshAddresses: PeerLinks["Service"]["recordMeshAddresses"] = Effect.fn(
    "PeerLinks.recordMeshAddresses",
  )(
    function* (route) {
      const urlsJson = yield* encodeUrls(route.urls);
      const updated = yield* sql<{ environment_id: string }>`
        UPDATE fork_peer_link_mesh_identity SET mesh_urls_json = ${urlsJson}
        WHERE environment_id = ${route.environmentId}
          AND mesh_identity_key = ${route.identityKey}
          AND mesh_urls_json != ${urlsJson}
        RETURNING environment_id
      `;
      if (updated.length > 0) yield* channels.remember(route);
    },
    Effect.ignoreCause({ log: true }),
  );

  return PeerLinks.of({
    enabled,
    recordMeshAddresses,
    stored,
    linkIdentity,
    resolveAtMesh,
    adoptMeshRoute,
    link,
    linkUnlessLinked,
    list,
    names,
    get,
    unlink,
    resolve,
    recordOutcome,
    recordExpiry,
  });
});

export const layer = Layer.effect(PeerLinks, make);
