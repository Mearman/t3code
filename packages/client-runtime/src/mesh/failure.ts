import * as Schema from "effect/Schema";

export const MeshTransportFailure = Schema.Literals([
  /** The URL or request can never go through a channel: not a mesh origin, a port, credentials, a cookie session. Nothing was sent. */
  "invalid_request",
  /** No identity is pinned for the mesh origin. Nothing was sent. */
  "not_pinned",
  /** The key pinned for the environment is not the one the mesh origin names. Nothing was sent. */
  "identity_changed",
  /** The responder's certificate is not the pinned identity's, or its reply did not authenticate. */
  "identity_refused",
  /** The pinned identity signed the certificate and its `notAfter` has passed by this device's clock. */
  "certificate_expired",
  /** The platform's random source threw or gave the wrong length. */
  "random_failed",
  /** The platform's WebSocket cannot carry binary messages as `ArrayBuffer`s, so no channel can run over it. */
  "unsupported_socket",
  /** The machine answered with a protocol fault: a responder close code, or a response that breaks HTTP or WebSocket framing. */
  "incompatible",
  /** No route opened a channel: refused, dark or timed out before the handshake finished. */
  "unreachable",
  /** The channel or its stream ended before the request finished. */
  "closed",
  /** More requests wait for a stream on the identity's channel than the transport holds. Nothing was sent. */
  "queue_full",
]);
export type MeshTransportFailure = typeof MeshTransportFailure.Type;

/** Why the mesh transport could not carry a request. `detail` never holds a ticket or a credential. */
export class MeshTransportError extends Schema.TaggedError<MeshTransportError>()(
  "MeshTransportError",
  { failure: MeshTransportFailure, detail: Schema.String },
) {
  override get message(): string {
    return `${this.detail} (${this.failure})`;
  }
}

export const isMeshTransportError = Schema.is(MeshTransportError);

/**
 * Whether the failure stands until something other than time changes: the user pairs again, fixes a clock or a setting, or the machine is updated. Only a failure that is not blocking may be retried into success.
 */
export function meshFailureIsBlocking(failure: MeshTransportFailure): boolean {
  switch (failure) {
    case "invalid_request":
    case "not_pinned":
    case "identity_changed":
    case "identity_refused":
    case "certificate_expired":
    case "random_failed":
    case "unsupported_socket":
    case "incompatible":
      return true;
    case "unreachable":
    case "closed":
    case "queue_full":
      return false;
  }
}
