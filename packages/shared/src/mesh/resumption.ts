import * as Base64Url from "effect/encoding/Base64Url";
import * as Result from "effect/Result";

import { MESH_TICKET_BYTES } from "./channel.ts";
import type { MeshCrypto } from "./crypto.ts";
import {
  createNkInitiatorWith,
  NOISE_KEY_BYTES,
  NOISE_TAG_BYTES,
  type NkInitiator,
} from "./noise.ts";

/**
 * What an initiator keeps to resume a channel to one pinned identity: the ticket that identity's responder issued, and the static key and expiry of the certificate it sent with the ticket.
 */
export interface MeshResumption {
  readonly ticket: Uint8Array;
  /** The certified static key the early first message is encrypted to. */
  readonly staticPublicKey: Uint8Array;
  /** When that certificate stops vouching for the key, in whole Unix seconds. */
  readonly notAfter: number;
}

/** What an initiator that can resume says on a control stream once its channel is open. */
export const RESUME_NOTICE = "resume";

/** An early first handshake message, ticket inside: an ephemeral key, the ticket and its tag. */
export const MESH_EARLY_FIRST_MESSAGE_BYTES = NOISE_KEY_BYTES + MESH_TICKET_BYTES + NOISE_TAG_BYTES;

/**
 * Starts a resumed channel's handshake before the upgrade: the first NK message, carrying the ticket encrypted to the certified static key kept with it, as the base64url `field` the upgrade sends (the `t3-mesh-ticket` header, or `t3-mesh-ticket.<field>` as a WebSocket subprotocol). The responder decides admission from it at the upgrade and answers with its reply in place of a certificate. Undefined once the certificate has expired at `nowSeconds`, or when a random draw fails: the caller opens an ordinary channel instead.
 */
export function startMeshResumption(input: {
  readonly resumption: MeshResumption;
  readonly nowSeconds: number;
  readonly crypto: MeshCrypto;
}):
  | { readonly field: string; readonly nk: NkInitiator; readonly staticPublicKey: Uint8Array }
  | undefined {
  const { resumption } = input;
  if (resumption.notAfter <= input.nowSeconds) return undefined;
  if (resumption.ticket.length !== MESH_TICKET_BYTES) return undefined;
  let ephemeralPrivateKey: Uint8Array;
  try {
    ephemeralPrivateKey = input.crypto.randomBytes(NOISE_KEY_BYTES);
  } catch {
    return undefined;
  }
  if (
    !(ephemeralPrivateKey instanceof Uint8Array) ||
    ephemeralPrivateKey.length !== NOISE_KEY_BYTES
  ) {
    return undefined;
  }
  const nk = createNkInitiatorWith({
    responderStaticPublicKey: resumption.staticPublicKey,
    ephemeralPrivateKey,
    primitives: input.crypto,
  });
  const field = Base64Url.encode(nk.writeFirst(resumption.ticket));
  return { field, nk, staticPublicKey: resumption.staticPublicKey };
}

/**
 * The early first message a resuming upgrade carries in `field`, or undefined for anything else: an earlier build's clear ticket, which is shorter, or a value of any other shape. The responder ignores what this does not return, so an earlier initiator's upgrade is admitted as any other.
 */
export function meshEarlyFirstMessage(field: string | undefined): Uint8Array | undefined {
  if (field === undefined) return undefined;
  const decoded = Base64Url.decode(field);
  if (Result.isFailure(decoded)) return undefined;
  const bytes = decoded.success;
  return bytes.length === MESH_EARLY_FIRST_MESSAGE_BYTES && Base64Url.encode(bytes) === field
    ? bytes
    : undefined;
}
