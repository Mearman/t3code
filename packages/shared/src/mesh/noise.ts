import type { MeshPrimitives } from "./crypto.ts";
import {
  createNkInitiatorCore,
  createNkResponderCore,
  type NoiseKeyPair,
  type NoiseTransport,
} from "./noiseCore.ts";

export {
  NOISE_KEY_BYTES,
  NOISE_MAX_MESSAGE_BYTES,
  NOISE_MAX_PLAINTEXT_BYTES,
  type NoiseKeyPair,
  noiseKeyPairFromPrivateKey,
  type NoiseTransport,
} from "./noiseCore.ts";

// Bump with any change to the handshake or framing that an earlier peer could misread, so mismatched
// peers fail at the first message. A first message carrying a ticket needs none: an earlier
// responder refuses its size outright, and the initiator, its ticket given up, sends none next time.
const MESH_NOISE_PROLOGUE = new TextEncoder().encode("t3code-mesh/v1");
const EMPTY = new Uint8Array(0);

/** The side that knows the responder's static key in advance and sends first. */
export interface NkInitiator {
  /**
   * `-> e, es`: the first handshake message, carrying `payload` (empty by default) encrypted to the
   * responder's static key.
   */
  writeFirst(payload?: Uint8Array): Uint8Array<ArrayBuffer>;
  /** `<- e, ee`: reads the reply, completing the handshake. */
  readSecond(message: Uint8Array): {
    readonly payload: Uint8Array;
    readonly transport: NoiseTransport;
  };
}

/**
 * Starts `Noise_NK_25519_ChaChaPoly_SHA256` towards a pinned responder key. The fresh ephemeral private key is the caller's, drawn from the platform's random-bytes function, and so are the primitives, so nothing in the handshake reads a global. Out-of-order calls are refused harmlessly; a failed `readSecond` ends it.
 */
export function createNkInitiatorWith(options: {
  readonly responderStaticPublicKey: Uint8Array;
  readonly ephemeralPrivateKey: Uint8Array;
  readonly primitives?: MeshPrimitives;
}): NkInitiator {
  const core = createNkInitiatorCore({ prologue: MESH_NOISE_PROLOGUE, ...options });
  return { writeFirst: (payload = EMPTY) => core.writeFirst(payload), readSecond: core.readSecond };
}

/** The side holding the static key; it learns nothing about who the initiator is. */
export interface NkResponder {
  /** `-> e, es`: reads the first message and returns its payload. */
  readFirst(message: Uint8Array): Uint8Array;
  /** `<- e, ee`: the reply, completing the handshake. */
  writeSecond(payload?: Uint8Array): {
    readonly message: Uint8Array;
    readonly transport: NoiseTransport;
  };
}

/** The responder half of `createNkInitiatorWith`, with the same contract for `readFirst`: its fresh ephemeral private key and its primitives are the caller's too. */
export function createNkResponderWith(options: {
  readonly staticKey: NoiseKeyPair;
  readonly ephemeralPrivateKey: Uint8Array;
  readonly primitives?: MeshPrimitives;
}): NkResponder {
  const core = createNkResponderCore({ prologue: MESH_NOISE_PROLOGUE, ...options });
  // A failed `readFirst` leaves the core out of order, so `writeSecond` is refused after it.
  return {
    readFirst: core.readFirst,
    writeSecond: (payload = EMPTY) => core.writeSecond(payload),
  };
}
