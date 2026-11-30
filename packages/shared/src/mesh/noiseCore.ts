import { CipherState } from "./cipherState.ts";
import { type MeshPrimitives, nobleMeshPrimitives } from "./crypto.ts";
import { MeshProtocolError } from "./errors.ts";

/**
 * The only Noise protocol the mesh speaks (https://noiseprotocol.org/noise.html, revision 34). Its name is exactly HASHLEN bytes, so it is the initial handshake hash without padding.
 */
const NOISE_PROTOCOL_NAME = "Noise_NK_25519_ChaChaPoly_SHA256";
export const NOISE_MAX_MESSAGE_BYTES = 65_535;
/** The length of an X25519 key, private or public. */
export const NOISE_KEY_BYTES = 32;
const KEY_BYTES = NOISE_KEY_BYTES;
/** The AEAD tag every encrypted Noise payload carries. */
export const NOISE_TAG_BYTES = 16;
const TAG_BYTES = NOISE_TAG_BYTES;
export const NOISE_MAX_PLAINTEXT_BYTES = NOISE_MAX_MESSAGE_BYTES - TAG_BYTES;
const EMPTY = new Uint8Array(0);

export interface NoiseKeyPair {
  readonly publicKey: Uint8Array;
  readonly privateKey: Uint8Array;
}

const invalidInput = (detail: string) => new MeshProtocolError({ reason: "invalid_input", detail });

/** The key pair for a stored X25519 private key, as for driving the core with fixed keys. */
export function noiseKeyPairFromPrivateKey(privateKey: Uint8Array): NoiseKeyPair {
  return localKeyPair(privateKey);
}

function localKeyPair(privateKey: Uint8Array, primitives = nobleMeshPrimitives): NoiseKeyPair {
  if (privateKey.length !== KEY_BYTES) throw invalidInput("An X25519 private key is 32 bytes.");
  return { publicKey: primitives.x25519PublicKey(privateKey), privateKey };
}

function checkLocalPublicKey(publicKey: Uint8Array) {
  if (publicKey.length !== KEY_BYTES) throw invalidInput("An X25519 public key is 32 bytes.");
}

const FIELD_PRIME = 2n ** 255n - 19n;
// The u-coordinates of every point of small order on Curve25519 and its twist (orders 2, 4 and 8, as libsodium lists them); an agreement with one yields an all-zero secret.
const SMALL_ORDER_U = new Set([
  0n,
  1n,
  FIELD_PRIME - 1n,
  325606250916557431795983626356110631294008115727848805560023387167927233504n,
  39382357235489614581723060781553021112529911719440698176882885853963445705823n,
]);

/** Whether an X25519 public key is a point of small order, read as RFC 7748 decodes it: little-endian, the top bit cleared, then reduced modulo p. */
export function isSmallOrderX25519Key(publicKey: Uint8Array): boolean {
  let u = 0n;
  for (const [index, byte] of publicKey.entries()) {
    u |= BigInt(index === KEY_BYTES - 1 ? byte & 0x7f : byte) << BigInt(8 * index);
  }
  return SMALL_ORDER_U.has(u % FIELD_PRIME);
}

// A small-order key is the peer's, so it is refused here, before the provider sees it; anything the provider throws for any other key is a fault on this side and passes through.
function dh(
  privateKey: Uint8Array,
  remotePublicKey: Uint8Array,
  primitives = nobleMeshPrimitives,
): Uint8Array {
  if (isSmallOrderX25519Key(remotePublicKey)) {
    throw new MeshProtocolError({
      reason: "invalid_key",
      detail: "The peer's X25519 public key is of small order.",
    });
  }
  return primitives.x25519SharedSecret(privateKey, remotePublicKey);
}

function concat(...parts: ReadonlyArray<Uint8Array>): Uint8Array<ArrayBuffer> {
  const out = new Uint8Array(parts.reduce((total, part) => total + part.length, 0));
  let offset = 0;
  for (const part of parts) {
    out.set(part, offset);
    offset += part.length;
  }
  return out;
}

// The Noise HKDF is RFC 5869 extract-then-expand with an empty info.
function hkdf2(chainingKey: Uint8Array, inputKeyMaterial: Uint8Array, primitives: MeshPrimitives) {
  const output = primitives.hkdfSha256(inputKeyMaterial, chainingKey, 64);
  return [output.slice(0, 32), output.slice(32)] as const;
}

class SymmetricState {
  readonly cipher: CipherState;
  readonly #primitives: MeshPrimitives;
  #chainingKey: Uint8Array;
  #hash: Uint8Array;

  constructor(prologue: Uint8Array, primitives = nobleMeshPrimitives) {
    this.#primitives = primitives;
    this.cipher = new CipherState(undefined, 0n, primitives);
    this.#hash = new TextEncoder().encode(NOISE_PROTOCOL_NAME);
    this.#chainingKey = this.#hash;
    this.mixHash(prologue);
  }

  get handshakeHash() {
    return this.#hash.slice();
  }

  mixHash(data: Uint8Array) {
    this.#hash = this.#primitives.sha256(concat(this.#hash, data));
  }

  mixKey(inputKeyMaterial: Uint8Array) {
    const [chainingKey, key] = hkdf2(this.#chainingKey, inputKeyMaterial, this.#primitives);
    this.#chainingKey = chainingKey;
    this.cipher.initializeKey(key);
  }

  encryptAndHash(plaintext: Uint8Array): Uint8Array {
    const ciphertext = this.cipher.encryptWithAd(this.#hash, plaintext);
    this.mixHash(ciphertext);
    return ciphertext;
  }

  decryptAndHash(ciphertext: Uint8Array): Uint8Array {
    const plaintext = this.cipher.decryptWithAd(this.#hash, ciphertext);
    this.mixHash(ciphertext);
    return plaintext;
  }

  split() {
    const [initiatorKey, responderKey] = hkdf2(this.#chainingKey, EMPTY, this.#primitives);
    return [
      new CipherState(initiatorKey, 0n, this.#primitives),
      new CipherState(responderKey, 0n, this.#primitives),
    ] as const;
  }
}

/**
 * Both directions of an established channel. Nonces are internal and only advance, so no key and nonce pair is used twice. Any `decrypt` failure fails the channel and later calls throw `channel_failed`; an oversized `encrypt` is refused without harm.
 */
export interface NoiseTransport {
  /** `h` after the handshake: unique to this channel. */
  readonly handshakeHash: Uint8Array;
  encrypt(plaintext: Uint8Array): Uint8Array;
  decrypt(message: Uint8Array): Uint8Array;
}

function transport(
  send: CipherState,
  receive: CipherState,
  handshakeHash: Uint8Array,
): NoiseTransport {
  let failed = false;
  const live = () => {
    if (failed) {
      throw new MeshProtocolError({
        reason: "channel_failed",
        detail: "The Noise channel has failed.",
      });
    }
  };
  return {
    handshakeHash,
    encrypt(plaintext) {
      live();
      checkPayloadSize(plaintext.length + TAG_BYTES);
      return send.encryptWithAd(EMPTY, plaintext);
    },
    decrypt(message) {
      live();
      try {
        checkMessageSize(message, TAG_BYTES);
        return receive.decryptWithAd(EMPTY, message);
      } catch (error) {
        failed = true;
        throw error;
      }
    },
  };
}

function checkMessageSize(message: Uint8Array, minimum: number) {
  if (message.length > NOISE_MAX_MESSAGE_BYTES) {
    throw new MeshProtocolError({
      reason: "message_too_large",
      detail: "The Noise message exceeds 65535 bytes.",
    });
  }
  if (message.length < minimum) {
    throw new MeshProtocolError({
      reason: "message_too_short",
      detail: "The Noise message is truncated.",
    });
  }
}

function checkPayloadSize(messageBytes: number) {
  if (messageBytes > NOISE_MAX_MESSAGE_BYTES) {
    throw new MeshProtocolError({
      reason: "payload_too_large",
      detail: "The payload does not fit one Noise message.",
    });
  }
}

const outOfOrder = () =>
  new MeshProtocolError({
    reason: "handshake_order",
    detail: "The Noise handshake step is out of order.",
  });

interface CoreOptions {
  readonly prologue: Uint8Array;
  readonly ephemeralPrivateKey: Uint8Array;
}

/**
 * NK with every input explicit, so published vectors can drive it. Production code uses `noise.ts`, which fixes the prologue and takes a fresh ephemeral key; its first payload is empty or a resumption ticket. Writing steps refuse misuse without effect; a reading step that throws spoils the handshake.
 */
export function createNkInitiatorCore(
  options: CoreOptions & {
    readonly responderStaticPublicKey: Uint8Array;
    /** Every primitive the handshake and its transport use; noble when not given. */
    readonly primitives?: MeshPrimitives;
  },
) {
  const { primitives = nobleMeshPrimitives } = options;
  const responderStatic = options.responderStaticPublicKey;
  checkLocalPublicKey(responderStatic);
  const e = localKeyPair(options.ephemeralPrivateKey, primitives);
  // Derived up front so an unusable pinned key is refused here, before any state changes; a provider that throws for a usable key passes its error through.
  if (isSmallOrderX25519Key(responderStatic)) {
    throw invalidInput("The pinned X25519 public key is of small order.");
  }
  const es = primitives.x25519SharedSecret(e.privateKey, responderStatic);
  const state = new SymmetricState(options.prologue, primitives);
  state.mixHash(responderStatic);
  let step: "first" | "second" | "done" = "first";
  return {
    /** `-> e, es` */
    writeFirst(payload: Uint8Array): Uint8Array<ArrayBuffer> {
      if (step !== "first") throw outOfOrder();
      checkPayloadSize(KEY_BYTES + payload.length + TAG_BYTES);
      step = "second";
      state.mixHash(e.publicKey);
      state.mixKey(es);
      return concat(e.publicKey, state.encryptAndHash(payload));
    },
    /** `<- e, ee`: completes the handshake. */
    readSecond(message: Uint8Array) {
      if (step !== "second") throw outOfOrder();
      step = "done";
      checkMessageSize(message, KEY_BYTES + TAG_BYTES);
      const remoteEphemeral = message.slice(0, KEY_BYTES);
      state.mixHash(remoteEphemeral);
      state.mixKey(dh(e.privateKey, remoteEphemeral, primitives));
      const payload = state.decryptAndHash(message.slice(KEY_BYTES));
      const [initiatorCipher, responderCipher] = state.split();
      return {
        payload,
        transport: transport(initiatorCipher, responderCipher, state.handshakeHash),
      };
    },
  };
}

/** The responder half of `createNkInitiatorCore`, with the same contract. */
export function createNkResponderCore(
  // The pair, not its private half, so a responder derives its static public key once, not per
  // handshake: the handshake then costs it three X25519 operations.
  options: CoreOptions & {
    readonly staticKey: NoiseKeyPair;
    /** Every primitive the handshake and its transport use; noble when not given. */
    readonly primitives?: MeshPrimitives;
  },
) {
  const { primitives = nobleMeshPrimitives } = options;
  const localStatic = options.staticKey;
  checkLocalPublicKey(localStatic.publicKey);
  if (localStatic.privateKey.length !== KEY_BYTES) {
    throw invalidInput("An X25519 private key is 32 bytes.");
  }
  if (options.ephemeralPrivateKey.length !== KEY_BYTES) {
    throw invalidInput("An X25519 private key is 32 bytes.");
  }
  const state = new SymmetricState(options.prologue, primitives);
  state.mixHash(localStatic.publicKey);
  let phase:
    | { readonly step: "first" | "done" }
    | { readonly step: "second"; readonly re: Uint8Array } = { step: "first" };
  return {
    /** `-> e, es`: returns the first message's payload. */
    readFirst(message: Uint8Array): Uint8Array {
      if (phase.step !== "first") throw outOfOrder();
      phase = { step: "done" };
      checkMessageSize(message, KEY_BYTES + TAG_BYTES);
      const re = message.slice(0, KEY_BYTES);
      state.mixHash(re);
      state.mixKey(dh(localStatic.privateKey, re, primitives));
      const payload = state.decryptAndHash(message.slice(KEY_BYTES));
      phase = { step: "second", re };
      return payload;
    },
    /** `<- e, ee`: completes the handshake. */
    writeSecond(payload: Uint8Array) {
      if (phase.step !== "second") throw outOfOrder();
      checkPayloadSize(KEY_BYTES + payload.length + TAG_BYTES);
      const { re } = phase;
      phase = { step: "done" };
      // Derived only now, so a first message the caller reads and turns away costs one X25519.
      const e = localKeyPair(options.ephemeralPrivateKey, primitives);
      state.mixHash(e.publicKey);
      state.mixKey(dh(e.privateKey, re, primitives));
      const message = concat(e.publicKey, state.encryptAndHash(payload));
      const [initiatorCipher, responderCipher] = state.split();
      return {
        message,
        transport: transport(responderCipher, initiatorCipher, state.handshakeHash),
      };
    },
  };
}
