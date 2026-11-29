import { chacha20poly1305 } from "@noble/ciphers/chacha";
import { ed25519, x25519 } from "@noble/curves/ed25519";
import { expand, extract } from "@noble/hashes/hkdf";
import { sha256 } from "@noble/hashes/sha2";

/**
 * The synchronous primitives the mesh channel runs on, so a platform can put its own (a native module on mobile) behind the same calls. None of them draws randomness; that is `MeshCrypto.randomBytes`, which the platform passes in.
 */
export interface MeshPrimitives {
  /** The X25519 public key of a 32-byte private key. */
  x25519PublicKey(privateKey: Uint8Array): Uint8Array;
  /** X25519 agreement. The channel never passes a key of small order (it refuses those itself), so any throw is a fault of the provider, never the peer's. */
  x25519SharedSecret(privateKey: Uint8Array, publicKey: Uint8Array): Uint8Array;
  /** Strict RFC 8032 Ed25519 verification: a non-canonical encoding does not verify. */
  ed25519Verify(signature: Uint8Array, message: Uint8Array, publicKey: Uint8Array): boolean;
  /** ChaCha20-Poly1305 (RFC 8439): the ciphertext followed by its 16-byte tag. */
  chachaSeal(
    key: Uint8Array,
    nonce: Uint8Array,
    associatedData: Uint8Array,
    plaintext: Uint8Array,
  ): Uint8Array;
  /** Opens what `chachaSeal` made. Throws when it does not authenticate. */
  chachaOpen(
    key: Uint8Array,
    nonce: Uint8Array,
    associatedData: Uint8Array,
    sealed: Uint8Array,
  ): Uint8Array;
  sha256(data: Uint8Array): Uint8Array;
  /** HKDF-SHA-256 (RFC 5869), extract then expand, with an empty info. */
  hkdfSha256(inputKeyMaterial: Uint8Array, salt: Uint8Array, length: number): Uint8Array;
}

/**
 * `length` bytes from the platform's CSPRNG: the Web Crypto `getRandomValues` in a browser, Node's `randomFillSync` on a server, `expo-crypto`'s synchronous `getRandomBytes` in Hermes, which has no engine global for it.
 */
export type MeshRandomBytes = (length: number) => Uint8Array;

/** The primitives together with the only source of randomness the channel draws from. */
export interface MeshCrypto extends MeshPrimitives {
  readonly randomBytes: MeshRandomBytes;
}

const EMPTY = new Uint8Array(0);

/** The audited `@noble` primitives, pure JavaScript, the default everywhere. */
export const nobleMeshPrimitives: MeshPrimitives = {
  x25519PublicKey: (privateKey) => x25519.getPublicKey(privateKey),
  x25519SharedSecret: (privateKey, publicKey) => x25519.getSharedSecret(privateKey, publicKey),
  // ZIP-215 would accept non-canonical encodings.
  ed25519Verify: (signature, message, publicKey) =>
    ed25519.verify(signature, message, publicKey, { zip215: false }),
  chachaSeal: (key, nonce, associatedData, plaintext) =>
    chacha20poly1305(key, nonce, associatedData).encrypt(plaintext),
  chachaOpen: (key, nonce, associatedData, sealed) =>
    chacha20poly1305(key, nonce, associatedData).decrypt(sealed),
  sha256: (data) => sha256(data),
  hkdfSha256: (inputKeyMaterial, salt, length) =>
    expand(sha256, extract(sha256, inputKeyMaterial, salt), EMPTY, length),
};

/** The noble primitives drawing randomness only from `randomBytes`. */
export function nobleMeshCrypto(randomBytes: MeshRandomBytes): MeshCrypto {
  return { ...nobleMeshPrimitives, randomBytes };
}
