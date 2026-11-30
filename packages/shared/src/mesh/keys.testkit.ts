import { ed25519, x25519 } from "@noble/curves/ed25519";

import { type MeshIdentityKeyPair, meshIdentityKeyPairFromPrivateKey } from "./identity.ts";
import { type NoiseKeyPair, noiseKeyPairFromPrivateKey } from "./noise.ts";

/** A fresh X25519 key pair from noble's own randomness, for tests: the channel draws every key it uses from the platform's random-bytes function. */
export function generateNoiseKeyPair(): NoiseKeyPair {
  return noiseKeyPairFromPrivateKey(x25519.utils.randomPrivateKey());
}

/** A fresh mesh identity key pair from noble's own randomness, for tests: a server makes its identity from its CSPRNG. */
export function generateMeshIdentityKeyPair(): MeshIdentityKeyPair {
  return meshIdentityKeyPairFromPrivateKey(ed25519.utils.randomPrivateKey());
}
