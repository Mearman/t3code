import {
  MESH_IDENTITY_KEY_BYTES,
  meshIdentityFingerprint,
  meshIdentityKeyPairFromPrivateKey,
  type MeshIdentityKeyPair,
} from "@t3tools/shared/mesh/identity";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Base64Url from "effect/encoding/Base64Url";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";

import * as ServerSecretStore from "../auth/ServerSecretStore.ts";
import { nodeMeshCrypto } from "./MeshCrypto.ts";

// Separate from the relay signing key, so rotating or losing one leaves the other.
const MESH_IDENTITY_PRIVATE_KEY = "mesh-identity-ed25519-private-key";

const fromStored = (stored: Uint8Array) =>
  Effect.try({
    try: () => meshIdentityKeyPairFromPrivateKey(stored),
    catch: (cause) =>
      new ServerSecretStore.SecretStoreDecodeError({ resource: "mesh identity key", cause }),
  });

/** This environment's mesh identity key pair, created on first use and kept in its secret store. */
export const getOrCreateMeshIdentity = Effect.fn("MeshIdentity.getOrCreate")(function* (
  secrets: ServerSecretStore.ServerSecretStore["Service"],
) {
  const existing = yield* secrets.get(MESH_IDENTITY_PRIVATE_KEY);
  if (Option.isSome(existing)) return yield* fromStored(existing.value);
  // Drawn from Node's CSPRNG, as every mesh key is, not noble's own source.
  const created = meshIdentityKeyPairFromPrivateKey(
    nodeMeshCrypto.randomBytes(MESH_IDENTITY_KEY_BYTES),
  );
  return yield* secrets.create(MESH_IDENTITY_PRIVATE_KEY, created.privateKey).pipe(
    Effect.as(created),
    // Another start won the race: its key is the identity, and a key once created stays.
    Effect.catchIf(ServerSecretStore.isSecretAlreadyExistsError, () =>
      secrets
        .get(MESH_IDENTITY_PRIVATE_KEY)
        .pipe(Effect.flatMap((stored) => fromStored(Option.getOrThrow(stored)))),
    ),
  );
});

/** The identity key as the descriptor names it: raw Ed25519, base64url. */
export const encodeMeshIdentityKey = (identity: Pick<MeshIdentityKeyPair, "publicKey">) =>
  Base64Url.encode(identity.publicKey);

export class MeshIdentity extends Context.Service<
  MeshIdentity,
  MeshIdentityKeyPair & { readonly fingerprint: string }
>()("t3/mesh/MeshIdentity") {}

export const layer = Layer.effect(
  MeshIdentity,
  Effect.gen(function* () {
    const identity = yield* getOrCreateMeshIdentity(yield* ServerSecretStore.ServerSecretStore);
    return MeshIdentity.of({
      ...identity,
      fingerprint: meshIdentityFingerprint(identity.publicKey),
    });
  }),
);
