import type { EnvironmentId } from "@t3tools/contracts";
import { meshCertificateRecord } from "@t3tools/shared/mesh/channel";
import {
  type MeshStaticKeyCertificate,
  signMeshStaticKeyCertificate,
} from "@t3tools/shared/mesh/identity";
import {
  NOISE_KEY_BYTES,
  type NoiseKeyPair,
  noiseKeyPairFromPrivateKey,
} from "@t3tools/shared/mesh/noise";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Ref from "effect/Ref";

import { nodeMeshCrypto } from "./MeshCrypto.ts";

import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import * as MeshIdentity from "./MeshIdentity.ts";

/** How long a certificate stands; it is signed again once half of that has passed. */
const MESH_CERTIFICATE_LIFETIME_SECONDS = 24 * 60 * 60;

/**
 * The channel's static key, held only in memory and new at every start. The identity key
 * certifies it again twice a day while the process runs, so a leaked key and its latest
 * certificate stay usable until that certificate expires, even after a restart.
 */
export class MeshChannelKey extends Context.Service<
  MeshChannelKey,
  {
    readonly staticKey: NoiseKeyPair;
    /** The certificate as the channel's first record: one signature per half lifetime. */
    readonly certificateRecord: Effect.Effect<Uint8Array>;
  }
>()("t3/mesh/MeshChannelKey") {}

export const make = Effect.fn("MeshChannelKey.make")(function* (
  staticKey: NoiseKeyPair,
  certify: (staticPublicKey: Uint8Array, notAfter: number) => MeshStaticKeyCertificate,
) {
  const cached = yield* Ref.make<{ readonly record: Uint8Array; readonly notAfter: number }>({
    record: new Uint8Array(0),
    notAfter: 0,
  });
  const certificateRecord = Effect.gen(function* () {
    const now = Math.floor((yield* Clock.currentTimeMillis) / 1000);
    const current = yield* Ref.get(cached);
    if (current.notAfter - now > MESH_CERTIFICATE_LIFETIME_SECONDS / 2) return current.record;
    const notAfter = now + MESH_CERTIFICATE_LIFETIME_SECONDS;
    const record = meshCertificateRecord(certify(staticKey.publicKey, notAfter));
    yield* Ref.set(cached, { record, notAfter });
    return record;
  });
  return MeshChannelKey.of({ staticKey, certificateRecord });
});

/** A fresh static key certified by `identity` for `environmentId`. */
export const makeCertified = (
  identity: Pick<MeshIdentity.MeshIdentity["Service"], "privateKey">,
  environmentId: EnvironmentId,
) =>
  // Drawn from Node's CSPRNG, as every mesh key is, not noble's own source.
  make(
    noiseKeyPairFromPrivateKey(nodeMeshCrypto.randomBytes(NOISE_KEY_BYTES)),
    (staticPublicKey, notAfter) =>
      signMeshStaticKeyCertificate({
        identityPrivateKey: identity.privateKey,
        environmentId,
        staticPublicKey,
        notAfter,
      }),
  );

export const layer = Layer.effect(
  MeshChannelKey,
  Effect.gen(function* () {
    const identity = yield* MeshIdentity.MeshIdentity;
    const environment = yield* ServerEnvironment.ServerEnvironment;
    return yield* makeCertified(identity, yield* environment.getEnvironmentId);
  }),
);
