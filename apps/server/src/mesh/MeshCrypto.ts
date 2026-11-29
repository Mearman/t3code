// @effect-diagnostics nodeBuiltinImport:off - Node's CSPRNG is the server's randomness.
import * as NodeCrypto from "node:crypto";

import { type MeshCrypto, nobleMeshCrypto } from "@t3tools/shared/mesh/crypto";

/** The shared primitives with Node's CSPRNG as their only randomness: every mesh key the server makes or draws comes from it. */
export const nodeMeshCrypto: MeshCrypto = nobleMeshCrypto((length) => {
  const bytes = new Uint8Array(length);
  NodeCrypto.randomFillSync(bytes);
  return bytes;
});
