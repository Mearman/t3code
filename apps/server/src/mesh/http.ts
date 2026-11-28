import { EnvironmentHttpApi } from "@t3tools/contracts";
import { signMeshIdentityProof } from "@t3tools/shared/mesh/identity";
import * as Effect from "effect/Effect";
import * as Base64Url from "effect/encoding/Base64Url";
import * as HttpApiBuilder from "effect/http-api/HttpApiBuilder";
import * as Result from "effect/Result";

import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import * as MeshIdentity from "./MeshIdentity.ts";

/** Signs a caller's nonce with this environment's mesh identity key; see `MeshIdentityProof`. */
export const layer = HttpApiBuilder.group(
  EnvironmentHttpApi,
  "meshIdentity",
  Effect.fnUntraced(function* (handlers) {
    const identity = yield* MeshIdentity.MeshIdentity;
    const environment = yield* ServerEnvironment.ServerEnvironment;
    return handlers.handle(
      "proof",
      Effect.fn("environment.meshIdentity.proof")(function* ({ payload }) {
        const environmentId = yield* environment.getEnvironmentId;
        // The request schema admits only 43 base64url characters, which is 32 bytes.
        const nonce = Result.getOrThrow(Base64Url.decode(payload.nonce));
        return {
          environmentId,
          signature: signMeshIdentityProof({
            identityPrivateKey: identity.privateKey,
            environmentId,
            nonce,
            origin: payload.origin,
          }),
        };
      }),
    );
  }),
);
