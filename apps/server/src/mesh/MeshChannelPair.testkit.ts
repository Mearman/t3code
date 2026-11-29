// @effect-diagnostics nodeBuiltinImport:off - The responder hands its streams to a Node listener.
import type * as NodeHttp from "node:http";

import { EnvironmentId } from "@t3tools/contracts";
import {
  acceptMeshInitiator,
  createMeshChannel,
  decodeMeshFeatures,
  MESH_SUPPORTED_FEATURES,
  type MeshChannel,
} from "@t3tools/shared/mesh/channel";
import { generateMeshIdentityKeyPair } from "@t3tools/shared/mesh/identity";
import { createNkInitiatorWith, generateNoiseKeyPair } from "@t3tools/shared/mesh/noise";
import * as Effect from "effect/Effect";

import * as MeshChannelKey from "./MeshChannelKey.ts";
import { nodeMeshCrypto } from "./MeshSocketTransport.ts";
import { MeshStreamSocket } from "./MeshStreamSocket.ts";

const environmentId = EnvironmentId.make("environment-channel-pair");

/**
 * A channel pair in memory, the responder handing each stream to `server` as a `MeshStreamSocket`, as the channel route does. Returns the initiator. The certificate is the shared initiator's concern, so the pair runs the handshake alone. Records cross in a later microtask, so neither end re-enters the other.
 */
export const channelPair = (server: NodeHttp.Server) =>
  Effect.gen(function* () {
    const key = yield* MeshChannelKey.makeCertified(generateMeshIdentityKeyPair(), environmentId);
    const nk = createNkInitiatorWith({
      responderStaticPublicKey: key.staticKey.publicKey,
      ephemeralPrivateKey: generateNoiseKeyPair().privateKey,
    });
    const accepted = acceptMeshInitiator({
      staticKey: key.staticKey,
      first: nk.writeFirst(),
      features: MESH_SUPPORTED_FEATURES,
      crypto: nodeMeshCrypto,
    });
    let initiator: MeshChannel | undefined;
    const responder: MeshChannel = createMeshChannel({
      transport: accepted.transport,
      features: accepted.features,
      role: "responder",
      write: (record) => queueMicrotask(() => initiator?.receive(record.slice(2))),
      accept: (streamId) => {
        const stream = new MeshStreamSocket(responder);
        stream.attach(streamId);
        server.emit("connection", stream);
        return stream.handlers;
      },
      onClose: () => {},
    });
    const established = nk.readSecond(accepted.reply.slice(2));
    initiator = createMeshChannel({
      transport: established.transport,
      features: decodeMeshFeatures(established.payload),
      role: "initiator",
      write: (record) => queueMicrotask(() => responder.receive(record.slice(2))),
      onClose: () => {},
    });
    return initiator;
  });
