// @effect-diagnostics nodeBuiltinImport:off - The channel's upgrade hands over a Node socket.
import * as NodeCrypto from "node:crypto";
import type * as NodeStream from "node:stream";

import { type MeshCrypto, nobleMeshCrypto } from "@t3tools/shared/mesh/crypto";
import type { MeshRecordTransport } from "@t3tools/shared/mesh/transport";

/** The shared primitives with Node's CSPRNG as their only randomness. */
export const nodeMeshCrypto: MeshCrypto = nobleMeshCrypto((length) => {
  const bytes = new Uint8Array(length);
  NodeCrypto.randomFillSync(bytes);
  return bytes;
});

/**
 * The socket a `t3-mesh` upgrade answered with, as a record transport. `head` is what arrived with the 101 and is read first. The channel's own credit bounds what the peer may send, so the socket is not paused.
 */
export function meshSocketTransport(
  socket: NodeStream.Duplex,
  head: Uint8Array,
): MeshRecordTransport {
  const received: Array<Uint8Array> = head.length > 0 ? [head] : [];
  let ended = false;
  let failure: Error | undefined;
  let reader:
    | {
        readonly resolve: (bytes: Uint8Array | undefined) => void;
        readonly reject: (error: Error) => void;
      }
    | undefined;
  const deliver = () => {
    if (reader === undefined) return;
    const pending = reader;
    const chunk = received.shift();
    if (chunk !== undefined) {
      reader = undefined;
      return pending.resolve(chunk);
    }
    if (failure !== undefined) {
      reader = undefined;
      return pending.reject(failure);
    }
    if (ended) {
      reader = undefined;
      pending.resolve(undefined);
    }
  };
  socket.on("data", (chunk: Uint8Array) => {
    received.push(chunk);
    deliver();
  });
  socket.on("error", (error) => {
    failure = error;
    deliver();
  });
  socket.on("close", () => {
    ended = true;
    deliver();
  });
  return {
    read: () =>
      new Promise((resolve, reject) => {
        reader = { resolve, reject };
        deliver();
      }),
    write: (data) =>
      new Promise((resolve, reject) => {
        if (socket.destroyed) return reject(new Error("The socket is closed."));
        socket.write(data, (error) => (error ? reject(error) : resolve()));
      }),
    reset: () => {
      socket.destroy();
    },
  };
}
