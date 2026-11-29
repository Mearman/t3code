// @effect-diagnostics nodeBuiltinImport:off - The transport wraps a Node stream.
import * as NodeStream from "node:stream";

import { describe, expect, it } from "@effect/vitest";

import { nodeMeshCrypto } from "./MeshCrypto.ts";
import { meshSocketTransport } from "./MeshSocketTransport.ts";

describe("the Node socket transport", () => {
  it("destroys the socket on reset, whatever the reason", () => {
    for (const reason of [undefined, "violation"] as const) {
      const socket = new NodeStream.PassThrough();
      meshSocketTransport(socket, new Uint8Array(0)).reset(reason);
      expect(socket.destroyed).toBe(true);
    }
  });

  it("hands over every byte that arrived before a socket error, then fails the read", async () => {
    const socket = new NodeStream.PassThrough();
    const transport = meshSocketTransport(socket, Uint8Array.of(1));
    socket.emit("data", Uint8Array.of(2));
    socket.emit("error", new Error("reset by peer"));
    expect([await transport.read(), await transport.read()]).toEqual([
      Uint8Array.of(1),
      Uint8Array.of(2),
    ]);
    await expect(transport.read()).rejects.toThrow("reset by peer");
  });

  it("draws fresh bytes from Node's CSPRNG, as many as asked", () => {
    const first = nodeMeshCrypto.randomBytes(32);
    const second = nodeMeshCrypto.randomBytes(32);
    expect({ length: first.length, zero: first.every((byte) => byte === 0) }).toEqual({
      length: 32,
      zero: false,
    });
    expect(second).not.toEqual(first);
  });
});
