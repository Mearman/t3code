// @effect-diagnostics nodeBuiltinImport:off - The transport wraps a Node stream.
import * as NodeStream from "node:stream";

import { describe, expect, it } from "@effect/vitest";

import { initiatorFailure } from "./MeshChannels.ts";
import { meshSocketTransport, nodeMeshCrypto } from "./MeshSocketTransport.ts";

describe("the Node socket transport", () => {
  it("destroys the socket on reset, whatever the reason", () => {
    for (const reason of [undefined, "violation"] as const) {
      const socket = new NodeStream.PassThrough();
      meshSocketTransport(socket, new Uint8Array(0)).reset(reason);
      expect(socket.destroyed).toBe(true);
    }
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

describe("a link's failure for each initiator failure", () => {
  it("names an impostor and an expired certificate alike, as the identity not reached", () => {
    expect({
      identity_refused: initiatorFailure("identity_refused"),
      certificate_expired: initiatorFailure("certificate_expired"),
      closed: initiatorFailure("closed"),
      random_failed: initiatorFailure("random_failed"),
    }).toEqual({
      identity_refused: "identity_refused",
      certificate_expired: "identity_refused",
      closed: "unreachable",
      random_failed: "unreachable",
    });
  });
});
