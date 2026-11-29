import { describe, expect, it } from "@effect/vitest";
import { x25519 } from "@noble/curves/ed25519";

import { acceptMeshInitiator, createMeshRecordReader } from "./channel.ts";
import { nobleMeshCrypto } from "./crypto.ts";
import { reasonOf } from "./errors.testkit.ts";
import { seededRandom } from "./initiator.testkit.ts";
import { createNkInitiatorWith, generateNoiseKeyPair } from "./noise.ts";

const firstMessage = (staticPublicKey: Uint8Array) =>
  createNkInitiatorWith({
    responderStaticPublicKey: staticPublicKey,
    ephemeralPrivateKey: generateNoiseKeyPair().privateKey,
  }).writeFirst();

describe("the responder's ephemeral key", () => {
  it("is drawn from the function given, with no crypto global", () => {
    const staticKey = generateNoiseKeyPair();
    const first = firstMessage(staticKey.publicKey);
    const seeded = seededRandom(11);
    const descriptor = Object.getOwnPropertyDescriptor(globalThis, "crypto");
    Object.defineProperty(globalThis, "crypto", { value: undefined, configurable: true });
    let reply: Uint8Array;
    try {
      reply = acceptMeshInitiator({ staticKey, first, features: 0, crypto: seeded.crypto }).reply;
    } finally {
      if (descriptor !== undefined) Object.defineProperty(globalThis, "crypto", descriptor);
    }
    const [message] = createMeshRecordReader().push(reply);
    const [draw] = seeded.draws;
    if (draw === undefined) throw new Error("nothing drawn");
    // The key on the wire is the public half of the one draw, so no other source supplied it.
    expect({ draws: seeded.draws.length, ephemeral: message?.slice(0, 32) }).toEqual({
      draws: 1,
      ephemeral: x25519.getPublicKey(draw),
    });
  });

  it.each([
    [
      "throws",
      () => {
        throw new Error("no entropy");
      },
    ],
    ["gives too few bytes", (length: number) => new Uint8Array(length - 1)],
    ["gives too many bytes", (length: number) => new Uint8Array(length + 1)],
  ])("refuses the handshake as a local fault when the source %s", (_name, randomBytes) => {
    const staticKey = generateNoiseKeyPair();
    const first = firstMessage(staticKey.publicKey);
    expect(
      reasonOf(() =>
        acceptMeshInitiator({
          staticKey,
          first,
          features: 0,
          crypto: nobleMeshCrypto(randomBytes),
        }),
      ),
    ).toBe("invalid_input");
  });
});
