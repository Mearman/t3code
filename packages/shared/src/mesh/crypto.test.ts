import { describe, expect, it } from "@effect/vitest";
import { ed25519 } from "@noble/curves/ed25519";

import { nobleMeshPrimitives } from "./crypto.ts";

// The identity point with y written as p + 1 (little-endian, sign bit clear): a valid point in a non-canonical encoding.
const NON_CANONICAL_IDENTITY = Uint8Array.from({ length: 32 }, (_, index) =>
  index === 0 ? 0xee : index === 31 ? 0x7f : 0xff,
);

describe("the noble primitives", () => {
  it("refuse an Ed25519 signature in a non-canonical encoding that ZIP-215 would accept", () => {
    // R and A the identity, S zero: [S]B = R + [k]A holds for any message.
    const signature = new Uint8Array(64);
    signature.set(NON_CANONICAL_IDENTITY, 0);
    const message = new TextEncoder().encode("certificate");
    expect({
      strict: nobleMeshPrimitives.ed25519Verify(signature, message, NON_CANONICAL_IDENTITY),
      zip215: ed25519.verify(signature, message, NON_CANONICAL_IDENTITY, { zip215: true }),
    }).toEqual({ strict: false, zip215: true });
  });
});
