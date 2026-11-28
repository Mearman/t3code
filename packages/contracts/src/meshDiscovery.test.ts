import { describe, expect, it } from "vite-plus/test";
import * as Schema from "effect/Schema";

import {
  containsControlCharacters,
  MESH_IDENTITY_PROOF_MAX_ORIGIN_LENGTH,
  MeshIdentityProofRequest,
  printableText,
} from "./meshDiscovery.ts";

const decodeRequest = Schema.decodeUnknownResult(MeshIdentityProofRequest);
const nonce = "A".repeat(43);

describe("mesh identity proof request", () => {
  it("takes an origin of up to 256 characters and refuses a longer one", () => {
    const origin = (length: number) => `https://${"a".repeat(length - "https://".length)}`;
    expect(MESH_IDENTITY_PROOF_MAX_ORIGIN_LENGTH).toBe(256);
    expect(decodeRequest({ nonce, origin: origin(256) })._tag).toBe("Success");
    expect(decodeRequest({ nonce, origin: origin(257) })._tag).toBe("Failure");
    expect(decodeRequest({ nonce: "short", origin: "https://a.test" })._tag).toBe("Failure");
  });
});

describe("text from another machine", () => {
  it("finds and replaces C0, DEL and C1 characters, and leaves other text as it is", () => {
    for (const hostile of ["\u001b]52;c;eA==\u0007", "a\nb", "\u007f", "\u009b2J", "\u0000"]) {
      expect(containsControlCharacters(hostile)).toBe(true);
      expect(containsControlCharacters(printableText(hostile))).toBe(false);
    }
    expect(printableText("Studio Mac é")).toBe("Studio Mac é");
  });
});
