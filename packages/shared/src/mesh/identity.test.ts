import { describe, expect, it } from "@effect/vitest";
import { EnvironmentId } from "@t3tools/contracts";
import * as Base64Url from "effect/encoding/Base64Url";
import * as Hex from "effect/encoding/Hex";
import * as Result from "effect/Result";

import {
  meshIdentityFingerprint,
  meshIdentityFingerprintMatches,
  MESH_PRESENCE_MAX_LIFETIME_SECONDS,
  MESH_IDENTITY_PROOF_NONCE_BYTES,
  signMeshIdentityProof,
  signMeshInitiatorHello,
  signMeshPresence,
  signMeshStaticKeyCertificate,
  verifyMeshIdentityProof,
  verifyMeshInitiatorHello,
  verifyMeshPresence,
  verifyMeshStaticKeyCertificate,
} from "./identity.ts";
import { generateMeshIdentityKeyPair, generateNoiseKeyPair } from "./keys.testkit.ts";
import { failureOf } from "./errors.testkit.ts";
import { presenceMessage } from "./signedMessage.ts";
import { ed25519 } from "@noble/curves/ed25519";

const environmentId = EnvironmentId.make("env-mesh");
const otherEnvironmentId = EnvironmentId.make("env-other");
const notAfter = 2_000_000_000;

function certified() {
  const identity = generateMeshIdentityKeyPair();
  const staticKey = generateNoiseKeyPair();
  const certificate = signMeshStaticKeyCertificate({
    identityPrivateKey: identity.privateKey,
    environmentId,
    staticPublicKey: staticKey.publicKey,
    notAfter,
  });
  const expected = {
    identityPublicKey: identity.publicKey,
    environmentId,
    nowSeconds: notAfter - 1,
  };
  return { identity, staticKey, certificate, expected };
}

const BASE64URL = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
// Sets a padding bit of the last character: the same bytes, spelt non-canonically.
const respell = (text: string) =>
  text.slice(0, -1) + BASE64URL.charAt(BASE64URL.indexOf(text.slice(-1)) ^ 1);

describe("mesh static key certificate", () => {
  it("verifies after a JSON round trip and yields the certified static key", () => {
    const { staticKey, certificate, expected } = certified();
    const received: unknown = JSON.parse(JSON.stringify(certificate));
    expect(verifyMeshStaticKeyCertificate(received, expected)).toEqual({
      ok: true,
      staticPublicKey: staticKey.publicKey,
      notAfter,
    });
  });

  it("rejects a certificate signed by a key other than the pinned identity", () => {
    const { certificate, expected } = certified();
    const imposter = generateMeshIdentityKeyPair();
    expect(
      verifyMeshStaticKeyCertificate(certificate, {
        ...expected,
        identityPublicKey: imposter.publicKey,
      }),
    ).toEqual({ ok: false, reason: "invalid_signature" });
  });

  it.each([
    ["the static key", { staticKey: Base64Url.encode(generateNoiseKeyPair().publicKey) }],
    ["the expiry", { notAfter: notAfter + 1 }],
  ])("rejects a certificate whose %s was changed after signing", (_field, change) => {
    const { certificate, expected } = certified();
    expect(
      verifyMeshStaticKeyCertificate({ ...certificate, ...change }, { ...expected, nowSeconds: 0 }),
    ).toEqual({ ok: false, reason: "invalid_signature" });
  });

  it("rejects a certificate for another environment, even one signed by the same key", () => {
    const { identity, staticKey, expected } = certified();
    const forOther = signMeshStaticKeyCertificate({
      identityPrivateKey: identity.privateKey,
      environmentId: otherEnvironmentId,
      staticPublicKey: staticKey.publicKey,
      notAfter,
    });
    expect(verifyMeshStaticKeyCertificate(forOther, expected)).toEqual({
      ok: false,
      reason: "environment_mismatch",
    });
    expect(verifyMeshStaticKeyCertificate({ ...forOther, environmentId }, expected)).toEqual({
      ok: false,
      reason: "invalid_signature",
    });
  });

  it("checks a certificate's signature before its expiry or environment", () => {
    const { certificate, expected } = certified();
    // An impostor's certificate, stale and for another environment: what it says is not the
    // identity's, so it fails as unsigned, never as a clock or environment problem.
    const forged = {
      ...certificate,
      environmentId: EnvironmentId.make("environment-elsewhere"),
      signature: signMeshStaticKeyCertificate({
        identityPrivateKey: generateMeshIdentityKeyPair().privateKey,
        environmentId,
        staticPublicKey: generateNoiseKeyPair().publicKey,
        notAfter,
      }).signature,
    };
    expect(verifyMeshStaticKeyCertificate(forged, { ...expected, nowSeconds: notAfter })).toEqual({
      ok: false,
      reason: "invalid_signature",
    });
    expect(
      verifyMeshStaticKeyCertificate(
        { ...certificate, signature: forged.signature },
        { ...expected, nowSeconds: notAfter + 1 },
      ),
    ).toEqual({ ok: false, reason: "invalid_signature" });
  });

  it("rejects a certificate at and after its expiry", () => {
    const { certificate, expected } = certified();
    expect(
      verifyMeshStaticKeyCertificate(certificate, { ...expected, nowSeconds: notAfter }),
    ).toEqual({
      ok: false,
      reason: "expired",
    });
  });

  it("rejects a malformed certificate before checking its signature", () => {
    const { certificate, expected } = certified();
    const malformed: ReadonlyArray<unknown> = [
      undefined,
      "certificate",
      { ...certificate, signature: undefined },
      { ...certificate, staticKey: certificate.staticKey.slice(1) },
      { ...certificate, staticKey: respell(certificate.staticKey) },
      { ...certificate, signature: respell(certificate.signature) },
      { ...certificate, notAfter: 1.5 },
      { ...certificate, notAfter: 0 },
      { ...certificate, environmentId: " " },
    ];
    expect(malformed.map((value) => verifyMeshStaticKeyCertificate(value, expected))).toEqual(
      malformed.map(() => ({ ok: false, reason: "malformed" })),
    );
  });
  it.each([Number.NaN, Number.POSITIVE_INFINITY, Number.NEGATIVE_INFINITY, 1.5, 2 ** 53])(
    "refuses to judge expiry against a clock reading of %s",
    (nowSeconds) => {
      const { certificate, expected } = certified();
      expect(verifyMeshStaticKeyCertificate(certificate, { ...expected, nowSeconds })).toEqual({
        ok: false,
        reason: "invalid_input",
      });
    },
  );

  it("returns a result rather than throwing for a pinned key of the wrong length", () => {
    const { certificate, expected } = certified();
    expect(
      verifyMeshStaticKeyCertificate(certificate, {
        ...expected,
        identityPublicKey: new Uint8Array(31),
      }),
    ).toEqual({ ok: false, reason: "invalid_input" });
  });

  it("does not accept an initiator hello signature as a certificate", () => {
    const { identity, certificate, expected } = certified();
    const hello = signMeshInitiatorHello({
      identityPrivateKey: identity.privateKey,
      environmentId,
      handshakeHash: new Uint8Array(32).fill(7),
    });
    expect(
      verifyMeshStaticKeyCertificate({ ...certificate, signature: hello.signature }, expected),
    ).toEqual({ ok: false, reason: "invalid_signature" });
  });

  it.each([
    ["a static key of the wrong length", { staticPublicKey: new Uint8Array(31) }],
    ["a fractional expiry", { notAfter: 1.5 }],
    ["a zero expiry", { notAfter: 0 }],
  ])("refuses to sign %s", (_input, change) => {
    const identity = generateMeshIdentityKeyPair();
    expect(
      failureOf(() =>
        signMeshStaticKeyCertificate({
          identityPrivateKey: identity.privateKey,
          environmentId,
          staticPublicKey: generateNoiseKeyPair().publicKey,
          notAfter,
          ...change,
        }),
      ),
    ).toEqual({ reason: "invalid_input", fatal: false });
  });
});

describe("mesh initiator hello", () => {
  const handshakeHash = new Uint8Array(32).fill(7);

  function hello() {
    const identity = generateMeshIdentityKeyPair();
    const signed = signMeshInitiatorHello({
      identityPrivateKey: identity.privateKey,
      environmentId,
      handshakeHash,
    });
    const pins = new Map([[environmentId, identity.publicKey]]);
    return { identity, signed, pinnedIdentityKey: (id: EnvironmentId) => pins.get(id) };
  }

  it("binds the initiator's pinned identity to the channel's handshake hash", () => {
    const { signed, pinnedIdentityKey } = hello();
    const received: unknown = JSON.parse(JSON.stringify(signed));
    expect(verifyMeshInitiatorHello(received, { handshakeHash, pinnedIdentityKey })).toEqual({
      ok: true,
      environmentId,
    });
    expect(
      verifyMeshInitiatorHello(signed, {
        handshakeHash: new Uint8Array(32).fill(8),
        pinnedIdentityKey,
      }),
    ).toEqual({ ok: false, reason: "invalid_signature" });
  });

  it("only tries a key pinned for the environment the hello names", () => {
    const { signed, pinnedIdentityKey } = hello();
    const imposter = generateMeshIdentityKeyPair();
    expect(
      verifyMeshInitiatorHello(signed, {
        handshakeHash,
        pinnedIdentityKey: () => imposter.publicKey,
      }),
    ).toEqual({ ok: false, reason: "invalid_signature" });
    expect(
      verifyMeshInitiatorHello(
        { ...signed, environmentId: otherEnvironmentId },
        { handshakeHash, pinnedIdentityKey },
      ),
    ).toEqual({ ok: false, reason: "unknown_environment" });
  });

  it("does not accept a certificate signature as an initiator hello", () => {
    const { identity, certificate } = certified();
    const pinnedIdentityKey = () => identity.publicKey;
    expect(
      verifyMeshInitiatorHello(
        { environmentId, signature: certificate.signature },
        { handshakeHash, pinnedIdentityKey },
      ),
    ).toEqual({ ok: false, reason: "invalid_signature" });
  });

  it("returns a result rather than throwing for a bad pinned key or handshake hash", () => {
    const { signed, pinnedIdentityKey } = hello();
    expect([
      verifyMeshInitiatorHello(signed, {
        handshakeHash,
        pinnedIdentityKey: () => new Uint8Array(33),
      }),
      verifyMeshInitiatorHello(signed, { handshakeHash: new Uint8Array(31), pinnedIdentityKey }),
    ]).toEqual([
      { ok: false, reason: "invalid_input" },
      { ok: false, reason: "invalid_input" },
    ]);
  });

  it("refuses to sign a handshake hash of the wrong length", () => {
    const identity = generateMeshIdentityKeyPair();
    expect(
      failureOf(() =>
        signMeshInitiatorHello({
          identityPrivateKey: identity.privateKey,
          environmentId,
          handshakeHash: new Uint8Array(31),
        }),
      ),
    ).toEqual({ reason: "invalid_input", fatal: false });
  });

  it("rejects a malformed hello", () => {
    const { signed, pinnedIdentityKey } = hello();
    expect(
      [{ environmentId }, { ...signed, signature: respell(signed.signature) }, null].map((value) =>
        verifyMeshInitiatorHello(value, { handshakeHash, pinnedIdentityKey }),
      ),
    ).toEqual([
      { ok: false, reason: "malformed" },
      { ok: false, reason: "malformed" },
      { ok: false, reason: "malformed" },
    ]);
  });
});

describe("mesh identity fingerprint", () => {
  // RFC 8032 section 7.1, test 1 public key; the digits are base32 of SHA-256(key)[0..20].
  const key = Result.getOrThrow(
    Hex.decode("d75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a"),
  );

  it("formats 160 bits of the key's SHA-256 as grouped base32", () => {
    expect(meshIdentityFingerprint(key)).toBe("EH7D-DX5B-KSRG-CYTL-7BKA-I36S-E4NX-X3KL");
  });

  it("matches a fingerprint however it was grouped or cased, and nothing else", () => {
    expect(
      [
        "EH7D-DX5B-KSRG-CYTL-7BKA-I36S-E4NX-X3KL",
        "eh7ddx5bksrgcytl7bkai36se4nxx3kl",
        "EH7D DX5B KSRG CYTL 7BKA I36S E4NX X3KL",
      ].map((candidate) => meshIdentityFingerprintMatches(key, candidate)),
    ).toEqual([true, true, true]);
    expect(
      ["EH7D-DX5B-KSRG-CYTL-7BKA-I36S-E4NX-X3KM", "EH7D-DX5B-KSRG-CYTL-7BKA-I36S-E4NX", ""].map(
        (candidate) => meshIdentityFingerprintMatches(key, candidate),
      ),
    ).toEqual([false, false, false]);
  });
});

describe("mesh presence", () => {
  const issuedAt = 1_900_000_000;
  const present = () => {
    const identity = generateMeshIdentityKeyPair();
    const presence = signMeshPresence({
      identityPrivateKey: identity.privateKey,
      environmentId,
      label: "Studio Mac",
      urls: ["https://studio.example.test"],
      issuedAt,
      notAfter: issuedAt + 90,
    });
    return { identity, presence };
  };

  it("verifies after a JSON round trip and names the signer's fingerprint", () => {
    const { identity, presence } = present();
    const received: unknown = JSON.parse(JSON.stringify(presence));
    expect(verifyMeshPresence(received, issuedAt + 1)).toEqual({
      ok: true,
      environmentId,
      label: "Studio Mac",
      identityPublicKey: identity.publicKey,
      fingerprint: meshIdentityFingerprint(identity.publicKey),
      urls: ["https://studio.example.test"],
      notAfter: issuedAt + 90,
    });
  });

  it("rejects a statement whose name, addresses or environment were changed after signing", () => {
    const { presence } = present();
    for (const tampered of [
      { ...presence, label: "Someone Else" },
      { ...presence, urls: ["https://attacker.example.test"] },
      { ...presence, environmentId: otherEnvironmentId },
      { ...presence, notAfter: presence.notAfter + 1 },
    ]) {
      expect(verifyMeshPresence(tampered, issuedAt + 1)).toEqual({
        ok: false,
        reason: "invalid_signature",
      });
    }
  });

  it("rejects another key claiming a statement, so no machine can wear another's fingerprint", () => {
    const { presence } = present();
    const imposter = generateMeshIdentityKeyPair();
    expect(
      verifyMeshPresence(
        { ...presence, identityKey: Base64Url.encode(imposter.publicKey) },
        issuedAt + 1,
      ),
    ).toEqual({ ok: false, reason: "invalid_signature" });
  });

  it("refuses a statement once it expires, before it is issued, or with a long lifetime", () => {
    const { presence } = present();
    expect(verifyMeshPresence(presence, presence.notAfter)).toEqual({
      ok: false,
      reason: "expired",
    });
    expect(verifyMeshPresence(presence, issuedAt - 61)).toEqual({
      ok: false,
      reason: "not_yet_valid",
    });
    const identity = generateMeshIdentityKeyPair();
    expect(() =>
      signMeshPresence({
        identityPrivateKey: identity.privateKey,
        environmentId,
        label: "Long",
        urls: [],
        issuedAt,
        notAfter: issuedAt + MESH_PRESENCE_MAX_LIFETIME_SECONDS + 1,
      }),
    ).toThrow();
    expect(
      verifyMeshPresence(
        { ...presence, notAfter: issuedAt + MESH_PRESENCE_MAX_LIFETIME_SECONDS + 1 },
        issuedAt + 1,
      ),
    ).toEqual({ ok: false, reason: "malformed" });
  });

  it("rejects a non-canonical key spelling and a malformed statement", () => {
    const { presence } = present();
    expect(
      verifyMeshPresence({ ...presence, identityKey: respell(presence.identityKey) }, issuedAt + 1),
    ).toEqual({ ok: false, reason: "malformed" });
    expect(verifyMeshPresence({ environmentId }, issuedAt + 1)).toEqual({
      ok: false,
      reason: "malformed",
    });
    expect(verifyMeshPresence(presence, Number.NaN)).toEqual({
      ok: false,
      reason: "invalid_input",
    });
  });
});

describe("mesh presence limits", () => {
  const issuedAt = 1_900_000_000;
  const identity = generateMeshIdentityKeyPair();
  const presence = signMeshPresence({
    identityPrivateKey: identity.privateKey,
    environmentId,
    label: "A",
    urls: [],
    issuedAt,
    notAfter: issuedAt + 90,
  });

  it("accepts a statement from up to the clock skew ahead, and until its last second", () => {
    expect(verifyMeshPresence(presence, issuedAt - 60).ok).toBe(true);
    expect(verifyMeshPresence(presence, issuedAt + 89).ok).toBe(true);
    expect(verifyMeshPresence(presence, issuedAt - 61)).toEqual({
      ok: false,
      reason: "not_yet_valid",
    });
  });

  // Signed directly, as an attacker would: a correct signer refuses to make these.
  const signedAnyway = (label: string, urls: ReadonlyArray<string>) => {
    const body = { environmentId, label, urls, issuedAt, notAfter: issuedAt + 90 };
    return {
      ...body,
      identityKey: Base64Url.encode(identity.publicKey),
      signature: Base64Url.encode(
        ed25519.sign(presenceMessage(body, identity.publicKey), identity.privateKey),
      ),
    };
  };

  it("rejects, though signed, a blank or padded address the listing could not store", () => {
    for (const urls of [["   "], [" https://a.example.test"], ["https://a.example.test\n"]]) {
      expect(verifyMeshPresence(signedAnyway("A", urls), issuedAt + 1)).toEqual({
        ok: false,
        reason: "malformed",
      });
    }
    expect(verifyMeshPresence(signedAnyway("A", ["https://a.example.test"]), issuedAt + 1).ok).toBe(
      true,
    );
  });

  it("rejects, though signed, a name with control characters a terminal would act on", () => {
    for (const label of ["A\u001b]52;c;eA==\u0007", "A\nfake entry", "A\u009b2J", "A\u007f"]) {
      expect(verifyMeshPresence(signedAnyway(label, []), issuedAt + 1)).toEqual({
        ok: false,
        reason: "malformed",
      });
    }
    expect(() =>
      signMeshPresence({
        identityPrivateKey: identity.privateKey,
        environmentId,
        label: "A\u001b[2J",
        urls: [],
        issuedAt,
        notAfter: issuedAt + 90,
      }),
    ).toThrow();
  });
});

describe("mesh identity proof", () => {
  const identity = generateMeshIdentityKeyPair();
  const nonce = new Uint8Array(MESH_IDENTITY_PROOF_NONCE_BYTES).fill(7);
  const origin = "http://192.168.1.20:3773";
  const signature = signMeshIdentityProof({
    identityPrivateKey: identity.privateKey,
    environmentId,
    nonce,
    origin,
  });
  const expected = { identityPublicKey: identity.publicKey, environmentId, nonce, origin };

  it("verifies only for the key, environment, nonce and address it was made for", () => {
    expect(verifyMeshIdentityProof({ ...expected, signature })).toBe(true);
    for (const changed of [
      { identityPublicKey: generateMeshIdentityKeyPair().publicKey },
      { environmentId: otherEnvironmentId },
      { nonce: new Uint8Array(MESH_IDENTITY_PROOF_NONCE_BYTES).fill(8) },
      { origin: "http://192.168.1.21:3773" },
      { signature: respell(signature) },
      { signature: "" },
    ]) {
      expect(verifyMeshIdentityProof({ ...expected, signature, ...changed })).toBe(false);
    }
  });
});
