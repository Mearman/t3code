import { describe, expect, it } from "@effect/vitest";
import { EnvironmentId } from "@t3tools/contracts";

import { generateMeshIdentityKeyPair } from "./keys.testkit.ts";
import {
  decodeMeshDiscoveryPacket,
  encodeMeshDiscoveryPacket,
  MESH_DISCOVERY_MAX_PACKET_BYTES,
} from "./discovery.ts";
import {
  MESH_PRESENCE_MAX_LABEL_LENGTH,
  MESH_PRESENCE_MAX_URL_LENGTH,
  MESH_PRESENCE_MAX_URLS,
  signMeshPresence,
  verifyMeshPresence,
} from "./identity.ts";

const utf8 = new TextEncoder();

describe("mesh discovery packets", () => {
  it("carries a presence statement that still verifies at the receiver", () => {
    const identity = generateMeshIdentityKeyPair();
    const presence = signMeshPresence({
      identityPrivateKey: identity.privateKey,
      environmentId: EnvironmentId.make("env-a"),
      label: "A",
      urls: ["https://a.example.test"],
      issuedAt: 1_900_000_000,
      notAfter: 1_900_000_090,
    });
    const bytes = encodeMeshDiscoveryPacket({ type: "presence", presence });
    expect(bytes).toBeDefined();
    const decoded = decodeMeshDiscoveryPacket(bytes!);
    expect(decoded?.type).toBe("presence");
    expect(
      decoded?.type === "presence" && verifyMeshPresence(decoded.presence, 1_900_000_001).ok,
    ).toBe(true);
    expect(decodeMeshDiscoveryPacket(encodeMeshDiscoveryPacket({ type: "query" })!)).toEqual({
      type: "query",
    });
  });

  it("refuses to encode a statement that would not fit in one datagram", () => {
    const identity = generateMeshIdentityKeyPair();
    const presence = signMeshPresence({
      identityPrivateKey: identity.privateKey,
      environmentId: EnvironmentId.make("e".repeat(64)),
      label: "é".repeat(MESH_PRESENCE_MAX_LABEL_LENGTH),
      urls: Array.from({ length: MESH_PRESENCE_MAX_URLS }, (_, index) =>
        `https://${index}.example.test/`.padEnd(MESH_PRESENCE_MAX_URL_LENGTH, "a"),
      ),
      issuedAt: 1_900_000_000,
      notAfter: 1_900_000_090,
    });
    // The sender learns so and sends fewer addresses, rather than the network fragmenting it.
    expect(encodeMeshDiscoveryPacket({ type: "presence", presence })).toBeUndefined();
  });

  it("drops another protocol version, invalid UTF-8, oversized and non-JSON datagrams", () => {
    for (const bytes of [
      utf8.encode(JSON.stringify({ protocol: "t3code-mesh/v2", type: "query" })),
      new Uint8Array([0xff, 0xfe, 0x7b]),
      new Uint8Array(MESH_DISCOVERY_MAX_PACKET_BYTES + 1).fill(0x20),
      utf8.encode("hello"),
    ]) {
      expect(decodeMeshDiscoveryPacket(bytes)).toBeUndefined();
    }
  });
});
