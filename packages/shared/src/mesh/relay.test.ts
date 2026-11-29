import { describe, expect, it } from "@effect/vitest";

import {
  createMeshRelayAdmissions,
  MESH_RELAY_DEFAULT_LIMITS,
  meshRelayRouteCandidate,
  normaliseMeshFingerprint,
} from "./relay.ts";

// Grouped and in lower case, as a person might type it.
const FINGERPRINT = "abcd-efgh-ijkl-mnop-qrst-uvwx-yz23-4567";
const NORMALISED = "ABCDEFGHIJKLMNOPQRSTUVWXYZ234567";

describe("mesh relay", () => {
  it("names a relay route by the fingerprint it goes through, however it was written", () => {
    expect(meshRelayRouteCandidate(FINGERPRINT)).toEqual({
      key: `relay:${NORMALISED}`,
      kind: "relay",
      via: NORMALISED,
    });
    expect(normaliseMeshFingerprint("not a fingerprint")).toBeUndefined();
    expect(meshRelayRouteCandidate("not a fingerprint")).toBeUndefined();
  });

  it("refills a source's allowance over time, and not by reopening a channel", () => {
    let now = 0;
    const admissions = createMeshRelayAdmissions(
      { ...MESH_RELAY_DEFAULT_LIMITS, burstBytesPerSource: 100, bytesPerSecondPerSource: 10 },
      () => now,
    );
    const first = admissions.acquire("a");
    expect(first?.spend(100)).toBe(true);
    expect(first?.spend(1)).toBe(false);
    first?.release();
    expect(admissions.acquire("a")).toBeUndefined();
    expect(admissions.acquire("b")).toBeDefined();
    now = 1_000;
    expect(admissions.acquire("a")?.spend(9)).toBe(true);
  });

  it("counts channels from every source together and from each", () => {
    const admissions = createMeshRelayAdmissions(
      { ...MESH_RELAY_DEFAULT_LIMITS, maxChannels: 2, maxChannelsPerSource: 1 },
      () => 0,
    );
    const a = admissions.acquire("a");
    expect(admissions.acquire("a")).toBeUndefined();
    expect(admissions.acquire("b")).toBeDefined();
    expect(admissions.acquire("c")).toBeUndefined();
    a?.release();
    a?.release();
    expect(admissions.open).toBe(1);
    expect(admissions.acquire("c")).toBeDefined();
  });

  it("shares a source's slots among the callers it names, none taking more than its own", () => {
    const admissions = createMeshRelayAdmissions(
      { ...MESH_RELAY_DEFAULT_LIMITS, maxChannelsPerSource: 3, maxChannelsPerCaller: 1 },
      () => 0,
    );
    expect(admissions.acquire("b", "a1")).toBeDefined();
    expect(admissions.acquire("b", "a1")).toBeUndefined();
    const second = admissions.acquire("b", "a2");
    expect(second).toBeDefined();
    expect(admissions.acquire("b", "a3")).toBeDefined();
    // However many callers it names, a source holds no more than its own share.
    expect(admissions.acquire("b", "a4")).toBeUndefined();
    second?.release();
    expect(admissions.acquire("b", "a4")).toBeDefined();
  });

  it("counts a caller's share within the relay that names it, not across relays", () => {
    const admissions = createMeshRelayAdmissions(
      { ...MESH_RELAY_DEFAULT_LIMITS, maxChannelsPerCaller: 1 },
      () => 0,
    );
    // Caller names are each relay's own, so two relays naming the same one never collide.
    expect(admissions.acquire("b", "a1")).toBeDefined();
    expect(admissions.acquire("d", "a1")).toBeDefined();
    expect(admissions.acquire("b", "a1")).toBeUndefined();
  });
});
