import { describe, expect, it } from "vite-plus/test";

import { isMeshDomainHost } from "./origin.ts";

describe("isMeshDomainHost", () => {
  it.each([
    "t3-mesh.invalid",
    "T3-MESH.INVALID",
    "t3-mesh.invalid.",
    "abcdefghijklmnopqrstuvwxyz234567.t3-mesh.invalid",
    "not-a-fingerprint.t3-mesh.invalid",
    "a.b.t3-mesh.invalid",
  ])("holds for %s", (host) => {
    expect(isMeshDomainHost(host)).toBe(true);
  });

  it.each(["t3-mesh.invalid.example", "xt3-mesh.invalid", "invalid", "localhost", ""])(
    "does not hold for %s",
    (host) => {
      expect(isMeshDomainHost(host)).toBe(false);
    },
  );
});
