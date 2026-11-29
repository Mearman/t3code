import { describe, expect, it } from "@effect/vitest";

import { meshFailureIsBlocking, MeshTransportFailure } from "./failure.ts";

// Every failure value, so a new one fails to compile here until it is placed.
const BLOCKING: Record<MeshTransportFailure, boolean> = {
  invalid_request: true,
  not_pinned: true,
  identity_changed: true,
  identity_refused: true,
  certificate_expired: true,
  random_failed: true,
  incompatible: true,
  unreachable: false,
  closed: false,
};

describe("meshFailureIsBlocking", () => {
  it.each(MeshTransportFailure.literals)("classes %s", (failure) => {
    expect(meshFailureIsBlocking(failure)).toBe(BLOCKING[failure]);
  });
});
