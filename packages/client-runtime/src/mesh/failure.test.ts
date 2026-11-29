import { describe, expect, it } from "@effect/vitest";

import { meshFailureIsBlocking, MeshTransportFailure } from "./failure.ts";

// What each failure means for the user, from the mesh failure states of the connection model: a blocked state needs something other than time (pairing again, a fresh credential, a clock, a setting, an update, a fixed platform); a transient one is retried by the supervisor.
const BLOCKED_STATES: ReadonlyArray<MeshTransportFailure> = [
  "identity_refused",
  "identity_changed",
  "credential_refused",
  "permission_refused",
  "certificate_expired",
  "incompatible",
  "unsupported_socket",
  "not_pinned",
  "invalid_request",
  "random_failed",
];
const TRANSIENT_STATES: ReadonlyArray<MeshTransportFailure> = [
  "unreachable",
  "closed",
  "queue_full",
  "busy",
  "server_error",
];

describe("meshFailureIsBlocking", () => {
  it("places every failure in exactly one of the two lists", () => {
    expect([...BLOCKED_STATES, ...TRANSIENT_STATES].toSorted()).toEqual(
      [...MeshTransportFailure.literals].toSorted(),
    );
  });

  it.each(BLOCKED_STATES)("blocks on %s", (failure) => {
    expect(meshFailureIsBlocking(failure)).toBe(true);
  });

  it.each(TRANSIENT_STATES)("retries %s", (failure) => {
    expect(meshFailureIsBlocking(failure)).toBe(false);
  });
});
