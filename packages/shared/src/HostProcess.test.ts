import * as NodeOS from "node:os";

import { assert, it } from "@effect/vitest";
import * as Effect from "effect/Effect";

import * as HostProcess from "./HostProcess.ts";

it.effect("reads the machine's interfaces afresh on every call by default", () =>
  Effect.gen(function* () {
    const read = yield* HostProcess.NetworkInterfaces;
    const first = read();
    assert.deepEqual(
      Object.keys(first).toSorted(),
      Object.keys(NodeOS.networkInterfaces()).toSorted(),
    );
    // A new object each time, so a change between calls is seen.
    assert.notStrictEqual(read(), first);
  }),
);
