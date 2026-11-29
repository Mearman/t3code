import { describe, expect, it } from "@effect/vitest";

import { createMeshKeepalive, MESH_KEEPALIVE_MAX_MISSES } from "./keepalive.ts";

const counter = (value: bigint) => {
  const out = new Uint8Array(8);
  new DataView(out.buffer).setBigUint64(0, value);
  return out;
};

function keepalive() {
  const pings: Array<bigint> = [];
  let missed = 0;
  const machine = createMeshKeepalive({
    ping: (payload) => pings.push(new DataView(payload.buffer).getBigUint64(0)),
    onMissed: () => {
      missed += 1;
    },
  });
  return { machine, pings, missed: () => missed };
}

describe("mesh keepalive", () => {
  it("reports a quiet route once, after exactly the miss limit of unanswered pings", () => {
    const k = keepalive();
    for (let tick = 0; tick < MESH_KEEPALIVE_MAX_MISSES; tick += 1) {
      k.machine.tick();
      expect(k.missed()).toBe(0);
    }
    expect(k.pings).toEqual([1n, 2n, 3n].slice(0, MESH_KEEPALIVE_MAX_MISSES));
    k.machine.tick();
    expect(k.missed()).toBe(1);
    k.machine.tick();
    expect(k.missed()).toBe(1);
    expect(k.pings.length).toBe(MESH_KEEPALIVE_MAX_MISSES);
  });

  it("never pings a busy route, and counts its traffic as an answer however slow", () => {
    const k = keepalive();
    for (let tick = 0; tick < MESH_KEEPALIVE_MAX_MISSES * 4; tick += 1) {
      k.machine.traffic();
      k.machine.tick();
    }
    expect(k.pings).toEqual([]);
    expect(k.missed()).toBe(0);
    // Traffic after unanswered pings, short of the limit, starts the count again.
    k.machine.tick();
    k.machine.tick();
    k.machine.traffic();
    k.machine.tick();
    for (let tick = 0; tick < MESH_KEEPALIVE_MAX_MISSES; tick += 1) k.machine.tick();
    expect(k.missed()).toBe(0);
  });

  it("takes only a PONG echoing the latest PING as its answer", () => {
    const k = keepalive();
    // An unsolicited PONG, with nothing outstanding, is not an answer.
    k.machine.pong(counter(0n));
    k.machine.tick();
    expect(k.pings).toEqual([1n]);
    k.machine.tick();
    // A stale PONG answering the first PING is not an answer to the second.
    k.machine.pong(counter(1n));
    k.machine.tick();
    for (let tick = 0; tick < MESH_KEEPALIVE_MAX_MISSES - 3; tick += 1) k.machine.tick();
    k.machine.tick();
    expect(k.missed()).toBe(1);

    const answered = keepalive();
    for (let tick = 0; tick < MESH_KEEPALIVE_MAX_MISSES * 4; tick += 1) {
      answered.machine.tick();
      const last = answered.pings.at(-1);
      if (last !== undefined) answered.machine.pong(counter(last));
    }
    expect(answered.missed()).toBe(0);
  });
});
