import { describe, expect, it } from "@effect/vitest";

import {
  createMeshRouter,
  MESH_ROUTE_DOWN_AFTER_FAILURES,
  MESH_ROUTE_MAX_CANDIDATES,
  MESH_ROUTE_PROBE_BURST,
  MESH_ROUTE_PROBE_INTERVAL_MS,
  MESH_ROUTE_PROBE_REFILL_MS,
  MESH_ROUTE_SWITCH_DWELL_MS,
  type MeshRouteCandidate,
} from "./routes.ts";

const route = (key: string): MeshRouteCandidate => ({ key, kind: "direct" });
const keys = (routes: ReadonlyArray<MeshRouteCandidate>) =>
  routes.map((candidate) => candidate.key);

const failUntilDown = (router: ReturnType<typeof createMeshRouter>, key: string, nowMs: number) => {
  for (let attempt = 0; attempt < MESH_ROUTE_DOWN_AFTER_FAILURES; attempt++) {
    router.failed(key, nowMs);
  }
};

describe("mesh route choice", () => {
  it("dials a route that completed its handshake before one that failed", () => {
    const router = createMeshRouter();
    router.update([route("dead"), route("live")], 0);
    failUntilDown(router, "dead", 0);
    router.succeeded("live", 40, 0);

    expect(router.active?.key).toBe("live");
    expect(keys(router.order())).toEqual(["live", "dead"]);
  });

  it("takes the standby at once when the active route stops completing handshakes", () => {
    const router = createMeshRouter();
    router.update([route("lan"), route("tailnet")], 0);
    router.succeeded("lan", 2, 0);
    router.succeeded("tailnet", 30, 0);
    expect(router.active?.key).toBe("lan");
    expect(router.standby?.key).toBe("tailnet");

    // One missed handshake is not enough to move...
    router.failed("lan", 1_000);
    expect(router.active?.key).toBe("lan");
    // ...but a route that is down is left at once, with no dwell.
    router.failed("lan", 1_001);
    expect(router.active?.key).toBe("tailnet");
    expect(keys(router.order())[0]).toBe("tailnet");
  });

  it("moves to a clearly cheaper route found after the interfaces change", () => {
    const router = createMeshRouter();
    router.update([route("wifi"), route("ethernet")], 0);
    router.succeeded("wifi", 50, 0);
    router.failed("ethernet", 0);
    router.failed("ethernet", 0);
    expect(router.active?.key).toBe("wifi");

    // A cable goes in: every figure is suspect, and every route is measured again at once.
    router.networkChanged();
    expect(keys(router.dueProbes(1_000)).toSorted()).toEqual(["ethernet", "wifi"]);
    router.succeeded("ethernet", 3, 1_000);
    expect(router.active?.key).toBe("ethernet");
  });

  it("does not move between routes that cost about the same", () => {
    const router = createMeshRouter();
    router.update([route("a"), route("b")], 0);
    router.succeeded("a", 10, 0);
    router.succeeded("b", 11, 0);
    let switches = 0;
    let previous = router.active?.key;
    // Two routes of equal cost under jitter, measured for an hour.
    for (let step = 1; step <= 120; step++) {
      const nowMs = step * MESH_ROUTE_PROBE_INTERVAL_MS;
      const jitter = step % 2 === 0 ? 4 : -4;
      router.succeeded("a", 10 + jitter, nowMs);
      router.succeeded("b", 10 - jitter, nowMs);
      if (router.active?.key !== previous) switches += 1;
      previous = router.active?.key;
    }
    expect(switches).toBe(0);
  });

  it("moves to a much cheaper route only once the last switch has settled", () => {
    const router = createMeshRouter();
    router.update([route("slow"), route("fast")], 0);
    router.succeeded("slow", 200, 0);
    router.succeeded("fast", 5, 1);
    expect(router.active?.key).toBe("slow");
    router.succeeded("fast", 5, MESH_ROUTE_SWITCH_DWELL_MS);
    expect(router.active?.key).toBe("fast");
  });

  it("asks for no more handshakes per machine than its budget, however often networks change", () => {
    const router = createMeshRouter();
    const many = Array.from({ length: MESH_ROUTE_MAX_CANDIDATES * 3 }, (_, index) =>
      route(`http://10.0.0.${index}:3773`),
    );
    router.update(many, 0);
    const spanMs = 10 * 60_000;
    let asked = 0;
    for (let nowMs = 0; nowMs <= spanMs; nowMs += 100) {
      router.networkChanged();
      for (const probe of router.dueProbes(nowMs)) {
        asked += 1;
        router.failed(probe.key, nowMs);
      }
    }
    expect(router.order().length).toBe(MESH_ROUTE_MAX_CANDIDATES);
    expect(asked).toBeLessThanOrEqual(
      MESH_ROUTE_PROBE_BURST + Math.floor(spanMs / MESH_ROUTE_PROBE_REFILL_MS),
    );
  });

  it("keeps what it measured about routes that are still known", () => {
    const router = createMeshRouter();
    router.update([route("a"), route("b")], 0);
    router.succeeded("b", 5, 0);
    router.update([route("a"), route("b"), route("c")], 1);
    expect(router.active?.key).toBe("b");
    router.update([route("a")], 2);
    expect(router.active).toBeUndefined();
    expect(keys(router.order())).toEqual(["a"]);
  });
});
