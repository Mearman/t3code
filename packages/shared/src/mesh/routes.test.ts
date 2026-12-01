import { describe, expect, it } from "@effect/vitest";

import {
  createMeshRouter,
  MESH_ROUTE_BUSY_LIMIT,
  MESH_ROUTE_DIAL_REFILL_MS,
  MESH_ROUTE_DOWN_AFTER_FAILURES,
  MESH_ROUTE_DOWN_REPROBE_MS,
  MESH_ROUTE_KIND_COST_MS,
  MESH_ROUTE_MAX_CANDIDATES,
  MESH_ROUTE_PROBE_BURST,
  MESH_ROUTE_PROBE_INTERVAL_MS,
  MESH_ROUTE_PROBE_REFILL_MS,
  MESH_ROUTE_REPRICE_MS,
  MESH_ROUTE_SWITCH_DWELL_MS,
  type MeshRouteCandidate,
  type MeshRouteKind,
} from "./routes.ts";

type Direct = MeshRouteCandidate & { readonly kind: MeshRouteKind };
/**
 * Routes a router keeps, stated as a deployment relies on it. Fixtures are sized by this, never by
 * the constant, so a mutated bound fails the pin below instead of sizing a fixture by it.
 */
const STATED_MAX_CANDIDATES = 16;

const route = (key: string): Direct => ({ key, kind: "direct" });
const keys = (routes: ReadonlyArray<MeshRouteCandidate>) =>
  routes.map((candidate) => candidate.key);
const router = () => createMeshRouter<Direct>({ kindCostMs: MESH_ROUTE_KIND_COST_MS });

/** Handshakes that back a route's price before it is compared, as the router requires. */
const PRICE_SAMPLES = 3;

/** Prices `key` by a full window of handshakes at `rtt`, all at `nowMs`. */
const price = (routes: ReturnType<typeof router>, key: string, rtt: number, nowMs: number) => {
  for (let sample = 0; sample < PRICE_SAMPLES; sample++) routes.succeeded(key, rtt, nowMs);
};

/**
 * A router whose active route is `active` at `activeRtt`, with `other` measured at `otherRtt`,
 * each priced by a full window of handshakes.
 */
const settled = (activeRtt: number, otherRtt: number) => {
  const routes = router();
  routes.update([route("active"), route("other")], 0);
  for (let sample = 0; sample < PRICE_SAMPLES; sample++) {
    routes.succeeded("active", activeRtt, 0);
    routes.succeeded("other", otherRtt, 0);
  }
  return routes;
};

/**
 * One measuring round as the channel manager drives it, in its order, with `open` the route under the open channel: its pricing handshake is asked for first, then the due routes; the open one is checked for free, and answers. Every handshake takes the round trip `rtt` gives, or fails when it gives none; a failed one to the open route counts nothing, its channel shown alive.
 */
const round = (
  routes: ReturnType<typeof router>,
  nowMs: number,
  open: string | undefined,
  rtt: (key: string) => number | undefined,
) => {
  const priced = open !== undefined && routes.askToPrice(open, nowMs);
  const free = new Set(open === undefined ? [] : [open]);
  const due = routes.dueProbes(nowMs, free);
  if (open !== undefined && (priced || due.some((probe) => probe.key === open))) {
    routes.alive(open, nowMs);
  }
  for (const probe of due) {
    if (free.has(probe.key)) continue;
    const measured = rtt(probe.key);
    if (measured === undefined) routes.failed(probe.key, nowMs);
    else routes.succeeded(probe.key, measured, nowMs);
  }
  if (open === undefined || !priced) return;
  const measured = rtt(open);
  if (measured !== undefined) routes.succeeded(open, measured, nowMs);
};
const failUntilDown = (routes: ReturnType<typeof router>, key: string, nowMs: number) => {
  for (let attempt = 0; attempt < MESH_ROUTE_DOWN_AFTER_FAILURES; attempt++) {
    routes.failed(key, nowMs);
  }
};

describe("mesh route choice", () => {
  it("states how many routes it keeps", () => {
    expect(MESH_ROUTE_MAX_CANDIDATES).toBe(STATED_MAX_CANDIDATES);
  });

  it("dials a route that completed its handshake before one that failed", () => {
    const routes = router();
    routes.update([route("dead"), route("live")], 0);
    failUntilDown(routes, "dead", 0);
    routes.succeeded("live", 40, 0);

    expect(routes.active?.key).toBe("live");
    expect(keys(routes.order())).toEqual(["live", "dead"]);
  });

  it("dials routes it has not tried after the ones it knows work", () => {
    const routes = router();
    routes.update([route("untried"), route("live")], 0);
    routes.succeeded("live", 40, 0);
    expect(keys(routes.order())).toEqual(["live", "untried"]);
  });

  it("takes the standby at once when the active route stops completing handshakes", () => {
    const routes = settled(2, 30);
    expect(routes.active?.key).toBe("active");
    expect(routes.standby?.key).toBe("other");

    // Fewer misses than the limit are not enough to move...
    for (let miss = 1; miss < MESH_ROUTE_DOWN_AFTER_FAILURES; miss++) {
      routes.failed("active", 1_000);
      expect(routes.active?.key).toBe("active");
    }
    // ...but a route that is down is left at once, with no dwell.
    routes.failed("active", 1_001);
    expect(routes.active?.key).toBe("other");
    expect(keys(routes.order())[0]).toBe("other");
  });

  it("leaves a route reported down at once, without waiting for failed measurements", () => {
    const routes = settled(2, 30);
    routes.down("active", 1);
    expect(routes.isWorking("active")).toBe(false);
    expect(routes.active?.key).toBe("other");
    // It waits out its reprobe like any down route.
    expect(keys(routes.dueProbes(2))).not.toContain("active");
  });

  it("moves to a clearly cheaper route found after the interfaces change", () => {
    const routes = router();
    routes.update([route("wifi"), route("ethernet")], 0);
    price(routes, "wifi", 50, 0);
    failUntilDown(routes, "ethernet", 0);
    expect(routes.active?.key).toBe("wifi");

    // A cable goes in: every figure is suspect, and every route is measured again at once.
    routes.networkChanged();
    expect(keys(routes.dueProbes(1_000)).toSorted()).toEqual(["ethernet", "wifi"]);
    price(routes, "ethernet", 3, 1_000);
    expect(routes.active?.key).toBe("ethernet");
  });

  it("marks a route down after two failed measurements in a row, and not after one", () => {
    const routes = settled(2, 30);
    routes.failed("active", 1);
    expect(routes.isWorking("active")).toBe(true);
    routes.failed("active", 2);
    expect(routes.isWorking("active")).toBe(false);
  });

  it("marks a route down on its first failure after a network change, even after a busy answer", () => {
    const routes = settled(2, 30);
    routes.networkChanged();
    routes.busy("active", 1_000);
    routes.failed("active", 2_000);
    expect(routes.isWorking("active")).toBe(false);
  });

  it("takes a much cheaper route at once after a network change, even after a failover", () => {
    const routes = router();
    routes.update([route("a"), route("b"), route("c")], 0);
    price(routes, "a", 5, 0);
    price(routes, "b", 40, 0);
    price(routes, "c", 100, 0);
    routes.networkChanged();
    routes.failed("a", 1_000);
    expect(routes.active?.key).toBe("b");
    routes.succeeded("c", 3, 2_000);
    routes.succeeded("c", 3, 2_001);
    expect(routes.active?.key).toBe("c");
  });

  it("switches at exactly the ratio and exactly the margin, both inclusive", () => {
    const ratio = settled(100, 70);
    ratio.succeeded("other", 70, MESH_ROUTE_SWITCH_DWELL_MS);
    expect(ratio.active?.key).toBe("other");
    const margin = settled(20, 10);
    margin.succeeded("other", 10, MESH_ROUTE_SWITCH_DWELL_MS);
    expect(margin.active?.key).toBe("other");
  });

  it("measures every route at once after a network change, even ones just measured", () => {
    const routes = settled(2, 30);
    // Both were asked for a moment ago, so neither is due by its interval...
    expect(keys(routes.dueProbes(0)).toSorted()).toEqual(["active", "other"]);
    expect(keys(routes.dueProbes(1_000))).toEqual([]);
    // ...but a network change makes every one due at once.
    routes.networkChanged();
    expect(keys(routes.dueProbes(1_000)).toSorted()).toEqual(["active", "other"]);
  });

  it("marks a route down on its first failure after the interfaces change", () => {
    const routes = settled(2, 30);
    routes.networkChanged();
    routes.failed("active", 1_000);
    expect(routes.active?.key).toBe("other");
  });

  it("lets a cheaper route take over without the dwell once a network change is confirmed", () => {
    const routes = settled(50, 60);
    routes.networkChanged();
    routes.succeeded("other", 5, 1);
    routes.succeeded("other", 5, 2);
    expect(routes.active?.key).toBe("other");
  });

  it("adopts a new figure after two agreeing samples, not after one", () => {
    const routes = settled(20, 100);
    routes.succeeded("other", 5, MESH_ROUTE_SWITCH_DWELL_MS);
    expect(routes.active?.key).toBe("active");
    routes.succeeded("other", 5, MESH_ROUTE_SWITCH_DWELL_MS + 1);
    expect(routes.active?.key).toBe("other");
  });

  it("does not move away from a route priced only by one slow first handshake", () => {
    const routes = router();
    routes.update([route("active"), route("other")], 0);
    // The request's opening dial was slow; the other route is then measured at its real cost.
    routes.succeeded("active", 300, 0);
    for (let sample = 1; sample <= 3; sample++) {
      routes.succeeded("other", 180, sample * MESH_ROUTE_SWITCH_DWELL_MS);
    }
    expect(routes.active?.key).toBe("active");
    // Its price needs handshakes before it can be compared, and those show the routes are equal.
    expect(routes.needsHandshake("active", 4 * MESH_ROUTE_SWITCH_DWELL_MS)).toBe(true);
    routes.succeeded("active", 180, 4 * MESH_ROUTE_SWITCH_DWELL_MS);
    routes.succeeded("active", 180, 5 * MESH_ROUTE_SWITCH_DWELL_MS);
    expect(routes.active?.key).toBe("active");
    expect(routes.needsHandshake("active", 5 * MESH_ROUTE_SWITCH_DWELL_MS)).toBe(false);
  });

  it("does not move on one slow handshake of the active route", () => {
    const routes = settled(5, 40);
    routes.succeeded("active", 500, MESH_ROUTE_SWITCH_DWELL_MS);
    expect(routes.active?.key).toBe("active");
  });

  it("does not move on one slow handshake just after a network change", () => {
    const routes = settled(5, 40);
    routes.networkChanged();
    routes.succeeded("active", 500, 1_000);
    routes.succeeded("other", 40, 1_000);
    expect(routes.active?.key).toBe("active");
  });

  it("leaves an open route whose path degrades, though only checked for liveness in between", () => {
    const routes = settled(5, 40);
    let movedAtMs: number | undefined;
    const spanMs = 60 * 60_000;
    for (let nowMs = 10_000; nowMs <= spanMs && movedAtMs === undefined; nowMs += 10_000) {
      round(routes, nowMs, routes.active?.key, (key) => (key === "active" ? 300 : 40));
      if (routes.active?.key === "other") movedAtMs = nowMs;
    }
    expect(movedAtMs).toBeDefined();
    // Two re-pricing handshakes confirm the new figure; the dwell may add at most its own length.
    const bound = 3 * MESH_ROUTE_REPRICE_MS + MESH_ROUTE_SWITCH_DWELL_MS;
    expect(movedAtMs ?? spanMs).toBeLessThanOrEqual(bound);
  });

  it("re-prices an open route by a handshake only every re-pricing interval", () => {
    const routes = settled(5, 40);
    const handshakes: Array<number> = [];
    for (let nowMs = 10_000; nowMs <= 10 * MESH_ROUTE_REPRICE_MS; nowMs += 10_000) {
      round(routes, nowMs, "active", (key) => {
        if (key === "active") handshakes.push(nowMs);
        return key === "active" ? 5 : 40;
      });
    }
    const gaps = handshakes.slice(1).map((time, index) => time - (handshakes[index] ?? 0));
    expect(handshakes.length).toBeGreaterThan(0);
    expect(Math.min(...gaps)).toBeGreaterThanOrEqual(MESH_ROUTE_REPRICE_MS);
  });

  it("keeps measuring the other routes while handshakes to the open route keep failing", () => {
    const routes = settled(5, 6);
    // Rounds come more often than the budget refills, as the channel manager's do, and every handshake to the open channel's address fails while the channel itself answers.
    const tickMs = MESH_ROUTE_PROBE_REFILL_MS / 3;
    const spanMs = 20 * MESH_ROUTE_PROBE_INTERVAL_MS;
    const other: Array<number> = [];
    const open: Array<number> = [];
    for (let nowMs = tickMs; nowMs <= spanMs; nowMs += tickMs) {
      round(routes, nowMs, "active", (key) => {
        if (key === "active") {
          open.push(nowMs);
          return undefined;
        }
        other.push(nowMs);
        return 6;
      });
    }
    // The open route's price is due from the re-pricing interval on, and stays due as each try fails; it is asked for at most once a measuring interval, never the whole budget.
    expect(open.length).toBeGreaterThan(0);
    const openGaps = open.slice(1).map((time, index) => time - (open[index] ?? 0));
    expect(Math.min(...openGaps)).toBeGreaterThanOrEqual(MESH_ROUTE_PROBE_INTERVAL_MS);
    // The other route is measured every interval throughout, as it is while the open one prices.
    const otherGaps = other.slice(1).map((time, index) => time - (other[index] ?? 0));
    expect(other[0]).toBeLessThanOrEqual(MESH_ROUTE_PROBE_INTERVAL_MS);
    expect(Math.max(...otherGaps)).toBe(MESH_ROUTE_PROBE_INTERVAL_MS);
    expect(other.at(-1)).toBeGreaterThan(spanMs - MESH_ROUTE_PROBE_INTERVAL_MS);
  });

  it.each([
    { label: "fail", rtt: undefined },
    { label: "work", rtt: 5 },
  ])(
    "keeps measuring the other routes while the network changes before every round and the open route's pricing handshakes $label",
    ({ rtt }) => {
      const routes = settled(5, 6);
      // An interface that changes at every discovery poll, each change starting a round of its own, and rounds more often than the budget refills.
      const tickMs = MESH_ROUTE_PROBE_REFILL_MS / 3;
      const startMs = MESH_ROUTE_REPRICE_MS;
      const spanMs = 20 * MESH_ROUTE_PROBE_INTERVAL_MS;
      const other: Array<number> = [];
      const open: Array<number> = [];
      for (let nowMs = startMs; nowMs <= startMs + spanMs; nowMs += tickMs) {
        routes.networkChanged();
        round(routes, nowMs, "active", (key) => {
          if (key === "active") {
            open.push(nowMs);
            return rtt;
          }
          other.push(nowMs);
          return 6;
        });
      }
      const gaps = (marks: ReadonlyArray<number>) =>
        marks.slice(1).map((time, index) => time - (marks[index] ?? 0));
      // The open route is asked to price at most once a measuring interval, network changes or not...
      expect(Math.min(...gaps(open))).toBeGreaterThanOrEqual(MESH_ROUTE_PROBE_INTERVAL_MS);
      // ...so the budget it leaves measures the other route within every interval of the churn.
      expect(Math.max(...gaps([startMs, ...other, startMs + spanMs]))).toBeLessThanOrEqual(
        MESH_ROUTE_PROBE_INTERVAL_MS,
      );
    },
  );

  it("asks to price the open route at most once a measuring interval, network changes included", () => {
    const routes = settled(5, 6);
    const repriceAt = MESH_ROUTE_REPRICE_MS;
    expect(routes.askToPrice("active", repriceAt)).toBe(true);
    // Its handshake failed; a network change makes its figure suspect, but the next ask still waits out the interval, or a network that changes often would spend every measurement on it.
    routes.networkChanged();
    expect(routes.askToPrice("active", repriceAt + 1)).toBe(false);
    expect(routes.askToPrice("active", repriceAt + MESH_ROUTE_PROBE_INTERVAL_MS)).toBe(true);
    // A route whose price needs no handshake is never asked for.
    routes.succeeded("other", 6, repriceAt + MESH_ROUTE_PROBE_INTERVAL_MS);
    expect(routes.askToPrice("other", repriceAt + MESH_ROUTE_PROBE_INTERVAL_MS + 1)).toBe(false);
  });

  it("keeps a route working on a liveness check, without changing its round trip", () => {
    const routes = settled(20, 18);
    routes.failed("active", 1);
    routes.alive("active", 2);
    routes.failed("active", 3);
    // The check cleared the first failure, so one more does not take the route down...
    expect(routes.isWorking("active")).toBe(true);
    // ...and the routes still cost what their handshakes said, so nothing moves.
    routes.alive("active", MESH_ROUTE_SWITCH_DWELL_MS);
    expect(routes.active?.key).toBe("active");
  });

  it("asks for a handshake again for a route whose figure predates a network change", () => {
    const routes = settled(20, 18);
    expect(routes.needsHandshake("active", 1)).toBe(false);
    routes.networkChanged();
    expect(routes.needsHandshake("active", 1)).toBe(true);
    routes.alive("active", 1);
    expect(routes.needsHandshake("active", 1)).toBe(true);
    routes.succeeded("active", 20, 2);
    expect(routes.needsHandshake("active", 2)).toBe(false);
    // And again once its price is older than the re-pricing interval.
    expect(routes.needsHandshake("active", 2 + MESH_ROUTE_REPRICE_MS)).toBe(true);
  });

  it("smooths the round trip, so one fast reading does not move the active route", () => {
    const routes = settled(20, 100);
    routes.succeeded("other", 5, MESH_ROUTE_SWITCH_DWELL_MS);
    expect(routes.active?.key).toBe("active");
  });

  it("does not move between routes that cost about the same", () => {
    const routes = settled(10, 11);
    let switches = 0;
    let previous = routes.active?.key;
    // Two routes of equal cost under jitter, measured for an hour.
    for (let step = 1; step <= 120; step++) {
      const nowMs = step * MESH_ROUTE_PROBE_INTERVAL_MS;
      const jitter = step % 2 === 0 ? 4 : -4;
      routes.succeeded("active", 10 + jitter, nowMs);
      routes.succeeded("other", 10 - jitter, nowMs);
      if (routes.active?.key !== previous) switches += 1;
      previous = routes.active?.key;
    }
    expect(switches).toBe(0);
  });

  // The figures are literal, so each guard is pinned on its own: changing one constant alone
  // makes exactly one of these move.
  it("does not move to a route that saves the margin but not the ratio", () => {
    const routes = settled(100, 80);
    routes.succeeded("other", 80, MESH_ROUTE_SWITCH_DWELL_MS);
    expect(routes.active?.key).toBe("active");
  });

  it("does not move to a route within the ratio that saves less than the margin", () => {
    const routes = settled(10, 6);
    routes.succeeded("other", 6, MESH_ROUTE_SWITCH_DWELL_MS);
    expect(routes.active?.key).toBe("active");
  });

  it("moves to a route that clears both the ratio and the margin", () => {
    const routes = settled(100, 60);
    routes.succeeded("other", 60, MESH_ROUTE_SWITCH_DWELL_MS);
    expect(routes.active?.key).toBe("other");
  });

  it("holds the next switch for the dwell after a deliberate one", () => {
    const routes = router();
    routes.update([route("a"), route("b"), route("c")], 0);
    price(routes, "a", 100, 0);
    price(routes, "b", 60, 0);
    price(routes, "c", 200, 0);
    // Past the first dwell b, clearly cheaper, takes over...
    routes.succeeded("b", 60, MESH_ROUTE_SWITCH_DWELL_MS);
    expect(routes.active?.key).toBe("b");
    // ...and c, now clearly cheaper than b, waits out a full dwell from that switch.
    routes.succeeded("c", 10, MESH_ROUTE_SWITCH_DWELL_MS + 1);
    routes.succeeded("c", 10, MESH_ROUTE_SWITCH_DWELL_MS + 2);
    expect(routes.active?.key).toBe("b");
    routes.succeeded("c", 10, 2 * MESH_ROUTE_SWITCH_DWELL_MS);
    expect(routes.active?.key).toBe("c");
  });

  it("moves to a much cheaper route only once the last switch has settled", () => {
    const routes = router();
    routes.update([route("slow"), route("fast")], 0);
    price(routes, "slow", 200, 0);
    price(routes, "fast", 5, 1);
    expect(routes.active?.key).toBe("slow");
    routes.succeeded("fast", 5, MESH_ROUTE_SWITCH_DWELL_MS);
    expect(routes.active?.key).toBe("fast");
  });

  it("ranks a kind with a standing cost behind a cheaper kind of the same round trip", () => {
    type Kinded = MeshRouteCandidate & { readonly kind: "direct" | "relayed" };
    const routes = createMeshRouter<Kinded>({ kindCostMs: { direct: 0, relayed: 50 } });
    routes.update(
      [
        { key: "relayed", kind: "relayed" },
        { key: "direct", kind: "direct" },
      ],
      0,
    );
    for (let sample = 0; sample < PRICE_SAMPLES; sample++) {
      routes.succeeded("relayed", 10, 0);
      routes.succeeded("direct", 30, 0);
    }
    // 30 is three times 10, but the relay's standing cost makes the direct route cheaper.
    expect(routes.standby?.key).toBe("direct");
    routes.succeeded("direct", 30, MESH_ROUTE_SWITCH_DWELL_MS);
    expect(routes.active?.key).toBe("direct");
  });

  it("counts a few busy answers as reaching the machine, and more as failures", () => {
    const routes = settled(2, 30);
    for (let answer = 0; answer < MESH_ROUTE_BUSY_LIMIT; answer++) routes.busy("active", 1);
    expect(routes.isWorking("active")).toBe(true);
    for (let answer = 0; answer < MESH_ROUTE_DOWN_AFTER_FAILURES; answer++) {
      routes.busy("active", 2);
    }
    expect(routes.isWorking("active")).toBe(false);
    expect(routes.active?.key).toBe("other");
  });

  it("keeps the failures another check counted when an address answers busy", () => {
    const routes = settled(2, 30);
    // The open channel's check fails, a handshake to the address is answered busy, and the check
    // fails again: the busy answer showed only that the address answers, so the route is down.
    routes.failed("active", 1);
    routes.busy("active", 2);
    routes.failed("active", 3);
    expect(routes.isWorking("active")).toBe(false);
    expect(routes.active?.key).toBe("other");
  });

  it("measures every route in turn, so a much cheaper one is found and taken", () => {
    const routes = router();
    const names = ["a", "b", "c", "d", "e", "f"];
    const rtt = new Map(names.map((name, index) => [name, 50 + 10 * index]));
    routes.update(names.map(route), 0);
    for (const name of names) routes.succeeded(name, rtt.get(name) ?? 0, 0);
    const asked = new Map<string, Array<number>>();
    const becameCheapMs = 5 * 60_000;
    let adoptedAtMs: number | undefined;
    for (let nowMs = 10_000; nowMs <= 60 * 60_000; nowMs += 10_000) {
      // The active route is measured over its open channel, which spends no budget.
      const free = new Set(routes.active === undefined ? [] : [routes.active.key]);
      for (const probe of routes.dueProbes(nowMs, free)) {
        asked.set(probe.key, [...(asked.get(probe.key) ?? []), nowMs]);
        const cheap = probe.key === "f" && nowMs >= becameCheapMs;
        routes.succeeded(probe.key, cheap ? 2 : (rtt.get(probe.key) ?? 0), nowMs);
      }
      if (adoptedAtMs === undefined && routes.active?.key === "f") adoptedAtMs = nowMs;
    }
    // Every route is measured, each within a bounded gap: all the others' turns, then its own.
    const charged = names.length - 1;
    const bound = charged * MESH_ROUTE_PROBE_REFILL_MS + MESH_ROUTE_PROBE_INTERVAL_MS;
    for (const name of names) {
      const times = asked.get(name) ?? [];
      expect(times.length).toBeGreaterThan(0);
      const gaps = times.slice(1).map((time, index) => time - (times[index] ?? 0));
      expect(Math.max(0, ...gaps)).toBeLessThanOrEqual(bound);
    }
    expect(adoptedAtMs).toBeDefined();
    expect((adoptedAtMs ?? 0) - becameCheapMs).toBeLessThanOrEqual(15 * 60_000);
  });

  it("measures the other routes after a network change even if the active one never answers", () => {
    const routes = router();
    const names = ["a", "b", "c", "d", "e", "f"];
    routes.update(names.map(route), 0);
    for (const name of names) routes.succeeded(name, 10, 0);
    routes.networkChanged();
    const asked = new Map<string, number>();
    const spanMs = 10 * 60_000;
    for (let nowMs = 1_000; nowMs <= spanMs; nowMs += 10_000) {
      for (const probe of routes.dueProbes(nowMs)) {
        asked.set(probe.key, (asked.get(probe.key) ?? 0) + 1);
        // "a" answers nothing at all: no result is recorded for it.
        if (probe.key !== "a") routes.succeeded(probe.key, 10, nowMs);
      }
    }
    for (const name of names) expect(asked.get(name) ?? 0).toBeGreaterThan(0);
    expect(asked.get("a") ?? 0).toBeLessThanOrEqual(1 + spanMs / MESH_ROUTE_PROBE_INTERVAL_MS);
  });

  it("asks once for a route due after a network change, then waits its interval", () => {
    const routes = settled(2, 30);
    routes.networkChanged();
    expect(keys(routes.dueProbes(1_000)).toSorted()).toEqual(["active", "other"]);
    // Neither answered: asking cleared the change, so neither is due again before its interval.
    expect(keys(routes.dueProbes(2_000))).toEqual([]);
    expect(keys(routes.dueProbes(1_000 + MESH_ROUTE_PROBE_INTERVAL_MS)).toSorted()).toEqual([
      "active",
      "other",
    ]);
  });

  it("asks for no more handshakes per machine than its budget, however often networks change", () => {
    const routes = router();
    const many = Array.from({ length: STATED_MAX_CANDIDATES * 3 }, (_, index) =>
      route(`http://10.0.0.${index}:3773`),
    );
    routes.update(many, 0);
    const spanMs = 10 * 60_000;
    let asked = 0;
    for (let nowMs = 0; nowMs <= spanMs; nowMs += 100) {
      routes.networkChanged();
      for (const probe of routes.dueProbes(nowMs)) {
        asked += 1;
        routes.failed(probe.key, nowMs);
      }
    }
    expect(routes.order().length).toBe(MESH_ROUTE_MAX_CANDIDATES);
    expect(asked).toBeLessThanOrEqual(
      MESH_ROUTE_PROBE_BURST + Math.floor(spanMs / MESH_ROUTE_PROBE_REFILL_MS),
    );
  });

  it("lets requests dial within their own budget, and a down route only after its wait", () => {
    const routes = router();
    const many = Array.from({ length: STATED_MAX_CANDIDATES }, (_, index) =>
      route(`http://10.0.1.${index}:3773`),
    );
    routes.update(many, 0);
    const spanMs = 10 * 60_000;
    let dialled = 0;
    for (let nowMs = 0; nowMs <= spanMs; nowMs += 100) {
      for (const planned of routes.dialPlan(nowMs)) {
        if (!routes.dialing(planned.key, nowMs)) break;
        dialled += 1;
        routes.failed(planned.key, nowMs);
      }
    }
    expect(dialled).toBeLessThanOrEqual(
      MESH_ROUTE_MAX_CANDIDATES + Math.floor(spanMs / MESH_ROUTE_DIAL_REFILL_MS),
    );
    // One route alone: requests dial it until it is down, then as a last resort at most once a
    // measuring interval, however many requests come.
    const single = router();
    single.update([route("dark")], 0);
    let dark = 0;
    for (let nowMs = 0; nowMs < MESH_ROUTE_DOWN_REPROBE_MS; nowMs += 1_000) {
      for (const planned of single.dialPlan(nowMs)) {
        if (!single.dialing(planned.key, nowMs)) break;
        dark += 1;
        single.failed(planned.key, nowMs);
      }
    }
    expect(dark).toBeLessThanOrEqual(
      MESH_ROUTE_DOWN_AFTER_FAILURES + MESH_ROUTE_DOWN_REPROBE_MS / MESH_ROUTE_PROBE_INTERVAL_MS,
    );
    expect(dark).toBeLessThan(MESH_ROUTE_DOWN_REPROBE_MS / 1_000);
  });

  it("charges a request only for the routes it dials, not the ones it plans", () => {
    const routes = router();
    routes.update([route("a"), route("b"), route("c")], 0);
    // A request plans every route, dials the first, and it opens.
    const plan = routes.dialPlan(0);
    expect(keys(plan)).toEqual(["a", "b", "c"]);
    expect(routes.dialing("a", 0)).toBe(true);
    routes.succeeded("a", 5, 0);
    // The routes it never dialled are still due to be measured at once.
    expect(keys(routes.dueProbes(0)).toSorted()).toEqual(["b", "c"]);
  });

  it("dials a down route as a last resort, at most once per measuring interval", () => {
    const routes = router();
    routes.update([route("only")], 0);
    routes.down("only", 0);
    // Nothing else is left, so a request may try it, but not again within the interval...
    expect(keys(routes.dialPlan(0))).toEqual(["only"]);
    expect(routes.dialing("only", 0)).toBe(true);
    expect(keys(routes.dialPlan(MESH_ROUTE_PROBE_INTERVAL_MS - 1))).toEqual([]);
    expect(keys(routes.dialPlan(MESH_ROUTE_PROBE_INTERVAL_MS))).toEqual(["only"]);
    // ...and never while another route is left to dial.
    routes.update([route("only"), route("other")], MESH_ROUTE_PROBE_INTERVAL_MS);
    expect(keys(routes.dialPlan(MESH_ROUTE_PROBE_INTERVAL_MS))).toEqual(["other"]);
  });

  it("dials one last resort per measuring interval per machine, however many routes are down", () => {
    const names = ["a", "b", "c", "d", "e", "f", "g", "h"];
    const routes = router();
    routes.update(names.map(route), 0);
    // Failed until down, without being asked first: a pricing handshake spends the budget unasked.
    for (const key of names) {
      for (let failure = 0; failure < MESH_ROUTE_DOWN_AFTER_FAILURES; failure++) {
        routes.failed(key, 0);
      }
    }
    // Requests a second apart through one interval, well inside every route's down wait.
    let dials = 0;
    for (let nowMs = 1_000; nowMs < 1_000 + MESH_ROUTE_PROBE_INTERVAL_MS; nowMs += 1_000) {
      for (const planned of routes.dialPlan(nowMs)) {
        if (!routes.dialing(planned.key, nowMs)) break;
        dials += 1;
        routes.failed(planned.key, nowMs);
      }
    }
    expect(dials).toBe(1);
    // The next interval tries the route tried least recently, not the same one again.
    const next = routes.dialPlan(1_000 + MESH_ROUTE_PROBE_INTERVAL_MS);
    expect(keys(next)).toHaveLength(1);
    expect(keys(next)).not.toEqual(["a"]);
  });

  it("lets a request try a route at once after its channel was found dead, not after a dial", () => {
    const routes = router();
    routes.update([route("only")], 0);
    // A request dialled it and its channel opened; then that channel stopped answering.
    expect(routes.dialing("only", 0)).toBe(true);
    routes.succeeded("only", 5, 0);
    routes.down("only", 1);
    // Not a dial that failed, so the next request may try it straight away, and once.
    expect(keys(routes.dialPlan(1))).toEqual(["only"]);
    expect(routes.dialing("only", 1)).toBe(true);
    routes.failed("only", 1);
    expect(keys(routes.dialPlan(2))).toEqual([]);
  });

  it("tries a route found dead at once, though a request dialled another within the interval", () => {
    const routes = settled(5, 6);
    expect(routes.active?.key).toBe("active");
    // A request dials the other route and it fails; a measurement fails it too, so it is down.
    expect(routes.dialing("other", 1_000)).toBe(true);
    routes.failed("other", 1_000);
    routes.failed("other", 2_000);
    // The active route's channel misses its keepalives: every route is now down.
    routes.down("active", 6_000);
    expect(keys(routes.dialPlan(7_000))).toEqual(["active"]);
    // Tried once at once, it is paced like any last resort from then.
    expect(routes.dialing("active", 7_000)).toBe(true);
    routes.failed("active", 7_000);
    expect(keys(routes.dialPlan(8_000))).toEqual([]);
    expect(keys(routes.dialPlan(7_000 + MESH_ROUTE_PROBE_INTERVAL_MS))).toHaveLength(1);
  });

  it("paces a last resort by the machine's latest dial when no channel was found dead", () => {
    const routes = router();
    routes.update([route("a"), route("b")], 0);
    expect(routes.dialing("b", 1_000)).toBe(true);
    for (const key of ["a", "b"]) failUntilDown(routes, key, 1_000);
    expect(keys(routes.dialPlan(1_000 + MESH_ROUTE_PROBE_INTERVAL_MS - 1))).toEqual([]);
    expect(keys(routes.dialPlan(1_000 + MESH_ROUTE_PROBE_INTERVAL_MS))).toEqual(["a"]);
  });

  it("drops the try at once for a route measured working again before any request", () => {
    const routes = router();
    routes.update([route("only")], 0);
    expect(routes.dialing("only", 0)).toBe(true);
    routes.succeeded("only", 5, 0);
    routes.down("only", 1);
    // Measured working again, then failed until down by measurements alone: no channel was found dead since, so a request waits out the machine's pace from its own dial.
    routes.succeeded("only", 5, 2);
    failUntilDown(routes, "only", 3);
    expect(keys(routes.dialPlan(4))).toEqual([]);
    expect(keys(routes.dialPlan(MESH_ROUTE_PROBE_INTERVAL_MS))).toEqual(["only"]);
  });

  it("keeps the working route when more routes are known than it keeps", () => {
    const routes = router();
    const extra = Array.from({ length: STATED_MAX_CANDIDATES }, (_, index) =>
      route(`untried-${index}`),
    );
    routes.update([route("live")], 0);
    routes.succeeded("live", 5, 0);
    routes.update([...extra, route("live")], 1);
    expect(routes.order().length).toBe(MESH_ROUTE_MAX_CANDIDATES);
    expect(routes.active?.key).toBe("live");
  });

  it("keeps what it measured about routes that are still known", () => {
    const routes = router();
    routes.update([route("a"), route("b")], 0);
    routes.succeeded("b", 5, 0);
    routes.update([route("a"), route("b"), route("c")], 1);
    expect(routes.active?.key).toBe("b");
    routes.update([route("a")], 2);
    expect(routes.active).toBeUndefined();
    expect(keys(routes.order())).toEqual(["a"]);
  });
});
