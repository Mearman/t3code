// Chooses how to reach one machine among every route known to it. Pure: the caller dials, times each handshake and passes the clock in, so the same router serves a server and a client.

/** How a route reaches the machine. A relay route (#67) joins as another kind with its own cost. */
export type MeshRouteKind = "direct";

/** A way to reach one machine; `key` names it uniquely among that machine's routes. */
export interface MeshRouteCandidate {
  readonly key: string;
  readonly kind: MeshRouteKind;
}

/** What a kind costs on top of its measured round trip, so a cheaper kind wins a near tie. */
const MESH_ROUTE_KIND_COST_MS: Readonly<Record<MeshRouteKind, number>> = { direct: 0 };

/** Routes kept per machine; more are dropped, measured working ones last. */
export const MESH_ROUTE_MAX_CANDIDATES = 16;
/** Handshakes a router asks for at once, and how fast it earns another. */
export const MESH_ROUTE_PROBE_BURST = 4;
export const MESH_ROUTE_PROBE_REFILL_MS = 15_000;
/** How often one route is measured again, and a route that is down. */
export const MESH_ROUTE_PROBE_INTERVAL_MS = 30_000;
const MESH_ROUTE_DOWN_REPROBE_MS = 120_000;
/** Consecutive failed handshakes that mark a route down. */
export const MESH_ROUTE_DOWN_AFTER_FAILURES = 2;
/** A working route replaces the active one only when it costs at most this share of it... */
const MESH_ROUTE_SWITCH_RATIO = 0.7;
/** ...and at least this much less, and not within this long of the last switch. */
const MESH_ROUTE_SWITCH_MARGIN_MS = 10;
export const MESH_ROUTE_SWITCH_DWELL_MS = 60_000;
// Smoothing gain for the round trip, as TCP's (RFC 6298).
const RTT_GAIN = 1 / 8;

interface RouteState<C extends MeshRouteCandidate> {
  readonly candidate: C;
  rttMs: number | undefined;
  failures: number;
  probedAtMs: number | undefined;
  /** Measured before the last network change, so its figures may describe another network. */
  stale: boolean;
}

export interface MeshRouter<C extends MeshRouteCandidate> {
  /** Replaces the known routes, keeping what was measured about the ones that remain. */
  update(candidates: ReadonlyArray<C>, nowMs: number): void;
  /** Every route in the order to dial: active, standby, working by cost, untried, then down. */
  order(): ReadonlyArray<C>;
  /** The routes to measure now, within the probe budget; each is counted as asked for. */
  dueProbes(nowMs: number): ReadonlyArray<C>;
  /** A handshake over `key` completed after `rttMs`. */
  succeeded(key: string, rttMs: number, nowMs: number): void;
  /** A handshake over `key` did not complete. */
  failed(key: string, nowMs: number): void;
  /** The interfaces changed: every figure is suspect, and the next working one may switch. */
  networkChanged(): void;
  /** Whether `key` completed its last handshakes, so a channel over it can still carry traffic. */
  isWorking(key: string): boolean;
  readonly active: C | undefined;
  /** The best other working route, taken at once when the active one goes down. */
  readonly standby: C | undefined;
}

/** A router for one machine's routes. */
export function createMeshRouter<C extends MeshRouteCandidate>(): MeshRouter<C> {
  let routes = new Map<string, RouteState<C>>();
  let activeKey: string | undefined;
  let switchedAtMs = Number.NEGATIVE_INFINITY;
  let tokens = MESH_ROUTE_PROBE_BURST;
  let refilledAtMs: number | undefined;

  const isDown = (route: RouteState<C>) => route.failures >= MESH_ROUTE_DOWN_AFTER_FAILURES;
  const isUp = (route: RouteState<C>) => route.rttMs !== undefined && !isDown(route);
  const cost = (route: RouteState<C>) =>
    (route.rttMs ?? Number.POSITIVE_INFINITY) + MESH_ROUTE_KIND_COST_MS[route.candidate.kind];
  const byCost = (a: RouteState<C>, b: RouteState<C>) => cost(a) - cost(b);
  const working = () => [...routes.values()].filter(isUp).sort(byCost);

  const standbyRoute = () => working().find((route) => route.candidate.key !== activeKey);

  const choose = (nowMs: number) => {
    const active = activeKey === undefined ? undefined : routes.get(activeKey);
    const best = working()[0];
    if (active === undefined || !isUp(active)) {
      // Failing over is never held back: the active route no longer carries anything.
      activeKey = best?.candidate.key;
      switchedAtMs = nowMs;
      return;
    }
    if (best === undefined || best === active) return;
    const clearlyCheaper =
      cost(best) <= cost(active) * MESH_ROUTE_SWITCH_RATIO &&
      cost(active) - cost(best) >= MESH_ROUTE_SWITCH_MARGIN_MS;
    if (clearlyCheaper && nowMs - switchedAtMs >= MESH_ROUTE_SWITCH_DWELL_MS) {
      activeKey = best.candidate.key;
      switchedAtMs = nowMs;
    }
  };

  const refill = (nowMs: number) => {
    if (refilledAtMs !== undefined) {
      const earned = (nowMs - refilledAtMs) / MESH_ROUTE_PROBE_REFILL_MS;
      tokens = Math.min(MESH_ROUTE_PROBE_BURST, tokens + Math.max(0, earned));
    }
    refilledAtMs = nowMs;
  };

  const due = (route: RouteState<C>, nowMs: number) =>
    route.stale ||
    route.probedAtMs === undefined ||
    nowMs - route.probedAtMs >=
      (isDown(route) ? MESH_ROUTE_DOWN_REPROBE_MS : MESH_ROUTE_PROBE_INTERVAL_MS);

  const order = () => {
    const all = [...routes.values()];
    const active = activeKey === undefined ? undefined : routes.get(activeKey);
    const standby = standbyRoute();
    const rest = working().filter((route) => route !== active && route !== standby);
    const untried = all.filter((route) => route.rttMs === undefined && !isDown(route));
    const down = all.filter(isDown);
    return [active, standby, ...rest, ...untried, ...down].filter(
      (route): route is RouteState<C> => route !== undefined,
    );
  };

  return {
    update(candidates, nowMs) {
      const next = new Map<string, RouteState<C>>();
      for (const candidate of candidates) {
        if (next.has(candidate.key)) continue;
        const known = routes.get(candidate.key);
        next.set(
          candidate.key,
          known === undefined
            ? { candidate, rttMs: undefined, failures: 0, probedAtMs: undefined, stale: false }
            : { ...known, candidate },
        );
      }
      if (next.size > MESH_ROUTE_MAX_CANDIDATES) {
        // Keep the routes known to work, then the rest in the order the caller ranked them.
        const kept = [...next.values()]
          .sort((a, b) => Number(isUp(b)) - Number(isUp(a)))
          .slice(0, MESH_ROUTE_MAX_CANDIDATES);
        next.clear();
        for (const route of kept) next.set(route.candidate.key, route);
      }
      routes = next;
      if (activeKey !== undefined && !routes.has(activeKey)) activeKey = undefined;
      choose(nowMs);
    },
    order: () => order().map((route) => route.candidate),
    dueProbes(nowMs) {
      refill(nowMs);
      const picked: Array<C> = [];
      for (const route of order()) {
        if (tokens < 1) break;
        if (!due(route, nowMs)) continue;
        tokens -= 1;
        route.probedAtMs = nowMs;
        picked.push(route.candidate);
      }
      return picked;
    },
    succeeded(key, rttMs, nowMs) {
      const route = routes.get(key);
      if (route === undefined) return;
      // A figure from before a network change describes another path, so it is replaced.
      route.rttMs =
        route.rttMs === undefined || route.stale
          ? rttMs
          : route.rttMs + RTT_GAIN * (rttMs - route.rttMs);
      route.failures = 0;
      route.stale = false;
      route.probedAtMs = nowMs;
      choose(nowMs);
    },
    failed(key, nowMs) {
      const route = routes.get(key);
      if (route === undefined) return;
      // Right after a network change a failed handshake describes the new network: it is down.
      route.failures = route.stale ? MESH_ROUTE_DOWN_AFTER_FAILURES : route.failures + 1;
      route.stale = false;
      route.probedAtMs = nowMs;
      choose(nowMs);
    },
    networkChanged() {
      for (const route of routes.values()) route.stale = true;
      switchedAtMs = Number.NEGATIVE_INFINITY;
    },
    isWorking(key) {
      const route = routes.get(key);
      return route !== undefined && isUp(route);
    },
    get active() {
      return activeKey === undefined ? undefined : routes.get(activeKey)?.candidate;
    },
    get standby() {
      return standbyRoute()?.candidate;
    },
  };
}
