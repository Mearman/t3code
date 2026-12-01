// Chooses how to reach one machine among every route known to it. Pure: the caller dials, times each measurement and passes a monotonic clock in, so the same router serves a server and a client.

/** How a route reaches the machine. A relay route (#67) joins as another kind with its own cost. */
export type MeshRouteKind = "direct";

/** A way to reach one machine; `key` names it uniquely among that machine's routes. */
export interface MeshRouteCandidate {
  readonly key: string;
  readonly kind: string;
}

/** What each kind costs on top of its measured round trip, so a cheaper kind wins a near tie. */
export const MESH_ROUTE_KIND_COST_MS: Readonly<Record<MeshRouteKind, number>> = { direct: 0 };

/** Routes kept per machine; more are dropped, measured working ones last. */
export const MESH_ROUTE_MAX_CANDIDATES = 16;
/** Measurements a router asks for at once, and how fast it earns another. */
export const MESH_ROUTE_PROBE_BURST = 4;
export const MESH_ROUTE_PROBE_REFILL_MS = 15_000;
/** Dials for requests, apart from measuring: one per route at once, then one more each refill. */
const MESH_ROUTE_DIAL_BURST = MESH_ROUTE_MAX_CANDIDATES;
export const MESH_ROUTE_DIAL_REFILL_MS = 15_000;
/** How long after its last measurement a route is measured again, and a route that is down. */
export const MESH_ROUTE_PROBE_INTERVAL_MS = 30_000;
export const MESH_ROUTE_DOWN_REPROBE_MS = 120_000;
/** Consecutive failed measurements that mark a route down. */
export const MESH_ROUTE_DOWN_AFTER_FAILURES = 2;
/** Busy answers in a row that still count as reaching the machine; more count as failures. */
export const MESH_ROUTE_BUSY_LIMIT = 2;
/** A working route replaces the active one only when it costs at most this share of it... */
const MESH_ROUTE_SWITCH_RATIO = 0.7;
/** ...and at least this much less, and not within this long of the last switch. */
const MESH_ROUTE_SWITCH_MARGIN_MS = 10;
export const MESH_ROUTE_SWITCH_DWELL_MS = 60_000;
/** How often an open route, otherwise only checked for liveness, is priced by a handshake again. */
export const MESH_ROUTE_REPRICE_MS = 4 * MESH_ROUTE_PROBE_INTERVAL_MS;
/**
 * Handshakes a route's price is the median of, so one slow or fast sample never moves it, and the
 * fewest that back a price before it is compared: a switch waits until both routes have them.
 */
const MESH_ROUTE_PRICE_SAMPLES = 3;

interface RouteState<C extends MeshRouteCandidate> {
  readonly candidate: C;
  /** The latest handshake round trips, oldest first, at most `MESH_ROUTE_PRICE_SAMPLES`. */
  samples: ReadonlyArray<number>;
  /** When a handshake last priced it. */
  pricedAtMs: number | undefined;
  failures: number;
  busy: number;
  askedAtMs: number | undefined;
  /** When a request last dialled it, which paces a last-resort dial apart from measuring. */
  dialedAtMs: number | undefined;
  /** Its channel was found dead since a request last dialled it, so a request may try it at once. */
  retryAtOnce: boolean;
  /** When a handshake was last asked for to price it apart from `dueProbes`, as under an open channel. */
  pricingAskedAtMs: number | undefined;
  /** Measured before the last network change, so its figures may describe another network. */
  stale: boolean;
  /** Due at once, as after a network change; cleared when it is asked for. */
  pending: boolean;
}

/** A token bucket: `burst` at once, one more each `refillMs`. */
const makeBucket = (burst: number, refillMs: number) => {
  let tokens = burst;
  let refilledAtMs: number | undefined;
  return {
    take(nowMs: number) {
      if (refilledAtMs !== undefined) {
        tokens = Math.min(burst, tokens + Math.max(0, (nowMs - refilledAtMs) / refillMs));
      }
      refilledAtMs = nowMs;
      if (tokens < 1) return false;
      tokens -= 1;
      return true;
    },
  };
};

export interface MeshRouter<C extends MeshRouteCandidate> {
  /** Replaces the known routes, keeping what was measured about the ones that remain. */
  update(candidates: ReadonlyArray<C>, nowMs: number): void;
  /** Every route in the order to dial: active, standby, working by cost, untried, then down. */
  order(): ReadonlyArray<C>;
  /**
   * The routes to measure now, least recently measured first. Those in `free` cost the caller
   * nothing to measure, so they spend no budget; the rest spend the probe budget.
   */
  dueProbes(nowMs: number, free?: ReadonlySet<string>): ReadonlyArray<C>;
  /**
   * The routes a request may dial now, in order: down ones only once their wait has passed, or, when every route is down and waiting, a route whose channel was found dead since a request last dialled it, at once, else the one least recently tried, at most one such dial a measuring interval for the machine however many routes it has.
   */
  dialPlan(nowMs: number): ReadonlyArray<C>;
  /**
   * A request is about to dial `key`: it spends the dial budget and counts as asking for the
   * route. False when the budget is spent, and then the request dials nothing more.
   */
  dialing(key: string, nowMs: number): boolean;
  /**
   * Asks for a handshake to price `key` apart from `dueProbes`, as the route under an open channel, which is checked for free: true, spending one measurement from the budget `dueProbes` draws on, when its price needs a handshake, none was asked for it this way within a measuring interval and the budget has one. A network change makes its price need a handshake but does not lift that wait, so however often networks change it takes at most one measurement a measuring interval: called before `dueProbes`, it is served first, and the budget, which earns more than one an interval, still measures the other routes.
   */
  askToPrice(key: string, nowMs: number): boolean;
  /** A measurement over `key` completed after `rttMs`. */
  succeeded(key: string, rttMs: number, nowMs: number): void;
  /**
   * `key` still reaches the machine, by a check that is not comparable with a handshake (a request
   * inside its open channel): it keeps the route working but leaves its round trip as it was.
   */
  alive(key: string, nowMs: number): void;
  /**
   * Whether `key`'s price needs a handshake now rather than a liveness check: it is backed by fewer handshakes than the price takes, predates the last network change, or is older than the re-pricing interval.
   */
  needsHandshake(key: string, nowMs: number): boolean;
  /** A measurement over `key` did not complete. */
  failed(key: string, nowMs: number): void;
  /** `key` stopped carrying traffic, as a channel's missed keepalives show: it is down now. */
  down(key: string, nowMs: number): void;
  /** The machine answered over `key` that it is full: reached, up to a limit in a row. */
  busy(key: string, nowMs: number): void;
  /** The interfaces changed: every figure is suspect, and the next working one may switch. */
  networkChanged(): void;
  /** Whether `key` is a route whose last measurements reached the machine. */
  isWorking(key: string): boolean;
  readonly active: C | undefined;
  /** The best other working route, taken at once when the active one goes down. */
  readonly standby: C | undefined;
}

/** A router for one machine's routes; `kindCostMs` prices every kind its candidates use. */
export function createMeshRouter<C extends MeshRouteCandidate>(options: {
  readonly kindCostMs: Readonly<Record<C["kind"], number>>;
}): MeshRouter<C> {
  let routes = new Map<string, RouteState<C>>();
  let activeKey: string | undefined;
  let switchedAtMs = Number.NEGATIVE_INFINITY;
  // Set by a network change and cleared by the next deliberate switch: until then no dwell holds.
  let dwellLifted = false;
  const probes = makeBucket(MESH_ROUTE_PROBE_BURST, MESH_ROUTE_PROBE_REFILL_MS);
  const dials = makeBucket(MESH_ROUTE_DIAL_BURST, MESH_ROUTE_DIAL_REFILL_MS);
  const kindCost = (candidate: C): number => {
    const kind: C["kind"] = candidate.kind;
    return options.kindCostMs[kind];
  };

  const isDown = (route: RouteState<C>) => route.failures >= MESH_ROUTE_DOWN_AFTER_FAILURES;
  /** The median of the samples, the oldest standing in for any not yet taken. */
  const price = (route: RouteState<C>) => {
    const oldest = route.samples[0];
    if (oldest === undefined) return undefined;
    const padded = [...route.samples];
    while (padded.length < MESH_ROUTE_PRICE_SAMPLES) padded.unshift(oldest);
    return padded.sort((a, b) => a - b)[Math.floor(MESH_ROUTE_PRICE_SAMPLES / 2)];
  };
  const isUp = (route: RouteState<C>) => route.samples.length > 0 && !isDown(route);
  const cost = (route: RouteState<C>) =>
    (price(route) ?? Number.POSITIVE_INFINITY) + kindCost(route.candidate);
  const byCost = (a: RouteState<C>, b: RouteState<C>) => cost(a) - cost(b);
  const working = () => [...routes.values()].filter(isUp).sort(byCost);

  const standbyRoute = () => working().find((route) => route.candidate.key !== activeKey);

  const choose = (nowMs: number) => {
    const active = activeKey === undefined ? undefined : routes.get(activeKey);
    const best = working()[0];
    if (active === undefined || !isUp(active)) {
      // Failing over is never held back: the active route no longer carries anything. It arms
      // the dwell like any change of route, unless a network change lifted it.
      activeKey = best?.candidate.key;
      if (!dwellLifted) switchedAtMs = nowMs;
      return;
    }
    if (best === undefined || best === active) return;
    // A price is compared only once a full window of handshakes backs it: a lone first sample, as
    // a request's dial made under load, would otherwise count as three.
    const confirmed = (route: RouteState<C>) => route.samples.length >= MESH_ROUTE_PRICE_SAMPLES;
    if (!confirmed(active) || !confirmed(best)) return;
    const clearlyCheaper =
      cost(best) <= cost(active) * MESH_ROUTE_SWITCH_RATIO &&
      cost(active) - cost(best) >= MESH_ROUTE_SWITCH_MARGIN_MS;
    if (clearlyCheaper && (dwellLifted || nowMs - switchedAtMs >= MESH_ROUTE_SWITCH_DWELL_MS)) {
      activeKey = best.candidate.key;
      switchedAtMs = nowMs;
      dwellLifted = false;
    }
  };

  const needsHandshake = (route: RouteState<C>, nowMs: number) =>
    route.stale ||
    route.samples.length < MESH_ROUTE_PRICE_SAMPLES ||
    route.pricedAtMs === undefined ||
    nowMs - route.pricedAtMs >= MESH_ROUTE_REPRICE_MS;

  const waited = (route: RouteState<C>, nowMs: number, waitMs: number) =>
    route.askedAtMs === undefined || nowMs - route.askedAtMs >= waitMs;

  const due = (route: RouteState<C>, nowMs: number) =>
    route.pending ||
    waited(route, nowMs, isDown(route) ? MESH_ROUTE_DOWN_REPROBE_MS : MESH_ROUTE_PROBE_INTERVAL_MS);

  const order = () => {
    const all = [...routes.values()];
    const active = activeKey === undefined ? undefined : routes.get(activeKey);
    const standby = standbyRoute();
    const rest = working().filter((route) => route !== active && route !== standby);
    const untried = all.filter((route) => route.samples.length === 0 && !isDown(route));
    const down = all.filter(isDown);
    return [active, standby, ...rest, ...untried, ...down].filter(
      (route): route is RouteState<C> => route !== undefined,
    );
  };

  const ask = (route: RouteState<C>, nowMs: number) => {
    route.askedAtMs = nowMs;
    route.pending = false;
  };

  const fail = (route: RouteState<C>, nowMs: number) => {
    // Right after a network change a failed measurement describes the new network: it is down.
    route.failures = route.stale ? MESH_ROUTE_DOWN_AFTER_FAILURES : route.failures + 1;
    route.stale = false;
    // The route was tried now, whatever asked for it, so a down one waits from here.
    route.askedAtMs = nowMs;
    choose(nowMs);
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
            ? {
                candidate,
                samples: [],
                pricedAtMs: undefined,
                failures: 0,
                busy: 0,
                askedAtMs: undefined,
                dialedAtMs: undefined,
                retryAtOnce: false,
                pricingAskedAtMs: undefined,
                stale: false,
                pending: false,
              }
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
    dueProbes(nowMs, free = new Set()) {
      // Least recently asked first, so every route takes its turn: pricing asked apart from this takes at most one measurement a measuring interval, and the budget earns more than one.
      const waiting = [...routes.values()]
        .filter((route) => due(route, nowMs))
        .sort(
          (a, b) =>
            (a.askedAtMs ?? Number.NEGATIVE_INFINITY) - (b.askedAtMs ?? Number.NEGATIVE_INFINITY),
        );
      const picked: Array<C> = [];
      for (const route of waiting) {
        if (!free.has(route.candidate.key) && !probes.take(nowMs)) continue;
        ask(route, nowMs);
        picked.push(route.candidate);
      }
      return picked;
    },
    askToPrice(key, nowMs) {
      const route = routes.get(key);
      if (route === undefined || !needsHandshake(route, nowMs)) return false;
      const asked = route.pricingAskedAtMs;
      if (asked !== undefined && nowMs - asked < MESH_ROUTE_PROBE_INTERVAL_MS) return false;
      if (!probes.take(nowMs)) return false;
      route.pricingAskedAtMs = nowMs;
      return true;
    },
    dialPlan(nowMs) {
      const all = order();
      const ready = all.filter(
        (route) => !isDown(route) || waited(route, nowMs, MESH_ROUTE_DOWN_REPROBE_MS),
      );
      if (ready.length > 0) return ready.map((route) => route.candidate);
      // Every route is down and waiting. A route whose channel was found dead since a request last dialled it may be tried at once: that was no failed dial. Otherwise a request may still try one, as the only way to reach the machine, but once a measuring interval after the machine's latest dial to any route, so a dead machine costs little.
      const byDial = (a: RouteState<C>, b: RouteState<C>) =>
        (a.dialedAtMs ?? Number.NEGATIVE_INFINITY) - (b.dialedAtMs ?? Number.NEGATIVE_INFINITY);
      const retried = all.filter((route) => route.retryAtOnce).sort(byDial)[0];
      if (retried !== undefined) return [retried.candidate];
      const latest = Math.max(...all.map((route) => route.dialedAtMs ?? Number.NEGATIVE_INFINITY));
      const paced = nowMs - latest < MESH_ROUTE_PROBE_INTERVAL_MS;
      const lastResort = [...all].sort(byDial)[0];
      return paced || lastResort === undefined ? [] : [lastResort.candidate];
    },
    dialing(key, nowMs) {
      const route = routes.get(key);
      if (route === undefined || !dials.take(nowMs)) return false;
      ask(route, nowMs);
      route.dialedAtMs = nowMs;
      route.retryAtOnce = false;
      return true;
    },
    succeeded(key, rttMs, nowMs) {
      const route = routes.get(key);
      if (route === undefined) return;
      route.samples = [...route.samples, rttMs].slice(-MESH_ROUTE_PRICE_SAMPLES);
      route.pricedAtMs = nowMs;
      route.failures = 0;
      route.busy = 0;
      route.stale = false;
      route.retryAtOnce = false;
      choose(nowMs);
    },
    alive(key, nowMs) {
      const route = routes.get(key);
      if (route === undefined) return;
      route.failures = 0;
      route.busy = 0;
      choose(nowMs);
    },
    needsHandshake(key, nowMs) {
      const route = routes.get(key);
      return route !== undefined && needsHandshake(route, nowMs);
    },
    failed(key, nowMs) {
      const route = routes.get(key);
      if (route !== undefined) fail(route, nowMs);
    },
    down(key, nowMs) {
      const route = routes.get(key);
      if (route === undefined) return;
      route.failures = MESH_ROUTE_DOWN_AFTER_FAILURES;
      route.stale = false;
      route.askedAtMs = nowMs;
      // A channel found dead is not a dial that failed: a request may try the route once at once.
      route.retryAtOnce = true;
      choose(nowMs);
    },
    busy(key, nowMs) {
      const route = routes.get(key);
      if (route === undefined) return;
      route.busy += 1;
      // Anything can answer busy at an address, so only a few in a row count as reaching it;
      // only a completed measurement resets the count.
      if (route.busy > MESH_ROUTE_BUSY_LIMIT) return fail(route, nowMs);
      // It shows only that the address answers, so failures another check counted stand.
      choose(nowMs);
    },
    networkChanged() {
      for (const route of routes.values()) {
        route.stale = true;
        route.pending = true;
      }
      dwellLifted = true;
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
