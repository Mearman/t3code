// @effect-diagnostics nodeBuiltinImport:off - The names a machine knows for itself come from its OS.
import * as NodeOS from "node:os";

import { readTailscaleStatus } from "@t3tools/tailscale";
import { isLocalLoopbackHost } from "@t3tools/shared/hostClassification";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";

import { trustedBrowserOrigins } from "../auth/EnvironmentAuth.ts";
import * as CloudManagedEndpointRuntime from "../cloud/ManagedEndpointRuntime.ts";
import { agentApprovalAppUrlConfig } from "../cloud/publicConfig.ts";
import * as ServerConfig from "../config.ts";
import { DESKTOP_RENDERER_ORIGINS } from "../httpCors.ts";

/** What a browser's channel handshake may come from. */
export interface MeshChannelKnownOrigins {
  /** This machine's own addresses, canonical (`canonicalHost`). */
  readonly addresses: ReadonlySet<string>;
  /** Names this machine knows for itself, canonical: its host name, `<first label>.local`, and configured names. */
  readonly names: ReadonlySet<string>;
  /** Whole origins trusted as they are, as the cookie policy trusts them, and the hosted app's. */
  readonly origins: ReadonlySet<string>;
}

/** Where a handshake arrived: the host the browser says it dialled and the connection's two ends. */
export interface MeshHandshakeArrival {
  readonly host: string | undefined;
  /** `X-Forwarded-Host`, read only when the peer is a loopback proxy. */
  readonly forwardedHost: string | undefined;
  readonly localAddress: string | undefined;
  readonly peerAddress: string | undefined;
}

const IPV4_MAPPED = /^::ffff:([0-9a-f]{1,4}):([0-9a-f]{1,4})$/u;

/**
 * A host (a name or an address, no port) in the one form every comparison uses: lower case, punycode, no trailing dot, no IPv6 brackets or zone, IPv6 in its shortest form, an IPv4-mapped address as IPv4. Anything that is not a host, the empty host included, has none.
 */
export function canonicalHost(raw: string): string | undefined {
  const bare = raw
    .trim()
    .replace(/^\[(.*)\]$/u, "$1")
    .replace(/%.*$/u, "")
    .replace(/\.+$/u, "");
  if (bare === "") return undefined;
  const url = URL.parse(`http://${bare.includes(":") ? `[${bare}]` : bare}/`);
  if (url === null || url.pathname !== "/" || url.port !== "" || url.username !== "") {
    return undefined;
  }
  const host = url.hostname.replace(/^\[(.*)\]$/u, "$1");
  const mapped = IPV4_MAPPED.exec(host);
  if (mapped === null) return host === "" ? undefined : host;
  const high = Number.parseInt(mapped[1] ?? "", 16);
  const low = Number.parseInt(mapped[2] ?? "", 16);
  return [high >> 8, high & 0xff, low >> 8, low & 0xff].join(".");
}

/**
 * The addresses and names this machine's OS gives it: every interface address, its host name and `<first label of the host name>.local`. Every caller that needs the names a machine knows for itself reads them here.
 */
export const machineNames = (
  interfaces: ReturnType<typeof NodeOS.networkInterfaces> = NodeOS.networkInterfaces(),
  hostname: string = NodeOS.hostname(),
): Pick<MeshChannelKnownOrigins, "addresses" | "names"> => {
  const addresses = Object.values(interfaces).flatMap((entries) =>
    (entries ?? []).flatMap((entry) => canonicalHost(entry.address) ?? []),
  );
  const name = canonicalHost(hostname);
  const label = name?.split(".")[0];
  return {
    addresses: new Set(addresses),
    names: new Set([...(name === undefined ? [] : [name]), ...(label ? [`${label}.local`] : [])]),
  };
};

/** Whether parsing left `url` with no user, password, path, query or fragment. URL parsing collapses extra slashes, so `http:///host` passes; a browser never sends one, and a non-browser may send any `Origin`. */
const isBareAuthority = (url: URL) =>
  url.username === "" &&
  url.password === "" &&
  url.pathname === "/" &&
  url.search === "" &&
  url.hash === "";

/**
 * Whether a handshake with this `Origin` header, arriving as `arrival` says, is admitted. A trusted origin is admitted as it is. Any other must pass three tests in order: (1) its host is one this machine knows for itself (a loopback host, one of its addresses, or one of its names); (2) its host and port equal, in canonical form, the host the browser dialled (`Host`, or `X-Forwarded-Host` from a loopback proxy); (3) the connection arrived where that host points: an address on that local address, a loopback host from a loopback peer, a name on one of this machine's addresses. `Host` is compared only after (1), which a rebinding page (an attacker's name re-pointed here) fails. `null` and an empty host are refused.
 */
export function admitsMeshOrigin(
  origin: string,
  arrival: MeshHandshakeArrival,
  known: MeshChannelKnownOrigins,
): boolean {
  if (known.origins.has(origin)) return true;
  const page = URL.parse(origin);
  if (page === null || (page.protocol !== "http:" && page.protocol !== "https:")) return false;
  if (!isBareAuthority(page)) return false;
  const host = canonicalHost(page.hostname);
  if (host === undefined) return false;
  const kind = isLocalLoopbackHost(host)
    ? "loopback"
    : known.addresses.has(host)
      ? "address"
      : known.names.has(host)
        ? "name"
        : undefined;
  if (kind === undefined) return false;
  const peer = canonicalHost(arrival.peerAddress ?? "");
  const fromLoopback = peer !== undefined && isLocalLoopbackHost(peer);
  const dialled =
    fromLoopback && arrival.forwardedHost !== undefined
      ? arrival.forwardedHost.split(",").at(-1)?.trim()
      : arrival.host;
  if (dialled === undefined) return false;
  const dialledUrl = URL.parse(`${page.protocol}//${dialled}/`);
  // URL drops a port that is its scheme's default, so `:80` and none compare equal under `http:`.
  if (
    dialledUrl === null ||
    !isBareAuthority(dialledUrl) ||
    canonicalHost(dialledUrl.hostname) !== host ||
    dialledUrl.port !== page.port
  ) {
    return false;
  }
  const local = canonicalHost(arrival.localAddress ?? "");
  switch (kind) {
    case "loopback":
      return fromLoopback;
    case "address":
      return local === host;
    case "name":
      return local !== undefined && known.addresses.has(local);
  }
}

/**
 * Where the channel route learns the origins it admits. The default knows only the OS's names and the desktop renderer, which is right for a machine with nothing configured; the server provides `layer`, which adds its configured names, trusted origins and hosted app.
 */
export const MeshChannelOrigins = Context.Reference<{
  readonly known: Effect.Effect<MeshChannelKnownOrigins>;
}>("t3/mesh/MeshChannelOrigins", {
  defaultValue: () => ({
    known: Effect.sync(() => ({
      ...machineNames(),
      origins: new Set<string>(DESKTOP_RENDERER_ORIGINS),
    })),
  }),
});

// Both read state that changes rarely and cost a process or two loopback reads, so a page's handshakes in a burst share one read.
const CONFIGURED_NAME_TTL = Duration.seconds(30);
// A read that has not answered by then keeps the last names, so one hung read never stops the next refresh.
const CONFIGURED_NAME_READ_BOUND = Duration.seconds(10);

/**
 * The last value `read` gave, refreshed in the background once it is older than the cache's life, so an admission never waits on a read. Until the first read answers it is `initial`.
 */
const staleWhileRevalidate = Effect.fn("MeshChannelOrigins.staleWhileRevalidate")(function* <A>(
  read: Effect.Effect<A>,
  initial: A,
) {
  const scope = yield* Effect.scope;
  let value = initial;
  let readAt: number | undefined;
  let refreshing = false;
  const refresh = Effect.gen(function* () {
    refreshing = true;
    yield* read.pipe(
      Effect.timeoutOption(CONFIGURED_NAME_READ_BOUND),
      Effect.flatMap((answer) =>
        Effect.map(Clock.currentTimeMillis, (now) => {
          if (Option.isSome(answer)) value = answer.value;
          readAt = now;
        }),
      ),
      Effect.ensuring(Effect.sync(() => (refreshing = false))),
      Effect.forkIn(scope),
    );
  });
  yield* refresh;
  return Effect.gen(function* () {
    const now = yield* Clock.currentTimeMillis;
    if (
      !refreshing &&
      (readAt === undefined || now - readAt >= Duration.toMillis(CONFIGURED_NAME_TTL))
    ) {
      yield* refresh;
    }
    return value;
  });
});

/**
 * The server's own: the OS's names, its T3 Connect address and tailnet name, the cookie policy's trusted browser origins, and the hosted app for this build's channel.
 */
export const layer = Layer.effect(
  MeshChannelOrigins,
  Effect.gen(function* () {
    const config = yield* ServerConfig.ServerConfig;
    const endpoint = yield* CloudManagedEndpointRuntime.CloudManagedEndpointRuntime;
    const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
    // Validated as an origin: the scheme, host and port alone.
    const hostedApp = yield* agentApprovalAppUrlConfig;
    const origins = new Set([...trustedBrowserOrigins(config), hostedApp]);
    const connectHost = yield* staleWhileRevalidate(
      endpoint.inspectConnector.pipe(Effect.map((facts) => facts?.hostname ?? undefined)),
      undefined,
    );
    // A machine without Tailscale has no tailnet name; the read fails and names nothing.
    const tailnetHost = yield* staleWhileRevalidate(
      readTailscaleStatus.pipe(
        Effect.map((status) => status.magicDnsName ?? undefined),
        Effect.orElseSucceed(() => undefined),
        Effect.provideService(ChildProcessSpawner.ChildProcessSpawner, spawner),
      ),
      undefined,
    );
    return {
      known: Effect.gen(function* () {
        const own = machineNames();
        const configured = [yield* connectHost, yield* tailnetHost].flatMap((host) =>
          host === undefined ? [] : (canonicalHost(host) ?? []),
        );
        return { addresses: own.addresses, names: new Set([...own.names, ...configured]), origins };
      }),
    };
  }),
);
