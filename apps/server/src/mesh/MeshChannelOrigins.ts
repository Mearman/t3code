// @effect-diagnostics nodeBuiltinImport:off - The names a machine knows for itself come from its OS.
import * as NodeOS from "node:os";

import { readTailscaleStatus } from "@t3tools/tailscale";
import { isLocalLoopbackHost, normalizeHostname } from "@t3tools/shared/hostClassification";
import * as Context from "effect/Context";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";

import { trustedBrowserOrigins } from "../auth/EnvironmentAuth.ts";
import * as CloudManagedEndpointRuntime from "../cloud/ManagedEndpointRuntime.ts";
import { agentApprovalAppUrlConfig } from "../cloud/publicConfig.ts";
import * as ServerConfig from "../config.ts";
import { DESKTOP_RENDERER_ORIGINS } from "../httpCors.ts";

/** What a browser's channel handshake may come from. */
export interface MeshChannelKnownOrigins {
  /** Host names and addresses this machine knows for itself, normalised; a page on any port of one passes. */
  readonly hosts: ReadonlySet<string>;
  /** Whole origins trusted as they are, as the cookie policy trusts them, and the hosted app's. */
  readonly origins: ReadonlySet<string>;
}

/**
 * The names this machine's OS gives it: every interface address, its host name and `<host name>.local`. `localhost` and the loopback addresses pass without being listed.
 */
export const machineHosts = (
  interfaces: ReturnType<typeof NodeOS.networkInterfaces> = NodeOS.networkInterfaces(),
  hostname: string = NodeOS.hostname(),
): ReadonlyArray<string> => {
  const name = normalizeHostname(hostname);
  const addresses = Object.values(interfaces).flatMap((entries) =>
    (entries ?? []).map((entry) => normalizeHostname(entry.address.split("%")[0] ?? entry.address)),
  );
  return [...addresses, name, `${name}.local`];
};

/**
 * Whether a handshake whose `Origin` header is `origin` may be admitted. It never consults the request's own `Host`, `X-Forwarded-Host` or `Sec-Fetch-Site`: a page on a name its author controls can point that name at this machine (DNS rebinding), and then all three agree with its `Origin`. `null`, the origin of a sandboxed frame or a `file:` page, is never admitted.
 */
export function admitsMeshOrigin(origin: string, known: MeshChannelKnownOrigins): boolean {
  if (known.origins.has(origin)) return true;
  const url = URL.parse(origin);
  if (url === null || (url.protocol !== "http:" && url.protocol !== "https:")) return false;
  const host = normalizeHostname(url.hostname);
  return isLocalLoopbackHost(host) || known.hosts.has(host);
}

/**
 * Where the channel route learns the origins it admits. The default knows only the OS's names and the desktop renderer, which is right for a machine with nothing configured; the server provides `layer`, which adds its configured names, trusted origins and hosted app.
 */
export const MeshChannelOrigins = Context.Reference<{
  readonly known: Effect.Effect<MeshChannelKnownOrigins>;
}>("t3/mesh/MeshChannelOrigins", {
  defaultValue: () => ({
    known: Effect.sync(() => ({
      hosts: new Set(machineHosts()),
      origins: new Set<string>(DESKTOP_RENDERER_ORIGINS),
    })),
  }),
});

// Both read state that changes rarely and cost a process or two loopback reads, so a page's handshakes in a burst share one read.
const CONFIGURED_NAME_TTL = Duration.seconds(30);

/**
 * The server's own: the OS's names, its T3 Connect address and tailnet name, the cookie policy's trusted browser origins, and the hosted app for this build's channel.
 */
export const layer = Layer.effect(
  MeshChannelOrigins,
  Effect.gen(function* () {
    const config = yield* ServerConfig.ServerConfig;
    const endpoint = yield* CloudManagedEndpointRuntime.CloudManagedEndpointRuntime;
    const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
    const hostedApp = yield* agentApprovalAppUrlConfig;
    const origins = new Set([...trustedBrowserOrigins(config), new URL(hostedApp).origin]);
    const connectHost = yield* endpoint.inspectConnector.pipe(
      Effect.map((facts) => facts?.hostname ?? undefined),
      Effect.cachedWithTTL(CONFIGURED_NAME_TTL),
    );
    // A machine without Tailscale has no tailnet name; the read fails and names nothing.
    const tailnetHost = yield* readTailscaleStatus.pipe(
      Effect.map((status) => status.magicDnsName ?? undefined),
      Effect.orElseSucceed(() => undefined),
      Effect.provideService(ChildProcessSpawner.ChildProcessSpawner, spawner),
      Effect.cachedWithTTL(CONFIGURED_NAME_TTL),
    );
    return {
      known: Effect.gen(function* () {
        const configured = [yield* connectHost, yield* tailnetHost].flatMap((host) =>
          host === undefined ? [] : [normalizeHostname(host)],
        );
        return { hosts: new Set([...machineHosts(), ...configured]), origins };
      }),
    };
  }),
);
