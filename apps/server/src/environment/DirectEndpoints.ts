import type { ServerDirectEndpoint } from "@t3tools/contracts";
import {
  buildTailscaleHttpsBaseUrl,
  probeTailscaleHttpsEndpoint,
  readTailscaleStatus,
} from "@t3tools/tailscale";
import * as Context from "effect/Context";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Ref from "effect/Ref";
import { HttpClient } from "effect/http";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";
import * as NodeNet from "node:net";
import * as NodeOS from "node:os";

import * as HostProcess from "@t3tools/shared/HostProcess";
import {
  canonicalIpv6,
  formatHostForUrl,
  isTailnetHost,
  isUniqueLocalIpv6,
  isWildcardHost,
} from "@t3tools/shared/hostClassification";

import * as ServerConfig from "../config.ts";
import * as ServerEnvironment from "./ServerEnvironment.ts";
import {
  isLoopbackHost,
  isPrivateNetworkAddress,
  isTunnelInterface,
  type LinuxBridges,
  realInterfaceGroups,
} from "../startupAccess.ts";

type NetworkInterfacesMap = ReturnType<typeof NodeOS.networkInterfaces>;

// Stay below the config discovery timeout so slow Tailscale drops only the tailnet name.
const TAILSCALE_ENDPOINT_TIMEOUT = Duration.seconds(3);

export class DirectEndpoints extends Context.Service<
  DirectEndpoints,
  {
    readonly resolveAvailable: () => Effect.Effect<ReadonlyArray<ServerDirectEndpoint>>;
    readonly resolve: () => Effect.Effect<ReadonlyArray<ServerDirectEndpoint>>;
  }
>()("t3/environment/DirectEndpoints") {}

// Credentials travel over HTTP; public IPs leak them and hostnames can resolve differently per client.
const isAdvertisableAddress = (address: string): boolean =>
  NodeNet.isIPv4(address) && !address.startsWith("127.") && isPrivateNetworkAddress(address);

/**
 * A unique-local IPv6 address (fc00::/7): private like an IPv4 LAN address. Global addresses are
 * never advertised, as public IPv4 ones are not, and a link-local one needs a zone no client has.
 */
const isAdvertisableIpv6Address = (address: string): boolean =>
  NodeNet.isIPv6(address) && isUniqueLocalIpv6(address);

/**
 * Tailscale's interface: a tunnel that holds a tailnet address. Any host on a link can advertise
 * Tailscale's IPv6 range in a router advertisement, so the range alone never makes a LAN
 * interface one. macOS names it `utun`, so its IPv6 range is what tells it from other tunnels.
 */
const isTailscaleInterface = (
  name: string,
  entries: ReadonlyArray<NodeOS.NetworkInterfaceInfo>,
): boolean =>
  isTunnelInterface(name, entries) &&
  (/^tailscale/i.test(name) ||
    entries.some((entry) => entry.family === "IPv6" && isTailnetHost(entry.address)));

export function resolveBoundEndpoints(input: {
  readonly platform: NodeJS.Platform;
  readonly host: string | undefined;
  readonly port: number;
  readonly interfaces: NetworkInterfacesMap;
  /** A cloud VM's private network is its provider's, which no client shares. */
  readonly onCloudVm?: boolean;
  readonly bridges?: LinuxBridges;
  /** Canonical IPv6 addresses that are temporary or deprecated, which are never listed. */
  readonly unstableIpv6?: ReadonlySet<string>;
}): ReadonlyArray<ServerDirectEndpoint> {
  if (isLoopbackHost(input.host)) return [];
  const tailscaleAddresses = new Set(
    Object.entries(input.interfaces).flatMap(([name, entries = []]) =>
      isTailscaleInterface(name, entries) ? entries.map((entry) => entry.address) : [],
    ),
  );
  const eligible = realInterfaceGroups(input.interfaces, input.platform, input.bridges);
  const usable = (entry: NodeOS.NetworkInterfaceInfo) => !entry.internal;
  // A tunnel has no link: only its IPv4 address (a tailnet) is advertised, never its IPv6 ones.
  const isUnstable = (address: string) => {
    const canonical = canonicalIpv6(address);
    return canonical !== null && input.unstableIpv6?.has(canonical) === true;
  };
  const ipv6Held = eligible.flatMap(({ entries, tunnel }) =>
    tunnel
      ? []
      : entries.filter(
          (entry) =>
            entry.family === "IPv6" &&
            usable(entry) &&
            isAdvertisableIpv6Address(entry.address) &&
            !isUnstable(entry.address),
        ),
  );
  const listensOnIpv6 = input.host === "::" || input.host === "[::]";
  const explicit = input.host === undefined ? null : canonicalIpv6(input.host);
  const addresses = isWildcardHost(input.host)
    ? [
        ...eligible
          .flatMap(({ entries }) => entries)
          .filter(
            (entry) =>
              entry.family === "IPv4" && usable(entry) && isAdvertisableAddress(entry.address),
          ),
        // An IPv4 wildcard socket takes no IPv6 connection, so only a `::` bind lists them.
        ...(listensOnIpv6 ? ipv6Held : []),
      ].map((entry) => entry.address)
    : [
        ...[input.host!].filter(
          (address) =>
            isAdvertisableAddress(address) || (NodeNet.isIPv6(address) && isTailnetHost(address)),
        ),
        // Whatever the bind is spelt like, it is listed as the interface spells the address.
        ...ipv6Held
          .filter((entry) => canonicalIpv6(entry.address) === explicit)
          .map((entry) => entry.address),
      ];
  return [...new Set(addresses)]
    .filter((address) => !input.onCloudVm || tailscaleAddresses.has(address))
    .map((address) => ({
      kind: tailscaleAddresses.has(address) ? "tailnet" : "lan",
      httpBaseUrl: `http://${formatHostForUrl(address)}:${input.port}/`,
    }));
}

const SYSFS_NET = "/sys/class/net";

/**
 * Linux bridges with no port leading to a NIC, such as a container network
 * under any name. A host bridge like `br0` enslaves the NIC, directly or
 * through a bond or VLAN, and stays listed.
 */
export const readIsolatedLinuxBridges = Effect.fn("DirectEndpoints.readIsolatedLinuxBridges")(
  function* (names: ReadonlyArray<string>, root = SYSFS_NET) {
    const fs = yield* FileSystem.FileSystem;
    const exists = (path: string) => fs.exists(path).pipe(Effect.orElseSucceed(() => false));
    const list = (path: string) =>
      fs.readDirectory(path).pipe(Effect.orElseSucceed((): ReadonlyArray<string> => []));
    const reachesHardware: (name: string, depth: number) => Effect.Effect<boolean> =
      Effect.fnUntraced(function* (name: string, depth: number) {
        if (yield* exists(`${root}/${name}/device`)) return true;
        if (depth === 0) return false;
        const lowers = (yield* list(`${root}/${name}`)).flatMap((entry) =>
          entry.startsWith("lower_") ? [entry.slice("lower_".length)] : [],
        );
        for (const lower of lowers) {
          if (yield* reachesHardware(lower, depth - 1)) return true;
        }
        return false;
      });
    const isolated = new Set<string>();
    for (const name of names) {
      if (!(yield* exists(`${root}/${name}/bridge`))) continue;
      let uplinked = false;
      for (const port of yield* list(`${root}/${name}/brif`)) {
        if (yield* reachesHardware(port, 3)) {
          uplinked = true;
          break;
        }
      }
      if (!uplinked) isolated.add(name);
    }
    return isolated;
  },
);

// IFA_F_TEMPORARY, IFA_F_DADFAILED, IFA_F_DEPRECATED and IFA_F_TENTATIVE: addresses that rotate
// daily, linger for days after rotating, or cannot yet be used.
const UNSTABLE_IPV6_FLAGS = 0x01 | 0x08 | 0x20 | 0x40;

/**
 * The IPv6 addresses the kernel flags as temporary, deprecated or tentative, in canonical form,
 * from `/proc/net/if_inet6` (address, index, prefix length, scope, flags, name per line). Only
 * Linux says so: Node's interface data does not, so elsewhere a held temporary address can be
 * listed until the interface drops it.
 */
export const readUnstableIpv6 = Effect.fn("DirectEndpoints.readUnstableIpv6")(function* (
  path = "/proc/net/if_inet6",
) {
  const fs = yield* FileSystem.FileSystem;
  const text = yield* fs.readFileString(path).pipe(Effect.orElseSucceed(() => ""));
  const unstable = new Set<string>();
  for (const line of text.split("\n")) {
    const [hex, , , , flags] = line.trim().split(/\s+/u);
    if (hex === undefined || hex.length !== 32 || flags === undefined) continue;
    if ((Number.parseInt(flags, 16) & UNSTABLE_IPV6_FLAGS) === 0) continue;
    const groups = hex.match(/.{4}/gu);
    const canonical = groups === null ? null : canonicalIpv6(groups.join(":"));
    if (canonical !== null) unstable.add(canonical);
  }
  return unstable;
});

/**
 * What sysfs says about Linux bridges: isolated ones (see `readIsolatedLinuxBridges`) and the
 * interfaces enslaved to one, which have a `brport` directory.
 */
export const readLinuxBridges = Effect.fn("DirectEndpoints.readLinuxBridges")(function* (
  names: ReadonlyArray<string>,
  root = SYSFS_NET,
) {
  const fs = yield* FileSystem.FileSystem;
  const isolated = yield* readIsolatedLinuxBridges(names, root);
  const ports = new Set<string>();
  for (const name of names) {
    if (yield* fs.exists(`${root}/${name}/brport`).pipe(Effect.orElseSucceed(() => false))) {
      ports.add(name);
    }
  }
  return { isolated, ports } satisfies LinuxBridges;
});

/**
 * AWS, GCP, Azure, DigitalOcean, Hetzner, Linode, Vultr, and Oracle all serve
 * instance metadata at this address. A plain TCP connect skips HTTP proxies,
 * which would otherwise answer for a machine that is not in a cloud.
 */
const CLOUD_METADATA_ADDRESS = "169.254.169.254";
const CLOUD_METADATA_TIMEOUT_MS = 300;

const probeCloudMetadata = Effect.callback<boolean>((resume) => {
  const socket = NodeNet.connect({
    host: CLOUD_METADATA_ADDRESS,
    port: 80,
    timeout: CLOUD_METADATA_TIMEOUT_MS,
  });
  let settled = false;
  const settle = (found: boolean) => {
    if (settled) return;
    settled = true;
    socket.destroy();
    resume(Effect.succeed(found));
  };
  socket.once("connect", () => settle(true));
  socket.once("timeout", () => settle(false));
  socket.once("error", () => settle(false));
  return Effect.sync(() => socket.destroy());
});

/** @public */
export const make = Effect.gen(function* () {
  const config = yield* ServerConfig.ServerConfig;
  const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
  const httpClient = yield* HttpClient.HttpClient;
  const platform = yield* HostProcess.Platform;
  const fileSystem = yield* FileSystem.FileSystem;
  const environmentId = yield* (yield* ServerEnvironment.ServerEnvironment).getEnvironmentId;
  // Only the service default listens on every interface without being asked,
  // so only it checks once whether it runs in a cloud. The check starts now so
  // the first client does not wait for its timeout.
  const onCloudVm = config.privateNetworkOnly
    ? yield* Effect.cached(probeCloudMetadata)
    : Effect.succeed(false);
  yield* Effect.forkDetach(onCloudVm);

  const servedEndpoint = yield* Ref.make<Option.Option<string>>(Option.none());
  const resolveAvailable = Effect.fn("DirectEndpoints.resolveAvailable")(function* () {
    const interfaces = NodeOS.networkInterfaces();
    const linux = platform === "linux";
    const bridges = linux
      ? yield* readLinuxBridges(Object.keys(interfaces)).pipe(
          Effect.provideService(FileSystem.FileSystem, fileSystem),
        )
      : undefined;
    const unstableIpv6 = linux
      ? yield* readUnstableIpv6().pipe(Effect.provideService(FileSystem.FileSystem, fileSystem))
      : undefined;
    const endpoints = [
      ...resolveBoundEndpoints({
        platform,
        host: config.host,
        port: config.port,
        interfaces,
        onCloudVm: yield* onCloudVm,
        ...(bridges === undefined ? {} : { bridges }),
        ...(unstableIpv6 === undefined ? {} : { unstableIpv6 }),
      }),
    ];
    const servedUrl = yield* Ref.get(servedEndpoint);
    if (Option.isSome(servedUrl)) endpoints.push({ kind: "tailnet", httpBaseUrl: servedUrl.value });
    return endpoints;
  });

  const resolve = Effect.gen(function* () {
    // Serve setup can fail without stopping startup; advertise only after it answers as this server.
    if (config.tailscaleServeEnabled) {
      const servedUrl = yield* readTailscaleStatus.pipe(
        Effect.map((status) => status.magicDnsName),
        Effect.flatMap((magicDnsName) => {
          if (magicDnsName === null) return Effect.succeed(null);
          const httpBaseUrl = buildTailscaleHttpsBaseUrl({
            magicDnsName,
            servePort: config.tailscaleServePort,
          });
          return probeTailscaleHttpsEndpoint({ baseUrl: httpBaseUrl, environmentId }).pipe(
            Effect.map((reachable) => (reachable ? httpBaseUrl : null)),
          );
        }),
        Effect.timeoutOption(TAILSCALE_ENDPOINT_TIMEOUT),
        Effect.map(Option.flatMap(Option.fromNullishOr)),
        Effect.orElseSucceed(() => Option.none<string>()),
        Effect.provideService(ChildProcessSpawner.ChildProcessSpawner, spawner),
        Effect.provideService(HttpClient.HttpClient, httpClient),
      );
      yield* Ref.set(servedEndpoint, servedUrl);
    }
    return yield* resolveAvailable();
  });

  return DirectEndpoints.of({
    resolveAvailable,
    resolve: Effect.fn("DirectEndpoints.resolve")(function () {
      return resolve;
    }),
  });
});

export const layer = Layer.effect(DirectEndpoints, make);
