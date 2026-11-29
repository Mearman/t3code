// @effect-diagnostics nodeBuiltinImport:off - The private-network gate guards the node:http server.
import type * as NodeHttp from "node:http";
import * as NodeNet from "node:net";
import * as NodeOS from "node:os";

import {
  formatHostForUrl,
  isPrivateNetworkHost,
  isSharedAddressSpaceHost,
  canonicalIpv6,
  isUniqueLocalIpv6,
  isIpv6WildcardHost,
  isLinkLocalIpv6,
  isWildcardHost,
} from "@t3tools/shared/hostClassification";
import * as HostProcess from "@t3tools/shared/HostProcess";
import { QrCode } from "@t3tools/shared/qrCode";
import { buildPairingAppLink } from "@t3tools/shared/remote";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import { HttpServer } from "effect/http";
import * as NetAddress from "effect/net/NetAddress";

import * as ServerConfig from "./config.ts";
import * as EnvironmentAuth from "./auth/EnvironmentAuth.ts";

export interface HeadlessServeAccessInfo {
  readonly connectionString: string;
  readonly token: string;
  readonly pairingUrl: string;
}

type NetworkInterfacesMap = ReturnType<typeof NodeOS.networkInterfaces>;

export const isLoopbackHost = (host: string | undefined): boolean => {
  if (!host || host.length === 0) {
    return true;
  }

  return (
    host === "localhost" ||
    host === "127.0.0.1" ||
    host === "::1" ||
    host === "[::1]" ||
    host.startsWith("127.")
  );
};

/**
 * Container and VM networks (Docker, libvirt, VMware, VirtualBox, Hyper-V, macOS's `bridge100`+)
 * and Apple's peer-to-peer radio links (`awdl`, `llw`) reach no shared network. A host bridge such
 * as `br0` or `vmbr0` carries the LAN address, so it stays listed.
 */
const VIRTUAL_INTERFACE =
  /^(docker|br-|veth|virbr|vmnet|vboxnet|vEthernet|podman|cni|flannel|cali|lxcbr|lxdbr|bridge[1-9]\d\d|awdl|llw|cilium|kube-ipvs|weave|nebula|zt|vxlan|geneve|tunl|incus|lxc|lxd)/;

// VirtualBox and VMware host-only adapters on Windows. Their names are mutable; Linux bridges can inherit these MACs.
const WINDOWS_HOST_ADAPTER_MAC = /^(0a:00:27|00:50:56:c0:00):/i;

/**
 * systemd-nspawn's `ve-*`/`vz-*` and NixOS containers' `vb-*` name host-side
 * veths after the machine. Windows aliases are user-renameable, so these
 * prefixes only apply to Linux interface discovery.
 */
const LINUX_CONTAINER_INTERFACE = /^(ve-|vb-|vz-)/;

const isVirtualInterface = (name: string, platform: NodeJS.Platform): boolean =>
  VIRTUAL_INTERFACE.test(name) || (platform === "linux" && LINUX_CONTAINER_INTERFACE.test(name));

const TUNNEL_NAME = /^(utun|tun|tap|tailscale|wg|ppp|ipsec|gif|stf|sit|ip6tnl|vti|wireguard)/i;
const NO_HARDWARE_ADDRESS = "00:00:00:00:00:00";

/**
 * A tunnel: a device named as one, or with no hardware address. Its IPv6 link-local address names
 * no network, so IPv6 on it is skipped; its IPv4 address is configured on purpose and is kept.
 * Misses VPNs with a hardware address and a generic name; see `docs/internals/18_mesh.md`.
 */
export const isTunnelInterface = (
  name: string,
  entries: ReadonlyArray<NodeOS.NetworkInterfaceInfo>,
) =>
  TUNNEL_NAME.test(name) ||
  (entries.length > 0 &&
    entries.every((entry) => !entry.internal && entry.mac === NO_HARDWARE_ADDRESS));

/** Linux bridge facts read from sysfs; see `readLinuxBridges`. */
export interface LinuxBridges {
  /** Bridges with no port that reaches hardware, such as a container network under any name. */
  readonly isolated: ReadonlySet<string>;
  /** Interfaces enslaved to a bridge: the bridge carries the link's address, not the port. */
  readonly ports: ReadonlySet<string>;
}

export const NO_LINUX_BRIDGES: LinuxBridges = { isolated: new Set(), ports: new Set() };

/**
 * The one definition of which interfaces are real networks, shared by direct endpoints and
 * discovery: not a container or VM network, peer-to-peer link, isolated bridge or bridge port, and
 * without Windows host-only adapter addresses. Loopback is kept, as its caller decides what it is
 * for; `tunnel` says the interface is one (see `isTunnelInterface`).
 */
export const realInterfaceGroups = (
  interfaces: NetworkInterfacesMap,
  platform: NodeJS.Platform,
  bridges: LinuxBridges = NO_LINUX_BRIDGES,
): ReadonlyArray<{
  readonly name: string;
  readonly entries: ReadonlyArray<NodeOS.NetworkInterfaceInfo>;
  readonly tunnel: boolean;
}> =>
  Object.entries(interfaces).flatMap(([name, entries = []]) => {
    if (
      isVirtualInterface(name, platform) ||
      bridges.isolated.has(name) ||
      bridges.ports.has(name)
    ) {
      return [];
    }
    const usable = entries.filter(
      (entry) => !(platform === "win32" && WINDOWS_HOST_ADAPTER_MAC.test(entry.mac)),
    );
    return usable.length === 0
      ? []
      : [{ name, entries: usable, tunnel: isTunnelInterface(name, entries) }];
  });

/**
 * Loopback or private-range IPv4 (LAN, tailnet, CGNAT), not link-local, in
 * plain or IPv4-mapped IPv6 form.
 */
export const isPrivateNetworkAddress = (address: string): boolean => {
  const ipv4 = address.replace(/^::ffff:/i, "");
  return NodeNet.isIPv4(ipv4) && !ipv4.startsWith("169.254.") && isPrivateNetworkHost(ipv4);
};

/**
 * An IPv6 loopback or unique-local address (fc00::/7), the IPv6 counterparts of the IPv4 private
 * ranges. Link-local and global addresses are not: a link-local one is excluded as 169.254 is, and
 * a global one is public. IPv4-mapped addresses are covered by `isPrivateNetworkAddress`.
 */
const isPrivateIpv6Address = (address: string): boolean =>
  NodeNet.isIPv6(address) && (address === "::1" || isUniqueLocalIpv6(address));

/**
 * A private-network listener binds every interface but serves only
 * connections that stay on loopback, a LAN, or the tailnet, over IPv4 or IPv6. Both ends must be
 * private: a cloud VM or a router port forward hands public clients to a
 * private local address.
 */
export const acceptsPrivateNetworkConnection = (socket: {
  readonly localAddress?: string | undefined;
  readonly remoteAddress?: string | undefined;
}): boolean =>
  [socket.localAddress, socket.remoteAddress].every(
    (address) =>
      address !== undefined && (isPrivateNetworkAddress(address) || isPrivateIpv6Address(address)),
  );

const SYSFS_NET = "/sys/class/net";

/**
 * Linux bridges with no port leading to a NIC, such as a container network
 * under any name. A host bridge like `br0` enslaves the NIC, directly or
 * through a bond or VLAN, and stays listed.
 */
export const readIsolatedLinuxBridges = Effect.fn("startupAccess.readIsolatedLinuxBridges")(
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

/**
 * What sysfs says about Linux bridges: isolated ones (see `readIsolatedLinuxBridges`) and the
 * interfaces enslaved to one, which have a `brport` directory.
 */
export const readLinuxBridges = Effect.fn("startupAccess.readLinuxBridges")(function* (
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

// IFA_F_TEMPORARY, IFA_F_DADFAILED, IFA_F_DEPRECATED and IFA_F_TENTATIVE: addresses that rotate
// daily, linger for days after rotating, or cannot yet be used.
const UNSTABLE_IPV6_FLAGS = 0x01 | 0x08 | 0x20 | 0x40;
const TENTATIVE_IPV6_FLAG = 0x40;
const DAD_FAILED_IPV6_FLAG = 0x08;

/**
 * The canonical IPv6 addresses whose kernel flags include any of `mask`, from
 * `/proc/net/if_inet6` (address, index, prefix length, scope, flags, name per line). Only Linux
 * says so: Node's interface data does not, so elsewhere a held temporary address can be listed
 * until the interface drops it.
 */
const readFlaggedIpv6 = Effect.fn("startupAccess.readFlaggedIpv6")(function* (
  mask: number,
  path: string | undefined,
  excluding = 0,
) {
  const fs = yield* FileSystem.FileSystem;
  const text = yield* fs
    .readFileString(path ?? (yield* Ipv6FlagsPath))
    .pipe(Effect.orElseSucceed(() => ""));
  const flagged = new Set<string>();
  for (const line of text.split("\n")) {
    const [hex, , , , flags] = line.trim().split(/\s+/u);
    if (hex === undefined || hex.length !== 32 || flags === undefined) continue;
    const bits = Number.parseInt(flags, 16);
    if ((bits & mask) === 0 || (bits & excluding) !== 0) continue;
    const groups = hex.match(/.{4}/gu);
    const canonical = groups === null ? null : canonicalIpv6(groups.join(":"));
    if (canonical !== null) flagged.add(canonical);
  }
  return flagged;
});

/** Where the kernel lists IPv6 addresses with their flags; a test points it at a fixture. */
export const Ipv6FlagsPath = Context.Reference<string>("t3/startupAccess/Ipv6FlagsPath", {
  defaultValue: () => "/proc/net/if_inet6",
});

/** Addresses the kernel flags as temporary, deprecated, tentative or failed duplicate detection. */
export const readUnstableIpv6 = (path?: string) => readFlaggedIpv6(UNSTABLE_IPV6_FLAGS, path);

/**
 * Addresses still in duplicate-address detection, which settle or fail within seconds. Linux keeps
 * the tentative flag on an address that failed, so a failed one is not waiting.
 */
const readTentativeIpv6 = (path?: string) =>
  readFlaggedIpv6(TENTATIVE_IPV6_FLAG, path, DAD_FAILED_IPV6_FLAG);

const isStableUnique = (address: string, unstable: ReadonlySet<string>): boolean => {
  const canonical = canonicalIpv6(address);
  return canonical === null || !unstable.has(canonical);
};

/** A real, non-tunnel interface with an IPv6 unique-local address that passes `usable`. */
const holdsUniqueLocal = (
  interfaces: NetworkInterfacesMap,
  platform: NodeJS.Platform,
  bridges: LinuxBridges,
  usable: (address: string) => boolean,
): boolean =>
  realInterfaceGroups(interfaces, platform, bridges).some(
    ({ entries, tunnel }) =>
      !tunnel &&
      entries.some(
        (entry) =>
          entry.family === "IPv6" &&
          !entry.internal &&
          isUniqueLocalIpv6(entry.address) &&
          usable(entry.address),
      ),
  );

/**
 * The service binds `::` only when a real, non-tunnel interface holds a stable unique-local
 * address, else `0.0.0.0`: a `::` listener completes TCP handshakes with any routable IPv6 peer
 * before the gate closes them.
 */
export const defaultPrivateNetworkHost = (
  interfaces: NetworkInterfacesMap,
  platform: NodeJS.Platform,
  unstable: ReadonlySet<string> = new Set(),
  bridges: LinuxBridges = NO_LINUX_BRIDGES,
): string =>
  holdsUniqueLocal(interfaces, platform, bridges, (address) => isStableUnique(address, unstable))
    ? "::"
    : "0.0.0.0";

/** How long start-up waits for a unique-local address in duplicate-address detection to settle. */
export const UNIQUE_LOCAL_SETTLE_TIMEOUT = Duration.seconds(15);
const UNIQUE_LOCAL_SETTLE_POLL = Duration.seconds(1);

/**
 * Chooses the service's default host once at start and logs why. On Linux a unique-local address
 * still in duplicate-address detection gets `UNIQUE_LOCAL_SETTLE_TIMEOUT` to settle first.
 */
export const resolveDefaultPrivateNetworkHost = Effect.fn("resolveDefaultPrivateNetworkHost")(
  function* () {
    const readInterfaces = yield* HostProcess.NetworkInterfaces;
    const platform = yield* HostProcess.Platform;
    const linux = platform === "linux";
    const fs = yield* FileSystem.FileSystem;
    const attempts = Math.ceil(
      Duration.toMillis(UNIQUE_LOCAL_SETTLE_TIMEOUT) / Duration.toMillis(UNIQUE_LOCAL_SETTLE_POLL),
    );
    for (let attempt = 0; ; attempt++) {
      const interfaces = readInterfaces();
      const bridges = linux
        ? yield* readLinuxBridges(Object.keys(interfaces)).pipe(
            Effect.provideService(FileSystem.FileSystem, fs),
          )
        : NO_LINUX_BRIDGES;
      const unstable = linux ? yield* readUnstableIpv6() : new Set<string>();
      const host = defaultPrivateNetworkHost(interfaces, platform, unstable, bridges);
      if (host === "::") {
        yield* Effect.logInfo("Listening on every IPv4 and IPv6 interface", {
          reason: "a real interface holds a stable unique-local IPv6 address",
        });
        return host;
      }
      const tentative = linux ? yield* readTentativeIpv6() : new Set<string>();
      const settling = holdsUniqueLocal(interfaces, platform, bridges, (address) => {
        const canonical = canonicalIpv6(address);
        return canonical !== null && tentative.has(canonical);
      });
      if (!settling || attempt >= attempts) {
        yield* Effect.logInfo("Listening on every IPv4 interface only", {
          reason: settling
            ? "a unique-local IPv6 address was still in duplicate-address detection at the timeout"
            : "no real interface holds a stable unique-local IPv6 address",
          note: "an IPv6 unique-local address that arrives later needs a service restart",
        });
        return host;
      }
      yield* Effect.sleep(UNIQUE_LOCAL_SETTLE_POLL);
    }
  },
);

const CLOSED_CONNECTION_LOG_INTERVAL_NANOS = 60_000_000_000n;

/**
 * Closing is silent to the client, so closed connections are logged with both
 * addresses: the first at once, then at most one line a minute with a count, so
 * a connect flood from outside cannot grow the service log without bound.
 */
// Untraced: the captured context would otherwise tie every later warning to a span that ended at startup.
export const closeNonPrivateNetworkConnections = Effect.fnUntraced(function* (
  server: NodeHttp.Server,
) {
  const runSync = Effect.runSyncWith(yield* Effect.context<never>());
  let nextLogAt: bigint | undefined;
  let closedSinceLastLog = 0;
  server.on("connection", (socket) => {
    if (acceptsPrivateNetworkConnection(socket)) return;
    // Read before destroy: Node forgets localAddress once the handle closes.
    const addresses = { localAddress: socket.localAddress, remoteAddress: socket.remoteAddress };
    socket.destroy();
    runSync(
      Effect.gen(function* () {
        // Monotonic: a wall clock set backwards must not silence the warnings.
        const now = yield* Clock.monotonicTimeNanos;
        if (nextLogAt !== undefined && now < nextLogAt) {
          closedSinceLastLog += 1;
          return;
        }
        nextLogAt = now + CLOSED_CONNECTION_LOG_INTERVAL_NANOS;
        yield* Effect.logWarning("closed a connection outside the private network", {
          ...addresses,
          ...(closedSinceLastLog > 0 ? { closedSinceLastLog } : {}),
        });
        closedSinceLastLog = 0;
      }),
    );
  });
});

export const loopbackUrlHostForAddress = (address: NetAddress.InetAddress): string =>
  NetAddress.isUnspecified(address.address)
    ? "127.0.0.1"
    : NetAddress.formatUrlHostString(NetAddress.formatIp(address.address));

const normalizeHost = (host: string): string =>
  host.startsWith("[") && host.endsWith("]") ? host.slice(1, -1) : host;

const isIpv4Family = (family: string | number): boolean => family === "IPv4" || family === 4;

const isIpv6Family = (family: string | number): boolean => family === "IPv6" || family === 6;

// A startup URL names the address the server bound; `localhost` can resolve to the other
// address family, where this server is not listening.
const loopbackAddressFor = (host: string | undefined): string =>
  isIpv6WildcardHost(host) ? "::1" : "127.0.0.1";

/** The origin a browser on this machine uses to reach a server bound to `host`. */
export const resolveLocalOrigin = (
  host: string | undefined,
  port: number,
  privateNetworkOnly = false,
): string =>
  // The service's dual-stack `::` listener also takes 127.0.0.1, so its origin stays IPv4 and the
  // browser state saved under it survives the default host change.
  `http://${formatHostForUrl(privateNetworkOnly ? "127.0.0.1" : host && !isWildcardHost(host) ? normalizeHost(host) : loopbackAddressFor(host))}:${port}`;

/** The origin a browser on this machine uses, from the configuration the server started with. */
export const resolveConfiguredLocalOrigin = (config: {
  readonly host: string | undefined;
  readonly port: number;
  readonly privateNetworkOnly?: boolean | undefined;
}): string => resolveLocalOrigin(config.host, config.port, config.privateNetworkOnly === true);

const resolveHeadlessConnectionHost = (
  host: string | undefined,
  interfaces: NetworkInterfacesMap,
  privateNetworkOnly: boolean,
  platform: NodeJS.Platform,
  unstable: ReadonlySet<string>,
  bridges: LinuxBridges,
): string => {
  if (!host) {
    return loopbackAddressFor(host);
  }

  if (!isWildcardHost(host)) {
    return normalizeHost(host);
  }

  const interfaceEntries = Object.entries(interfaces).flatMap(([name, entries]) =>
    privateNetworkOnly && isVirtualInterface(name, platform) ? [] : (entries ?? []),
  );
  const externalIpv4Entries = interfaceEntries.filter(
    (entry) =>
      !entry.internal &&
      isIpv4Family(entry.family) &&
      (!privateNetworkOnly ||
        (isPrivateNetworkAddress(entry.address) &&
          !(platform === "win32" && WINDOWS_HOST_ADAPTER_MAC.test(entry.mac)))),
  );
  // A tailnet or other CGNAT address reaches fewer devices than the LAN one.
  const externalIpv4 = privateNetworkOnly
    ? (externalIpv4Entries.find((entry) => !isSharedAddressSpaceHost(entry.address)) ??
      externalIpv4Entries[0])
    : externalIpv4Entries[0];
  if (externalIpv4) {
    return externalIpv4.address;
  }
  if (privateNetworkOnly) {
    // Only a `::` listener takes IPv6 peers, so only then is an IPv6-only network's unique-local
    // address a name the listener answers. The address is of a real, non-tunnel interface.
    const privateIpv6 = isIpv6WildcardHost(host)
      ? realInterfaceGroups(interfaces, platform, bridges)
          .filter(({ tunnel }) => !tunnel)
          .flatMap(({ entries }) => entries)
          .find(
            (entry) =>
              isIpv6Family(entry.family) &&
              !entry.internal &&
              isUniqueLocalIpv6(entry.address) &&
              isStableUnique(entry.address, unstable),
          )
      : undefined;
    return privateIpv6 ? normalizeHost(privateIpv6.address) : loopbackAddressFor(host);
  }

  // An IPv4 listener takes no IPv6 peer, and a link-local address names no network without a
  // zone, so only a `::` listener is named by one of the host's other IPv6 addresses.
  const externalIpv6 = isIpv6WildcardHost(host)
    ? interfaceEntries.find(
        (entry) => !entry.internal && isIpv6Family(entry.family) && !isLinkLocalIpv6(entry.address),
      )
    : undefined;
  return externalIpv6 ? normalizeHost(externalIpv6.address) : loopbackAddressFor(host);
};

/** The interfaces and Linux facts a connection string is worked out from, read now. */
export const readHostNetworkFacts = Effect.fn("startupAccess.readHostNetworkFacts")(function* () {
  const platform = yield* HostProcess.Platform;
  const fs = yield* FileSystem.FileSystem;
  const interfaces = (yield* HostProcess.NetworkInterfaces)();
  const linux = platform === "linux";
  return {
    platform,
    interfaces,
    unstableIpv6: linux ? yield* readUnstableIpv6() : new Set<string>(),
    bridges: linux
      ? yield* readLinuxBridges(Object.keys(interfaces)).pipe(
          Effect.provideService(FileSystem.FileSystem, fs),
        )
      : NO_LINUX_BRIDGES,
  };
});

export const resolveHeadlessConnectionString = (
  host: string | undefined,
  port: number,
  options: {
    readonly interfaces?: NetworkInterfacesMap;
    readonly privateNetworkOnly?: boolean | undefined;
    readonly platform: NodeJS.Platform;
    /** Canonical IPv6 addresses the kernel flags as temporary or deprecated; see `readUnstableIpv6`. */
    readonly unstableIpv6?: ReadonlySet<string>;
    /** Linux bridge facts, so an isolated bridge or bridge port is not a network. */
    readonly bridges?: LinuxBridges;
  },
): string => {
  const connectionHost = resolveHeadlessConnectionHost(
    host,
    options.interfaces ?? NodeOS.networkInterfaces(),
    options.privateNetworkOnly === true,
    options.platform,
    options.unstableIpv6 ?? new Set(),
    options.bridges ?? NO_LINUX_BRIDGES,
  );
  return `http://${formatHostForUrl(connectionHost)}:${port}`;
};

const resolveListeningPort = (address: unknown, fallbackPort: number): number => {
  if (
    typeof address === "object" &&
    address !== null &&
    "port" in address &&
    typeof address.port === "number"
  ) {
    return address.port;
  }
  return fallbackPort;
};

export const buildPairingUrl = (connectionString: string, token: string): string => {
  const url = new URL(connectionString);
  url.pathname = "/pair";
  url.searchParams.delete("token");
  url.hash = new URLSearchParams([["token", token]]).toString();
  return url.toString();
};

export const renderTerminalQrCode = (value: string, margin = 2): string => {
  const qrCode = QrCode.encodeText(value, QrCode.Ecc.MEDIUM);
  const rows: Array<string> = [];
  const isDark = (x: number, y: number): boolean =>
    x >= 0 && x < qrCode.size && y >= 0 && y < qrCode.size && qrCode.getModule(x, y);

  for (let y = -margin; y < qrCode.size + margin; y += 2) {
    let row = "";

    for (let x = -margin; x < qrCode.size + margin; x += 1) {
      const topDark = isDark(x, y);
      const bottomDark = isDark(x, y + 1);

      row += topDark ? (bottomDark ? "█" : "▀") : bottomDark ? "▄" : " ";
    }

    rows.push(row);
  }

  return rows.join("\n");
};

const formatHeadlessServeOutput = (accessInfo: HeadlessServeAccessInfo): string =>
  [
    "T3 Code server is ready.",
    `Connection string: ${accessInfo.connectionString}`,
    `Token: ${accessInfo.token}`,
    `Pairing URL: ${accessInfo.pairingUrl}`,
    `App link: ${buildPairingAppLink(accessInfo.pairingUrl)}`,
    ...(isLoopbackHost(new URL(accessInfo.connectionString).hostname)
      ? []
      : [
          "",
          "Warning: this address uses plain HTTP. Anyone on the same network can read the",
          "token and control this machine. Use it over a VPN or tailnet you trust.",
        ]),
    "",
    renderTerminalQrCode(accessInfo.pairingUrl),
    "",
  ].join("\n");

const resolveServeConnectionString = Effect.gen(function* () {
  const serverConfig = yield* ServerConfig.ServerConfig;
  const httpServer = yield* HttpServer.HttpServer;
  return resolveHeadlessConnectionString(
    serverConfig.host,
    resolveListeningPort(httpServer.address, serverConfig.port),
    {
      privateNetworkOnly: serverConfig.privateNetworkOnly,
      ...(yield* readHostNetworkFacts()),
    },
  );
});

const issueHeadlessServeAccessInfo = Effect.fn("issueHeadlessServeAccessInfo")(function* () {
  const serverAuth = yield* EnvironmentAuth.EnvironmentAuth;
  const connectionString = yield* resolveServeConnectionString;
  const issued = yield* serverAuth.issueStartupPairingCredential();

  return {
    connectionString,
    token: issued.credential,
    pairingUrl: buildPairingUrl(connectionString, issued.credential),
  } satisfies HeadlessServeAccessInfo;
});

/**
 * What `t3 serve` prints once it is ready. A terminal gets pairing details. The background
 * service's output is its log file, so it gets the address and the command that pairs a device.
 */
export const headlessServeOutput = Effect.fn("headlessServeOutput")(function* (options: {
  readonly serviceManaged: boolean;
}) {
  if (!options.serviceManaged) {
    return formatHeadlessServeOutput(yield* issueHeadlessServeAccessInfo());
  }
  return [
    "T3 Code server is ready.",
    `Connection string: ${yield* resolveServeConnectionString}`,
    "Run `t3 pair` on this machine to connect a device.",
    "",
  ].join("\n");
});
