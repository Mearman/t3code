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
  isWildcardHost,
} from "@t3tools/shared/hostClassification";
import * as HostProcess from "@t3tools/shared/HostProcess";
import { QrCode } from "@t3tools/shared/qrCode";
import { buildPairingAppLink } from "@t3tools/shared/remote";
import * as Clock from "effect/Clock";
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

// IFA_F_TEMPORARY, IFA_F_DADFAILED, IFA_F_DEPRECATED and IFA_F_TENTATIVE: addresses that rotate
// daily, linger for days after rotating, or cannot yet be used.
const UNSTABLE_IPV6_FLAGS = 0x01 | 0x08 | 0x20 | 0x40;

/**
 * The IPv6 addresses the kernel flags as temporary, deprecated or tentative, in canonical form,
 * from `/proc/net/if_inet6` (address, index, prefix length, scope, flags, name per line). Only
 * Linux says so: Node's interface data does not, so elsewhere a held temporary address can be
 * listed until the interface drops it.
 */
export const readUnstableIpv6 = Effect.fn("startupAccess.readUnstableIpv6")(function* (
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

const isStableUniqueLocal = (address: string, unstable: ReadonlySet<string>): boolean => {
  const canonical = canonicalIpv6(address);
  return isUniqueLocalIpv6(address) && (canonical === null || !unstable.has(canonical));
};

/**
 * The service binds `::` only when a real, non-tunnel interface holds a stable unique-local
 * address at start, else `0.0.0.0`: a `::` listener completes TCP handshakes with any routable
 * IPv6 peer before the gate closes them. A unique-local address that arrives later needs a restart.
 */
export const defaultPrivateNetworkHost = (
  interfaces: NetworkInterfacesMap,
  platform: NodeJS.Platform,
  unstable: ReadonlySet<string> = new Set(),
): string =>
  realInterfaceGroups(interfaces, platform).some(
    ({ entries, tunnel }) =>
      !tunnel &&
      entries.some(
        (entry) =>
          entry.family === "IPv6" &&
          !entry.internal &&
          isStableUniqueLocal(entry.address, unstable),
      ),
  )
    ? "::"
    : "0.0.0.0";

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
  host !== undefined && normalizeHost(host) === "::" ? "::1" : "127.0.0.1";

/** The origin a browser on this machine uses to reach a server bound to `host`. */
export const resolveLocalOrigin = (
  host: string | undefined,
  port: number,
  privateNetworkOnly = false,
): string =>
  // The service's dual-stack `::` listener also takes 127.0.0.1, so its origin stays IPv4 and the
  // browser state saved under it survives the default host change.
  `http://${formatHostForUrl(privateNetworkOnly ? "127.0.0.1" : host && !isWildcardHost(host) ? normalizeHost(host) : loopbackAddressFor(host))}:${port}`;

const resolveHeadlessConnectionHost = (
  host: string | undefined,
  interfaces: NetworkInterfacesMap,
  privateNetworkOnly: boolean,
  platform: NodeJS.Platform,
  unstable: ReadonlySet<string>,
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
    // An IPv6-only network has no IPv4 address to give: use a stable unique-local address of a real,
    // non-tunnel interface, by the rule discovery and direct endpoints share.
    const privateIpv6 = realInterfaceGroups(interfaces, platform)
      .filter(({ tunnel }) => !tunnel)
      .flatMap(({ entries }) => entries)
      .find(
        (entry) =>
          isIpv6Family(entry.family) &&
          !entry.internal &&
          isStableUniqueLocal(entry.address, unstable),
      );
    return privateIpv6 ? normalizeHost(privateIpv6.address) : loopbackAddressFor(host);
  }

  const externalIpv6 = interfaceEntries.find(
    (entry) => !entry.internal && isIpv6Family(entry.family),
  );
  return externalIpv6 ? normalizeHost(externalIpv6.address) : loopbackAddressFor(host);
};

export const resolveHeadlessConnectionString = (
  host: string | undefined,
  port: number,
  options: {
    readonly interfaces?: NetworkInterfacesMap;
    readonly privateNetworkOnly?: boolean | undefined;
    readonly platform: NodeJS.Platform;
    /** Canonical IPv6 addresses the kernel flags as temporary or deprecated; see `readUnstableIpv6`. */
    readonly unstableIpv6?: ReadonlySet<string>;
  },
): string => {
  const connectionHost = resolveHeadlessConnectionHost(
    host,
    options.interfaces ?? NodeOS.networkInterfaces(),
    options.privateNetworkOnly === true,
    options.platform,
    options.unstableIpv6 ?? new Set(),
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
  const platform = yield* HostProcess.Platform;
  return resolveHeadlessConnectionString(
    serverConfig.host,
    resolveListeningPort(httpServer.address, serverConfig.port),
    { privateNetworkOnly: serverConfig.privateNetworkOnly, platform },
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
