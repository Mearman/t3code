import {
  MESH_DISCOVERY_MULTICAST_GROUP,
  MESH_DISCOVERY_MULTICAST_GROUP_IPV6,
  MESH_DISCOVERY_PORT,
} from "@t3tools/shared/mesh/discovery";
import * as Context from "effect/Context";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Queue from "effect/Queue";
import * as Ref from "effect/Ref";
import * as Result from "effect/Result";
import * as Schedule from "effect/Schedule";
import * as Schema from "effect/Schema";
import type * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";
import * as NodeDgram from "node:dgram";
import * as NodeNet from "node:net";
import * as NodeOS from "node:os";

import * as HostProcess from "@t3tools/shared/HostProcess";

import { isPrivateNetworkAddress, isVirtualInterface } from "../startupAccess.ts";

/** An address and the netmask that defines the network it is on. */
export interface MeshNetwork {
  readonly address: string;
  readonly netmask: string;
}

/** One interface a datagram goes out on: an IPv4 address, or an IPv6 link-local address. */
export interface MeshInterface extends MeshNetwork {
  /** IPv6: the interface name that scopes its link-local addresses (the zone). */
  readonly zone?: string;
  /** IPv6: the interface index, which is the zone on Windows. */
  readonly scopeId?: number;
  /**
   * Every network the interface is on, when that is more than `address` and `netmask`: an IPv6
   * interface has one link-local address and any number of unique-local and global ones.
   */
  readonly networks?: ReadonlyArray<MeshNetwork>;
}

export interface MeshDiscoveryHandlers {
  /** A datagram that passed the source filter, with the address it came from. */
  readonly onDatagram: (bytes: Uint8Array, source: string) => Effect.Effect<void>;
  /** The interfaces the transport sends on changed. */
  readonly onNetworkChange: Effect.Effect<void>;
}

export interface MeshDiscoverySession {
  /**
   * Sends on every interface the datagram `build` makes for it, so each network hears only what
   * belongs on it. An interface it returns undefined for gets nothing.
   */
  readonly broadcast: (
    build: (via: MeshInterface) => Uint8Array | undefined,
  ) => Effect.Effect<void>;
}

/**
 * Datagrams between machines on the networks this one is on, bound only while a session's scope is
 * open. Nothing received is trusted: the discovery service verifies every statement and grants
 * nothing on one.
 */
export class MeshDiscoveryTransport extends Context.Service<
  MeshDiscoveryTransport,
  {
    readonly open: (
      handlers: MeshDiscoveryHandlers,
    ) => Effect.Effect<MeshDiscoverySession, MeshDiscoveryBindError, Scope.Scope>;
  }
>()("t3/mesh/MeshDiscoveryTransport") {}

export class MeshDiscoveryBindError extends Schema.TaggedError<MeshDiscoveryBindError>()(
  "MeshDiscoveryBindError",
  { port: Schema.Number, cause: Schema.Defect() },
) {
  override get message(): string {
    return `Could not listen for other environments on UDP port ${this.port}.`;
  }
}

// Announcements stay on the link they were sent on; no router forwards them.
export const MESH_DISCOVERY_MULTICAST_TTL = 1;
// A burst beyond this is dropped oldest first; each datagram is verified, which costs CPU.
const RECEIVE_BUFFER = 256;

const ipv4Number = (address: string) =>
  address.split(".").reduce((value, octet) => value * 256 + Number(octet), 0);

/** An IPv6 address as a 128-bit number, or undefined when it is not one (a zone is ignored). */
const ipv6Number = (address: string): bigint | undefined => {
  const bare = address.split("%")[0] ?? "";
  if (!NodeNet.isIPv6(bare) || bare.includes(".")) return undefined;
  const [head = "", tail] = bare.split("::");
  const groups = (text: string) => (text === "" ? [] : text.split(":"));
  const front = groups(head);
  const back = tail === undefined ? [] : groups(tail);
  const zeros = Array.from({ length: 8 - front.length - back.length }, () => "0");
  return [...front, ...zeros, ...back].reduce(
    (value, group) => value * 65536n + BigInt(`0x${group}`),
    0n,
  );
};

/** Whether two addresses of one family share the network that `netmask` defines. */
export const onSameSubnet = (a: string, b: string, netmask: string) => {
  if (NodeNet.isIPv6(a) || NodeNet.isIPv6(b)) {
    const [first, second, mask] = [ipv6Number(a), ipv6Number(b), ipv6Number(netmask)];
    if (first === undefined || second === undefined || mask === undefined) return false;
    return (first & mask) === (second & mask);
  }
  if (!NodeNet.isIPv4(a) || !NodeNet.isIPv4(b) || !NodeNet.isIPv4(netmask)) return false;
  const mask = ipv4Number(netmask);
  // Unsigned 32-bit arithmetic: bitwise operators would make high addresses negative.
  const network = (value: number) => value - (value % (2 ** 32 - mask));
  return network(ipv4Number(a)) === network(ipv4Number(b));
};

/** The top 16 bits of an IPv6 address, which say whether it is link-local or unique-local. */
const ipv6Prefix = (address: string) => {
  const value = ipv6Number(address);
  return value === undefined ? undefined : Number(value >> 112n);
};

/** An IPv6 address in fe80::/10. */
export const isIpv6LinkLocal = (address: string) => {
  const prefix = ipv6Prefix(address);
  return prefix !== undefined && (prefix & 0xffc0) === 0xfe80;
};

const isIpv6UniqueLocal = (address: string) => {
  const prefix = ipv6Prefix(address);
  return prefix !== undefined && (prefix & 0xfe00) === 0xfc00;
};

const isLinkLocal = (address: string) => address.startsWith("169.254.");

/** Whether a received zone names the interface: by name, or by index as on Windows. */
const inZone = (candidate: MeshInterface, zone: string) =>
  candidate.zone === zone || (candidate.scopeId !== undefined && `${candidate.scopeId}` === zone);

/**
 * Whether a datagram from `source` may be read: from a private, link-local or loopback address on
 * the subnet of one of this machine's interfaces. Anything else, such as a unicast datagram to a
 * public interface of a cloud host, is dropped unread. An IPv6 source must be link-local or
 * unique-local, on a prefix of this machine's, and a link-local one must also arrive in the zone
 * of an interface that holds that prefix, since fe80::/64 is the same on every link.
 */
export const acceptsDiscoverySource = (source: string, interfaces: ReadonlyArray<MeshInterface>) => {
  const [address = "", zone] = source.split("%");
  if (NodeNet.isIPv6(address)) {
    const linkLocal = isIpv6LinkLocal(address);
    if (!linkLocal && !isIpv6UniqueLocal(address)) return false;
    if (linkLocal && zone === undefined) return false;
    return interfaces.some(
      (candidate) =>
        NodeNet.isIPv6(candidate.address) &&
        (!linkLocal || (zone !== undefined && inZone(candidate, zone))) &&
        onSameSubnet(address, candidate.address, candidate.netmask),
    );
  }
  return (
    (isPrivateNetworkAddress(source) || isLinkLocal(source)) &&
    interfaces.some((candidate) => onSameSubnet(source, candidate.address, candidate.netmask))
  );
};

type NetworkInterfacesMap = ReturnType<typeof NodeOS.networkInterfaces>;

/** This machine's addresses on real networks, with no container or VPN-app bridge. */
const realInterfaces = (
  interfaces: NetworkInterfacesMap,
  platform: NodeJS.Platform,
): ReadonlyArray<MeshInterface & { readonly internal: boolean }> =>
  Object.entries(interfaces).flatMap(([name, entries = []]) =>
    isVirtualInterface(name, platform)
      ? []
      : entries.map((entry) =>
          entry.family === "IPv6"
            ? {
                address: entry.address,
                netmask: entry.netmask,
                zone: name,
                scopeId: entry.scopeid,
                internal: entry.internal,
              }
            : { address: entry.address, netmask: entry.netmask, internal: entry.internal },
        ),
  );

type Family = "udp4" | "udp6";

interface Target {
  readonly key: string;
  readonly family: Family;
  readonly via: MeshInterface;
}

const scoped = (via: MeshInterface) =>
  via.zone === undefined ? via.address : `${via.address}%${via.zone}`;

/**
 * What to join and send on: every IPv4 address, one each, and one IPv6 sender per interface at
 * its link-local address, since a group is joined once per interface and several senders on one
 * link would each replace the last announcement heard. The IPv6 sender carries the interface's
 * other networks, so the addresses announced on it are those of any prefix the interface holds.
 */
const targetsOf = (entries: ReadonlyArray<MeshInterface & { readonly internal: boolean }>) => {
  const external = entries.filter((entry) => !entry.internal);
  const ipv4 = external
    .filter((entry) => !NodeNet.isIPv6(entry.address))
    .map(({ address, netmask }): Target => ({
      key: `${address}/${netmask}`,
      family: "udp4",
      via: { address, netmask },
    }));
  const ipv6 = external.filter((entry) => NodeNet.isIPv6(entry.address));
  const zones = [...new Set(ipv6.flatMap((entry) => (entry.zone === undefined ? [] : [entry.zone])))];
  return [
    ...ipv4,
    ...zones.flatMap((zone): ReadonlyArray<Target> => {
      const onLink = ipv6.filter((entry) => entry.zone === zone);
      const sender = onLink.find((entry) => isIpv6LinkLocal(entry.address));
      if (sender === undefined) return [];
      const networks = onLink
        .filter((entry) => !isIpv6LinkLocal(entry.address))
        .map(({ address, netmask }) => ({ address, netmask }));
      const key = `${zone}/${sender.address}/${networks
        .map((network) => `${network.address}/${network.netmask}`)
        .toSorted()
        .join()}`;
      return [
        {
          key,
          family: "udp6",
          via: {
            address: sender.address,
            netmask: sender.netmask,
            zone,
            scopeId: sender.scopeId,
            networks,
          },
        },
      ];
    }),
  ];
};

/** The part of a datagram socket the transport uses, so a test can stand in for the network. */
export interface DatagramSocket {
  bind(port: number, callback: () => void): unknown;
  bind(options: { readonly address: string; readonly port: number }, callback: () => void): unknown;
  on(event: "message", listener: (message: Buffer, rinfo: NodeDgram.RemoteInfo) => void): unknown;
  on(event: "error", listener: (error: Error) => void): unknown;
  once(event: "error", listener: (error: Error) => void): unknown;
  off(event: "error", listener: (error: Error) => void): unknown;
  close(): unknown;
  addMembership(group: string, interfaceAddress: string): unknown;
  dropMembership(group: string, interfaceAddress: string): unknown;
  setMulticastInterface(interfaceAddress: string): unknown;
  setMulticastTTL(ttl: number): unknown;
  setMulticastLoopback(flag: boolean): unknown;
  send(
    message: Uint8Array,
    port: number,
    address: string,
    callback: (error: Error | null) => void,
  ): unknown;
}

export interface UdpOptions {
  readonly port?: number;
  readonly group?: string;
  readonly groupIpv6?: string;
  /** Node has no interface change event, so the interfaces are compared on this interval. */
  readonly pollInterval?: Duration.Input;
  readonly networkInterfaces?: () => NetworkInterfacesMap;
  readonly createSocket?: (options: NodeDgram.SocketOptions) => DatagramSocket;
  /** Datagrams held while the handler is busy; the oldest is dropped past it. */
  readonly receiveBuffer?: number;
}

const closeQuietly = (socket: DatagramSocket) =>
  Effect.sync(() => {
    try {
      socket.close();
    } catch {
      // Already closed: the interface went away under it.
    }
  });

// A host without IPv6 fails the bind with one of these; any other failure, such as the port held
// by another program, leaves discovery off as it does for IPv4.
const IPV6_UNAVAILABLE = new Set(["EAFNOSUPPORT", "EPROTONOSUPPORT", "EADDRNOTAVAIL"]);

const errorCode = (cause: unknown) =>
  typeof cause === "object" && cause !== null && "code" in cause ? cause.code : undefined;

/** The UDP multicast transport on the discovery groups, joined on every interface as it changes. */
export const layerUdp = (options: UdpOptions = {}) =>
  Layer.effect(
    MeshDiscoveryTransport,
    Effect.gen(function* () {
      const platform = yield* HostProcess.Platform;
      const port = options.port ?? MESH_DISCOVERY_PORT;
      const groups: Record<Family, string> = {
        udp4: options.group ?? MESH_DISCOVERY_MULTICAST_GROUP,
        udp6: options.groupIpv6 ?? MESH_DISCOVERY_MULTICAST_GROUP_IPV6,
      };
      const pollInterval = options.pollInterval ?? Duration.seconds(10);
      const readInterfaces = options.networkInterfaces ?? NodeOS.networkInterfaces;
      const createSocket = options.createSocket ?? NodeDgram.createSocket;

      const bindReceiver = (family: Family, onMessage: (bytes: Uint8Array, source: string) => void) =>
        Effect.callback<DatagramSocket, MeshDiscoveryBindError>((resume) => {
          // Shared, so two environments on one machine both hear the group. An IPv6 socket takes
          // no IPv4 traffic, so the two families keep their own sockets and filters.
          const socket = createSocket({ type: family, reuseAddr: true, ipv6Only: family === "udp6" });
          const failed = (cause: Error) =>
            resume(Effect.fail(new MeshDiscoveryBindError({ port, cause })));
          socket.once("error", failed);
          socket.on("message", (message, rinfo) =>
            onMessage(Uint8Array.from(message), rinfo.address),
          );
          socket.bind(port, () => {
            socket.off("error", failed);
            socket.on("error", () => undefined);
            resume(Effect.succeed(socket));
          });
        });

      /** A socket that sends to the group on one interface only, so each network hears it once. */
      const openSender = (family: Family, via: MeshInterface) =>
        Effect.callback<DatagramSocket, MeshDiscoveryBindError>((resume) => {
          const socket = createSocket({ type: family, ipv6Only: family === "udp6" });
          const failed = (cause: Error) =>
            resume(Effect.fail(new MeshDiscoveryBindError({ port: 0, cause })));
          socket.once("error", failed);
          socket.bind({ address: scoped(via), port: 0 }, () => {
            socket.off("error", failed);
            socket.on("error", () => undefined);
            socket.setMulticastInterface(scoped(via));
            socket.setMulticastTTL(MESH_DISCOVERY_MULTICAST_TTL);
            socket.setMulticastLoopback(true);
            resume(Effect.succeed(socket));
          });
        });

      const open = Effect.fn("MeshDiscoveryTransport.open")(function* (
        handlers: MeshDiscoveryHandlers,
      ) {
        const inbox = yield* Queue.sliding<{ bytes: Uint8Array; source: string }>(
          options.receiveBuffer ?? RECEIVE_BUFFER,
        );
        // Every interface address, internal ones included. Read in the socket callback, so a
        // datagram from elsewhere is dropped before it can take a slot in the inbox.
        let known: ReadonlyArray<MeshInterface> = [];
        const accept = (bytes: Uint8Array, source: string) => {
          if (acceptsDiscoverySource(source, known)) Queue.offerUnsafe(inbox, { bytes, source });
        };
        const receivers: Partial<Record<Family, DatagramSocket>> = {
          udp4: yield* Effect.acquireRelease(bindReceiver("udp4", accept), closeQuietly),
        };
        const ipv6 = yield* Effect.acquireRelease(
          bindReceiver("udp6", accept).pipe(
            Effect.map(Option.some),
            Effect.catch((error) =>
              IPV6_UNAVAILABLE.has(`${errorCode(error.cause)}`)
                ? Effect.logInfo("Mesh discovery found no IPv6 on this host").pipe(
                    Effect.as(Option.none<DatagramSocket>()),
                  )
                : Effect.fail(error),
            ),
          ),
          (socket) => (Option.isSome(socket) ? closeQuietly(socket.value) : Effect.void),
        );
        if (Option.isSome(ipv6)) receivers.udp6 = ipv6.value;
        // Keyed on the target, so a changed netmask or prefix replaces the sender and its subnet.
        const senders = yield* Ref.make(
          new Map<string, { readonly socket: DatagramSocket; readonly target: Target }>(),
        );
        // What the last sync was asked to join, failures included, so a failed join is retried
        // when the interfaces change and not on every poll.
        const attempted = yield* Ref.make("");

        const sync = Effect.gen(function* () {
          const all = realInterfaces(readInterfaces(), platform);
          known = all;
          const wanted = targetsOf(all).filter((target) => receivers[target.family] !== undefined);
          const signature = wanted
            .map((target) => target.key)
            .toSorted()
            .join();
          if (signature === (yield* Ref.getAndSet(attempted, signature))) return;
          const current = yield* Ref.get(senders);
          const wantedKeys = new Set(wanted.map((target) => target.key));
          const next = new Map<string, { socket: DatagramSocket; target: Target }>();
          for (const [key, sender] of current) {
            if (wantedKeys.has(key)) {
              next.set(key, sender);
              continue;
            }
            const { family, via } = sender.target;
            yield* Effect.sync(() => {
              try {
                receivers[family]?.dropMembership(groups[family], scoped(via));
              } catch {
                // The interface is already gone, and its membership with it.
              }
            });
            yield* closeQuietly(sender.socket);
          }
          for (const target of wanted.filter((candidate) => !current.has(candidate.key))) {
            const joined = yield* Effect.try({
              try: () => receivers[target.family]?.addMembership(groups[target.family], scoped(target.via)),
              catch: (cause) => new MeshDiscoveryBindError({ port, cause }),
            }).pipe(Effect.result);
            const sender = yield* openSender(target.family, target.via).pipe(Effect.option);
            if (Result.isFailure(joined) || Option.isNone(sender)) {
              yield* Effect.logWarning("Mesh discovery could not use an interface", {
                address: scoped(target.via),
              });
              if (Option.isSome(sender)) yield* closeQuietly(sender.value);
              continue;
            }
            next.set(target.key, { socket: sender.value, target });
          }
          yield* Ref.set(senders, next);
          const changed =
            next.size !== current.size || [...next.keys()].some((key) => !current.has(key));
          if (changed) yield* handlers.onNetworkChange;
        });

        yield* sync;
        yield* sync.pipe(Effect.repeat(Schedule.spaced(pollInterval)), Effect.forkScoped);
        yield* Effect.addFinalizer(() =>
          Ref.get(senders).pipe(
            Effect.flatMap((open) =>
              Effect.forEach(open.values(), (sender) => closeQuietly(sender.socket)),
            ),
          ),
        );
        yield* Stream.fromQueue(inbox).pipe(
          Stream.runForEach(({ bytes, source }) => handlers.onDatagram(bytes, source)),
          Effect.forkScoped,
        );

        const sendOn = (socket: DatagramSocket, family: Family, bytes: Uint8Array) =>
          Effect.callback<void>((resume) => {
            socket.send(bytes, port, groups[family], (error) => {
              resume(
                error === null
                  ? Effect.void
                  : Effect.logDebug("Mesh discovery send failed", { cause: error.message }),
              );
            });
          });

        return {
          broadcast: Effect.fn("MeshDiscoveryTransport.broadcast")(function* (build) {
            const open = yield* Ref.get(senders);
            yield* Effect.forEach(
              open.values(),
              ({ socket, target }) => {
                const bytes = build(target.via);
                return bytes === undefined ? Effect.void : sendOn(socket, target.family, bytes);
              },
              { concurrency: "unbounded", discard: true },
            );
          }),
        } satisfies MeshDiscoverySession;
      });

      return MeshDiscoveryTransport.of({ open });
    }),
  );
