import {
  MESH_DISCOVERY_MULTICAST_GROUP,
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

/** One IPv4 interface a datagram goes out on. */
export interface MeshInterface {
  readonly address: string;
  readonly netmask: string;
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

/** Whether two IPv4 addresses share the network that `netmask` defines. */
export const onSameSubnet = (a: string, b: string, netmask: string) => {
  if (!NodeNet.isIPv4(a) || !NodeNet.isIPv4(b) || !NodeNet.isIPv4(netmask)) return false;
  const mask = ipv4Number(netmask);
  // Unsigned 32-bit arithmetic: bitwise operators would make high addresses negative.
  const network = (value: number) => value - (value % (2 ** 32 - mask));
  return network(ipv4Number(a)) === network(ipv4Number(b));
};

const isLinkLocal = (address: string) => address.startsWith("169.254.");

/**
 * Whether a datagram from `source` may be read: from a private, link-local or loopback address on
 * the subnet of one of this machine's interfaces. Anything else, such as a unicast datagram to a
 * public interface of a cloud host, is dropped unread.
 */
export const acceptsDiscoverySource = (source: string, interfaces: ReadonlyArray<MeshInterface>) =>
  (isPrivateNetworkAddress(source) || isLinkLocal(source)) &&
  interfaces.some((candidate) => onSameSubnet(source, candidate.address, candidate.netmask));

type NetworkInterfacesMap = ReturnType<typeof NodeOS.networkInterfaces>;

/** This machine's IPv4 interfaces on real networks: no container or VPN-app bridge. */
const realInterfaces = (interfaces: NetworkInterfacesMap, platform: NodeJS.Platform) =>
  Object.entries(interfaces).flatMap(([name, entries = []]) =>
    isVirtualInterface(name, platform) ? [] : entries.filter((entry) => entry.family === "IPv4"),
  );

export interface UdpOptions {
  readonly port?: number;
  readonly group?: string;
  /** Node has no interface change event, so the interfaces are compared on this interval. */
  readonly pollInterval?: Duration.Input;
  readonly networkInterfaces?: () => NetworkInterfacesMap;
  readonly createSocket?: (options: NodeDgram.SocketOptions) => NodeDgram.Socket;
  /** Datagrams held while the handler is busy; the oldest is dropped past it. */
  readonly receiveBuffer?: number;
}

const closeQuietly = (socket: NodeDgram.Socket) =>
  Effect.sync(() => {
    try {
      socket.close();
    } catch {
      // Already closed: the interface went away under it.
    }
  });

/** The UDP multicast transport on the discovery group, joined on every interface as it changes. */
export const layerUdp = (options: UdpOptions = {}) =>
  Layer.effect(
    MeshDiscoveryTransport,
    Effect.gen(function* () {
      const platform = yield* HostProcess.Platform;
      const port = options.port ?? MESH_DISCOVERY_PORT;
      const group = options.group ?? MESH_DISCOVERY_MULTICAST_GROUP;
      const pollInterval = options.pollInterval ?? Duration.seconds(10);
      const readInterfaces = options.networkInterfaces ?? NodeOS.networkInterfaces;
      const createSocket = options.createSocket ?? NodeDgram.createSocket;

      const bindReceiver = (onMessage: (bytes: Uint8Array, source: string) => void) =>
        Effect.callback<NodeDgram.Socket, MeshDiscoveryBindError>((resume) => {
          // Shared, so two environments on one machine both hear the group.
          const socket = createSocket({ type: "udp4", reuseAddr: true });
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
      const openSender = (address: string) =>
        Effect.callback<NodeDgram.Socket, MeshDiscoveryBindError>((resume) => {
          const socket = createSocket({ type: "udp4" });
          const failed = (cause: Error) =>
            resume(Effect.fail(new MeshDiscoveryBindError({ port: 0, cause })));
          socket.once("error", failed);
          socket.bind({ address, port: 0 }, () => {
            socket.off("error", failed);
            socket.on("error", () => undefined);
            socket.setMulticastInterface(address);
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
        const receiver = yield* Effect.acquireRelease(
          bindReceiver((bytes, source) => {
            if (acceptsDiscoverySource(source, known)) Queue.offerUnsafe(inbox, { bytes, source });
          }),
          closeQuietly,
        );
        // Keyed on address and netmask, so a changed netmask replaces the sender and its subnet.
        const senders = yield* Ref.make(
          new Map<string, { readonly socket: NodeDgram.Socket; readonly via: MeshInterface }>(),
        );
        // What the last sync was asked to join, failures included, so a failed join is retried
        // when the interfaces change and not on every poll.
        const attempted = yield* Ref.make("");
        const keyOf = (entry: MeshInterface) => `${entry.address}/${entry.netmask}`;

        const sync = Effect.gen(function* () {
          const all = realInterfaces(readInterfaces(), platform);
          known = all;
          const wanted = all.filter((entry) => !entry.internal);
          const signature = wanted.map(keyOf).toSorted().join();
          if (signature === (yield* Ref.getAndSet(attempted, signature))) return;
          const current = yield* Ref.get(senders);
          const wantedKeys = new Set(wanted.map(keyOf));
          const next = new Map<string, { socket: NodeDgram.Socket; via: MeshInterface }>();
          for (const [key, sender] of current) {
            if (wantedKeys.has(key)) {
              next.set(key, sender);
              continue;
            }
            yield* Effect.sync(() => {
              try {
                receiver.dropMembership(group, sender.via.address);
              } catch {
                // The interface is already gone, and its membership with it.
              }
            });
            yield* closeQuietly(sender.socket);
          }
          for (const entry of wanted.filter((candidate) => !current.has(keyOf(candidate)))) {
            const joined = yield* Effect.try({
              try: () => receiver.addMembership(group, entry.address),
              catch: (cause) => new MeshDiscoveryBindError({ port, cause }),
            }).pipe(Effect.result);
            const sender = yield* openSender(entry.address).pipe(Effect.option);
            if (Result.isFailure(joined) || Option.isNone(sender)) {
              yield* Effect.logWarning("Mesh discovery could not use an interface", {
                address: entry.address,
              });
              if (Option.isSome(sender)) yield* closeQuietly(sender.value);
              continue;
            }
            next.set(keyOf(entry), {
              socket: sender.value,
              via: { address: entry.address, netmask: entry.netmask },
            });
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

        const sendOn = (socket: NodeDgram.Socket, bytes: Uint8Array) =>
          Effect.callback<void>((resume) => {
            socket.send(bytes, port, group, (error) => {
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
              ({ socket, via }) => {
                const bytes = build(via);
                return bytes === undefined ? Effect.void : sendOn(socket, bytes);
              },
              { concurrency: "unbounded", discard: true },
            );
          }),
        } satisfies MeshDiscoverySession;
      });

      return MeshDiscoveryTransport.of({ open });
    }),
  );
