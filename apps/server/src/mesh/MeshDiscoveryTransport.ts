import {
  MESH_DISCOVERY_MULTICAST_GROUP,
  MESH_DISCOVERY_PORT,
} from "@t3tools/shared/mesh/discovery";
import * as Context from "effect/Context";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as PubSub from "effect/PubSub";
import * as Queue from "effect/Queue";
import * as Ref from "effect/Ref";
import * as Result from "effect/Result";
import * as Schedule from "effect/Schedule";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as NodeDgram from "node:dgram";
import * as NodeOS from "node:os";

import * as HostProcess from "@t3tools/shared/HostProcess";

import { isVirtualInterface } from "../startupAccess.ts";

/**
 * Datagrams between machines on the networks this one is on. Nothing received is trusted: the
 * discovery service verifies every statement and grants nothing on one.
 */
export class MeshDiscoveryTransport extends Context.Service<
  MeshDiscoveryTransport,
  {
    /** Sends one datagram on every network this machine is on. */
    readonly broadcast: (bytes: Uint8Array) => Effect.Effect<void>;
    /** Every datagram received, this machine's own included. */
    readonly received: Stream.Stream<Uint8Array>;
    /** Emits when the networks this machine is on change, so it can announce at once. */
    readonly networkChanged: Stream.Stream<void>;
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

// Node has no interface change event, so the interfaces are compared on this interval.
const INTERFACE_POLL_INTERVAL = Duration.seconds(10);
// A burst beyond this is dropped oldest first; each datagram is verified, which costs CPU.
const RECEIVE_BUFFER = 256;

/** This machine's IPv4 addresses on real networks: no loopback, container or VPN-app bridge. */
const multicastAddresses = (platform: NodeJS.Platform) =>
  Object.entries(NodeOS.networkInterfaces())
    .flatMap(([name, entries = []]) =>
      isVirtualInterface(name, platform)
        ? []
        : entries.filter((entry) => !entry.internal && entry.family === "IPv4"),
    )
    .map((entry) => entry.address)
    .toSorted();

const bindReceiver = (onMessage: (bytes: Uint8Array) => void) =>
  Effect.callback<NodeDgram.Socket, MeshDiscoveryBindError>((resume) => {
    // Shared, so two environments on one machine both hear the group.
    const socket = NodeDgram.createSocket({ type: "udp4", reuseAddr: true });
    const failed = (cause: Error) =>
      resume(Effect.fail(new MeshDiscoveryBindError({ port: MESH_DISCOVERY_PORT, cause })));
    socket.once("error", failed);
    socket.on("message", (message) => onMessage(Uint8Array.from(message)));
    socket.bind(MESH_DISCOVERY_PORT, () => {
      socket.off("error", failed);
      socket.on("error", () => undefined);
      resume(Effect.succeed(socket));
    });
    return Effect.sync(() => socket.close());
  });

/** A socket that sends to the group on one interface only, so each network hears it once. */
const openSender = (address: string) =>
  Effect.callback<NodeDgram.Socket, MeshDiscoveryBindError>((resume) => {
    const socket = NodeDgram.createSocket({ type: "udp4" });
    const failed = (cause: Error) =>
      resume(Effect.fail(new MeshDiscoveryBindError({ port: 0, cause })));
    socket.once("error", failed);
    socket.bind({ address, port: 0 }, () => {
      socket.off("error", failed);
      socket.on("error", () => undefined);
      socket.setMulticastInterface(address);
      // Announcements stay on the link they were sent on; no router forwards them.
      socket.setMulticastTTL(1);
      socket.setMulticastLoopback(true);
      resume(Effect.succeed(socket));
    });
    return Effect.sync(() => socket.close());
  });

const closeQuietly = (socket: NodeDgram.Socket) =>
  Effect.sync(() => {
    try {
      socket.close();
    } catch {
      // Already closed: the interface went away under it.
    }
  });

/** The UDP multicast transport on the discovery group, joined on every interface as it changes. */
export const layerUdp = Layer.effect(
  MeshDiscoveryTransport,
  Effect.gen(function* () {
    const platform = yield* HostProcess.Platform;
    const inbox = yield* Queue.sliding<Uint8Array>(RECEIVE_BUFFER);
    const changes = yield* PubSub.unbounded<void>();
    const bound = yield* Effect.acquireRelease(
      bindReceiver((bytes) => Queue.offerUnsafe(inbox, bytes)),
      closeQuietly,
    ).pipe(Effect.result);
    // Discovery is how machines find each other, not how this one serves: a port it cannot
    // bind leaves it unannounced, and says so, rather than stopping the server.
    if (Result.isFailure(bound)) {
      yield* Effect.logError("Mesh discovery is off on this machine", bound.failure);
      return MeshDiscoveryTransport.of({
        broadcast: Effect.fn("MeshDiscoveryTransport.broadcast")(function* () {
          yield* Effect.logDebug("Mesh discovery is off; nothing was sent");
        }),
        received: Stream.empty,
        networkChanged: Stream.empty,
      });
    }
    const receiver = bound.success;
    const senders = yield* Ref.make(new Map<string, NodeDgram.Socket>());

    const sync = Effect.gen(function* () {
      const addresses = multicastAddresses(platform);
      const current = yield* Ref.get(senders);
      if (addresses.length === current.size && addresses.every((a) => current.has(a))) return;
      const next = new Map<string, NodeDgram.Socket>();
      for (const [address, socket] of current) {
        if (addresses.includes(address)) {
          next.set(address, socket);
          continue;
        }
        yield* Effect.sync(() => {
          try {
            receiver.dropMembership(MESH_DISCOVERY_MULTICAST_GROUP, address);
          } catch {
            // The interface is already gone, and its membership with it.
          }
        });
        yield* closeQuietly(socket);
      }
      for (const address of addresses.filter((candidate) => !current.has(candidate))) {
        const joined = yield* Effect.try({
          try: () => receiver.addMembership(MESH_DISCOVERY_MULTICAST_GROUP, address),
          catch: (cause) => new MeshDiscoveryBindError({ port: MESH_DISCOVERY_PORT, cause }),
        }).pipe(Effect.result);
        const sender = yield* openSender(address).pipe(Effect.option);
        if (Result.isFailure(joined) || Option.isNone(sender)) {
          yield* Effect.logWarning("Mesh discovery could not use an interface", { address });
          if (Option.isSome(sender)) yield* closeQuietly(sender.value);
          continue;
        }
        next.set(address, sender.value);
      }
      yield* Ref.set(senders, next);
      yield* PubSub.publish(changes, undefined);
    });

    yield* sync;
    yield* sync.pipe(Effect.repeat(Schedule.spaced(INTERFACE_POLL_INTERVAL)), Effect.forkScoped);
    yield* Effect.addFinalizer(() =>
      Ref.get(senders).pipe(Effect.flatMap((open) => Effect.forEach(open.values(), closeQuietly))),
    );

    const sendOn = (socket: NodeDgram.Socket, bytes: Uint8Array) =>
      Effect.callback<void>((resume) => {
        socket.send(bytes, MESH_DISCOVERY_PORT, MESH_DISCOVERY_MULTICAST_GROUP, (error) => {
          if (error !== null) {
            resume(Effect.logDebug("Mesh discovery send failed", { cause: error.message }));
          } else {
            resume(Effect.void);
          }
        });
      });

    return MeshDiscoveryTransport.of({
      broadcast: Effect.fn("MeshDiscoveryTransport.broadcast")(function* (bytes) {
        const open = yield* Ref.get(senders);
        yield* Effect.forEach(open.values(), (socket) => sendOn(socket, bytes), {
          concurrency: "unbounded",
          discard: true,
        });
      }),
      received: Stream.fromQueue(inbox),
      networkChanged: Stream.fromPubSub(changes),
    });
  }),
);

/**
 * A network in memory for tests: every transport built from one bus hears every datagram any of
 * them sends, its own included, as multicast loopback does.
 */
export const makeMemoryBus = Effect.gen(function* () {
  const datagrams = yield* PubSub.unbounded<Uint8Array>();
  const changes = yield* PubSub.unbounded<void>();
  const layer = Layer.effect(
    MeshDiscoveryTransport,
    Effect.gen(function* () {
      const subscription = yield* PubSub.subscribe(datagrams);
      return MeshDiscoveryTransport.of({
        broadcast: Effect.fn("MeshDiscoveryTransport.broadcast")(function* (bytes) {
          yield* PubSub.publish(datagrams, bytes);
        }),
        received: Stream.fromSubscription(subscription),
        networkChanged: Stream.fromPubSub(changes),
      });
    }),
  );
  return {
    layer,
    /** Puts a datagram on the network, as another machine would. */
    send: (bytes: Uint8Array) => PubSub.publish(datagrams, bytes).pipe(Effect.asVoid),
    /** Tells every transport its networks changed. */
    changeNetwork: PubSub.publish(changes, undefined).pipe(Effect.asVoid),
  };
});
