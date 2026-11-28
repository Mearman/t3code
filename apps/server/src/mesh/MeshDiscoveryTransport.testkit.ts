import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Ref from "effect/Ref";
import * as SubscriptionRef from "effect/SubscriptionRef";
import * as Stream from "effect/Stream";

import {
  MeshDiscoveryBindError,
  type MeshDiscoveryHandlers,
  type MeshInterface,
  MeshDiscoveryTransport,
} from "./MeshDiscoveryTransport.ts";

export const LAN: MeshInterface = { address: "192.168.1.10", netmask: "255.255.255.0" };

/** An IPv6 interface as the transport reports it: its link-local sender and its other prefix. */
export const LINK6: MeshInterface = {
  address: "fe80::10",
  netmask: "ffff:ffff:ffff:ffff::",
  zone: "en0",
  networks: [{ address: "fd00:1::10", netmask: "ffff:ffff:ffff:ffff::" }],
};

/** What one open session sent, as every listener on the bus heard it. */
export interface HeardDatagram {
  readonly bytes: Uint8Array;
  readonly source: string;
}

/**
 * A network in memory. Delivery is synchronous: `send`, `changeNetwork` and every broadcast
 * return once each open session has handled the datagram, so a test needs no waiting.
 */
export const makeMemoryBus = Effect.gen(function* () {
  const sessions = yield* Ref.make<ReadonlyArray<{ handlers: MeshDiscoveryHandlers }>>([]);
  const heard = yield* SubscriptionRef.make<ReadonlyArray<HeardDatagram>>([]);
  const openCount = yield* SubscriptionRef.make(0);
  const failNextOpens = yield* Ref.make(0);

  const deliver = (bytes: Uint8Array, source: string) =>
    SubscriptionRef.update(heard, (all) => [...all, { bytes, source }]).pipe(
      Effect.andThen(Ref.get(sessions)),
      Effect.flatMap((open) =>
        Effect.forEach(open, (session) => session.handlers.onDatagram(bytes, source), {
          discard: true,
        }),
      ),
    );

  const layer = (via: ReadonlyArray<MeshInterface> = [LAN]) =>
    Layer.succeed(
      MeshDiscoveryTransport,
      MeshDiscoveryTransport.of({
        open: Effect.fn("MemoryBus.open")(function* (handlers: MeshDiscoveryHandlers) {
          if ((yield* Ref.getAndUpdate(failNextOpens, (count) => Math.max(0, count - 1))) > 0) {
            return yield* new MeshDiscoveryBindError({ port: 0, cause: "port taken" });
          }
          const session = { handlers };
          yield* Effect.acquireRelease(
            Ref.update(sessions, (open) => [...open, session]).pipe(
              Effect.andThen(SubscriptionRef.update(openCount, (count) => count + 1)),
            ),
            () =>
              Ref.update(sessions, (open) => open.filter((other) => other !== session)).pipe(
                Effect.andThen(SubscriptionRef.update(openCount, (count) => count - 1)),
              ),
          );
          return {
            broadcast: Effect.fn("MemoryBus.broadcast")(function* (build) {
              for (const interfaceVia of via) {
                const bytes = build(interfaceVia);
                if (bytes !== undefined) yield* deliver(bytes, interfaceVia.address);
              }
            }),
          };
        }),
      }),
    );

  return {
    layer,
    /** Puts a datagram on the network from `source`, as another machine would. */
    send: (bytes: Uint8Array, source = "192.168.1.99") => deliver(bytes, source),
    /** Tells every open session its networks changed. */
    changeNetwork: Ref.get(sessions).pipe(
      Effect.flatMap((open) =>
        Effect.forEach(open, (session) => session.handlers.onNetworkChange, { discard: true }),
      ),
    ),
    /** Everything put on the network so far, in order. */
    heard: SubscriptionRef.get(heard),
    /** Waits until what was put on the network satisfies `done`. */
    awaitHeard: (done: (all: ReadonlyArray<HeardDatagram>) => boolean) =>
      SubscriptionRef.changes(heard).pipe(Stream.filter(done), Stream.take(1), Stream.runDrain),
    /** How many sessions are open now. */
    openCount: SubscriptionRef.get(openCount),
    /** Waits until exactly `count` sessions are open. */
    awaitOpen: (count: number) =>
      SubscriptionRef.changes(openCount).pipe(
        Stream.filter((open) => open === count),
        Stream.take(1),
        Stream.runDrain,
      ),
    /** The next `count` opens fail, as when another program holds the port. */
    failNextOpens: (count: number) => Ref.set(failNextOpens, count),
  };
});
