// @effect-diagnostics nodeBuiltinImport:off - These tests drive real UDP sockets.
import * as NodeDgram from "node:dgram";
import * as NodeOS from "node:os";

import { describe, expect, it } from "@effect/vitest";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Queue from "effect/Queue";
import * as Ref from "effect/Ref";

import {
  acceptsDiscoverySource,
  layerUdp,
  MESH_DISCOVERY_MULTICAST_TTL,
  MeshDiscoveryTransport,
  onSameSubnet,
} from "./MeshDiscoveryTransport.ts";

type Interfaces = ReturnType<typeof NodeOS.networkInterfaces>;

const LAN = { address: "192.168.1.10", netmask: "255.255.255.0" };

describe("discovery source filter", () => {
  it("reads only private, link-local or loopback sources on one of this machine's subnets", () => {
    const interfaces = [LAN, { address: "127.0.0.1", netmask: "255.0.0.0" }];
    expect(acceptsDiscoverySource("192.168.1.77", interfaces)).toBe(true);
    expect(acceptsDiscoverySource("127.0.0.1", interfaces)).toBe(true);
    // Private, but on no network this machine is on.
    expect(acceptsDiscoverySource("10.0.0.5", interfaces)).toBe(false);
    // A public source, even on a public interface's own subnet.
    expect(
      acceptsDiscoverySource("203.0.113.9", [{ address: "203.0.113.2", netmask: "255.255.255.0" }]),
    ).toBe(false);
    expect(onSameSubnet("100.100.1.2", "100.64.0.9", "255.192.0.0")).toBe(true);
    expect(onSameSubnet("100.128.0.1", "100.64.0.9", "255.192.0.0")).toBe(false);
    expect(onSameSubnet("192.168.1.10", "192.168.1.10", "255.255.255.255")).toBe(true);
  });
});

/** A free UDP port on this machine. */
const freePort = Effect.callback<number>((resume) => {
  const socket = NodeDgram.createSocket("udp4");
  socket.bind(0, "127.0.0.1", () => {
    const { port } = socket.address();
    socket.close(() => resume(Effect.succeed(port)));
  });
});

const sendFrom = (address: string, to: string, port: number, text: string) =>
  Effect.callback<void>((resume) => {
    const socket = NodeDgram.createSocket("udp4");
    socket.bind({ address, port: 0 }, () => {
      socket.send(Buffer.from(text), port, to, () => socket.close(() => resume(Effect.void)));
    });
  });

/** This machine's first IPv4 address on a real network, as the test host has one. */
const hostInterface = () => {
  for (const [name, entries = []] of Object.entries(NodeOS.networkInterfaces())) {
    const found = entries.find((entry) => entry.family === "IPv4" && !entry.internal);
    if (found !== undefined) return { name, entry: found };
  }
  throw new Error("The test host has no IPv4 interface on a real network.");
};

const openWith = (options: Parameters<typeof layerUdp>[0]) =>
  Effect.gen(function* () {
    const received = yield* Queue.unbounded<{ text: string; source: string }>();
    const changes = yield* Ref.make(0);
    const transport = yield* MeshDiscoveryTransport.pipe(Effect.provide(layerUdp(options)));
    const session = yield* transport.open({
      onDatagram: (bytes, source) =>
        Queue.offer(received, { text: new TextDecoder().decode(bytes), source }).pipe(
          Effect.asVoid,
        ),
      onNetworkChange: Ref.update(changes, (count) => count + 1),
    });
    return { received, changes, session };
  });

describe("UDP discovery transport", () => {
  it.live("drops a datagram from a source on none of the listed interfaces", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const host = hostInterface();
        const port = yield* freePort;
        // Only the real interface is listed, so loopback is not one of this machine's networks.
        const only: Interfaces = { [host.name]: [host.entry] };
        const { received } = yield* openWith({ port, networkInterfaces: () => only });
        yield* sendFrom("127.0.0.1", "127.0.0.1", port, "from loopback");
        yield* sendFrom(host.entry.address, host.entry.address, port, "from the network");
        expect(yield* Queue.take(received)).toEqual({
          text: "from the network",
          source: host.entry.address,
        });
      }),
    ),
  );

  it.live("sends with a time-to-live of one hop, so no router forwards an announcement", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const host = hostInterface();
        const port = yield* freePort;
        const ttls: Array<number> = [];
        yield* openWith({
          port,
          networkInterfaces: () => ({ [host.name]: [host.entry] }),
          createSocket: (socketOptions) => {
            const socket = NodeDgram.createSocket(socketOptions);
            const setTtl = socket.setMulticastTTL.bind(socket);
            socket.setMulticastTTL = (ttl) => {
              ttls.push(ttl);
              return setTtl(ttl);
            };
            return socket;
          },
        });
        expect(MESH_DISCOVERY_MULTICAST_TTL).toBe(1);
        expect(ttls).toEqual([1]);
      }),
    ),
  );

  it.live("does not report a network change on every poll for an interface it cannot join", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const port = yield* freePort;
        const polled = yield* Deferred.make<void>();
        let polls = 0;
        // An address no interface here has: joining the group on it fails.
        const absent: Interfaces = {
          absent0: [
            {
              address: "10.254.254.254",
              netmask: "255.255.255.0",
              family: "IPv4",
              mac: "00:00:00:00:00:00",
              internal: false,
              cidr: "10.254.254.254/24",
            },
          ],
        };
        let senderSockets = 0;
        const { changes } = yield* openWith({
          port,
          pollInterval: "10 millis",
          createSocket: (socketOptions) => {
            if (socketOptions.reuseAddr !== true) senderSockets += 1;
            return NodeDgram.createSocket(socketOptions);
          },
          networkInterfaces: () => {
            polls += 1;
            if (polls === 4) Deferred.doneUnsafe(polled, Effect.void);
            return absent;
          },
        });
        yield* Deferred.await(polled);
        expect(yield* Ref.get(changes)).toBe(0);
        // Tried once, and again only when the interfaces change: not once per poll.
        expect(senderSockets).toBe(1);
      }),
    ),
  );

  it.live("fails to open while another program holds the port without sharing it", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const holder = NodeDgram.createSocket({ type: "udp4" });
        const port = yield* Effect.callback<number>((resume) => {
          holder.bind(0, () => resume(Effect.succeed(holder.address().port)));
        });
        yield* Effect.addFinalizer(() => Effect.sync(() => holder.close()));
        const failure = yield* openWith({ port, networkInterfaces: () => ({}) }).pipe(Effect.flip);
        expect(failure._tag).toBe("MeshDiscoveryBindError");
      }),
    ),
  );

  it.live("drops a flood from elsewhere before it can push a genuine datagram out", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const host = hostInterface();
        const port = yield* freePort;
        const holding = yield* Deferred.make<void>();
        const gate = yield* Deferred.make<void>();
        const done = yield* Deferred.make<void>();
        const received: Array<string> = [];
        const receiveBuffer = 4;
        const transport = yield* MeshDiscoveryTransport.pipe(
          Effect.provide(
            layerUdp({
              port,
              receiveBuffer,
              networkInterfaces: () => ({ [host.name]: [host.entry] }),
            }),
          ),
        );
        yield* transport.open({
          onDatagram: (bytes) =>
            Effect.gen(function* () {
              const text = new TextDecoder().decode(bytes);
              received.push(text);
              if (text === "hold") {
                yield* Deferred.succeed(holding, undefined);
                yield* Deferred.await(gate);
              }
              if (text === "last") yield* Deferred.succeed(done, undefined);
            }),
          onNetworkChange: Effect.void,
        });
        yield* sendFrom(host.entry.address, host.entry.address, port, "hold");
        // The handler is busy now, so what follows waits in the inbox of four.
        yield* Deferred.await(holding);
        yield* sendFrom(host.entry.address, host.entry.address, port, "genuine");
        // More than the inbox holds, from a source on no listed network.
        for (let index = 0; index < receiveBuffer * 10; index++) {
          yield* sendFrom("127.0.0.1", "127.0.0.1", port, "flood");
        }
        yield* sendFrom(host.entry.address, host.entry.address, port, "last");
        yield* Deferred.succeed(gate, undefined);
        yield* Deferred.await(done);
        expect(received).toEqual(["hold", "genuine", "last"]);
      }),
    ),
  );

  it.live("joins an interface that appears, and leaves and closes one that goes", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const host = hostInterface();
        const port = yield* freePort;
        const calls: Array<string> = [];
        let present = true;
        let netmask = host.entry.netmask;
        const changed = yield* Queue.unbounded<void>();
        const vias: Array<string> = [];
        const transport = yield* MeshDiscoveryTransport.pipe(
          Effect.provide(
            layerUdp({
              port,
              pollInterval: "10 millis",
              networkInterfaces: () =>
                present ? { [host.name]: [{ ...host.entry, netmask }] } : {},
              createSocket: (socketOptions) => {
                const socket = NodeDgram.createSocket(socketOptions);
                const role = socketOptions.reuseAddr === true ? "receiver" : "sender";
                const add = socket.addMembership.bind(socket);
                const drop = socket.dropMembership.bind(socket);
                const close = socket.close.bind(socket);
                socket.addMembership = (group, address) => {
                  calls.push(`join ${address}`);
                  add(group, address);
                };
                socket.dropMembership = (group, address) => {
                  calls.push(`leave ${address}`);
                  drop(group, address);
                };
                socket.close = (callback) => {
                  calls.push(`close ${role}`);
                  return close(callback);
                };
                return socket;
              },
            }),
          ),
        );
        const session = yield* transport.open({
          onDatagram: () => Effect.void,
          onNetworkChange: Queue.offer(changed, undefined).pipe(Effect.asVoid),
        });
        const via = session.broadcast((interfaceVia) => {
          vias.push(interfaceVia.netmask);
          return undefined;
        });
        yield* Queue.take(changed);
        expect(calls).toEqual([`join ${host.entry.address}`]);

        present = false;
        yield* Queue.take(changed);
        expect(calls).toEqual([
          `join ${host.entry.address}`,
          `leave ${host.entry.address}`,
          "close sender",
        ]);

        // Back with another netmask: announcements follow the new subnet.
        netmask = "255.255.255.255";
        present = true;
        yield* Queue.take(changed);
        yield* via;
        expect(vias).toEqual(["255.255.255.255"]);

        // The same address with a new netmask, never absent: the sender is replaced.
        netmask = "255.255.0.0";
        yield* Queue.take(changed);
        yield* via;
        expect(vias).toEqual(["255.255.255.255", "255.255.0.0"]);
      }),
    ),
  );
});
