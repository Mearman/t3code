// @effect-diagnostics nodeBuiltinImport:off - These tests drive real UDP sockets.
import * as NodeEvents from "node:events";
import * as NodeDgram from "node:dgram";
import * as NodeOS from "node:os";

import { describe, expect, it } from "@effect/vitest";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Queue from "effect/Queue";
import * as Ref from "effect/Ref";

import * as TestClock from "effect/testing/TestClock";

import {
  acceptsDiscoverySource,
  type DatagramSocket,
  layerUdp,
  MESH_DISCOVERY_MULTICAST_TTL,
  MeshDiscoveryTransport,
  onSameSubnet,
} from "./MeshDiscoveryTransport.ts";

type Interfaces = ReturnType<typeof NodeOS.networkInterfaces>;

const LAN = { address: "192.168.1.10", netmask: "255.255.255.0" };
const SLASH_64 = "ffff:ffff:ffff:ffff::";
const EN0 = { address: "fe80::1", netmask: SLASH_64, zone: "en0", scopeId: 14 };
const EN0_ULA = { address: "fd00:1::10", netmask: SLASH_64, zone: "en0", scopeId: 14 };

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

describe("IPv6 discovery source filter", () => {
  const interfaces = [
    EN0,
    EN0_ULA,
    { address: "::1", netmask: "ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff", zone: "lo0", scopeId: 1 },
  ];

  it("reads a link-local source only in the zone of an interface that holds its prefix", () => {
    expect(acceptsDiscoverySource("fe80::77%en0", interfaces)).toBe(true);
    // Windows names the zone by interface index.
    expect(acceptsDiscoverySource("fe80::77%14", interfaces)).toBe(true);
    // The same fe80::/64 is on every link, so the zone is what says which one it came in on.
    expect(acceptsDiscoverySource("fe80::77%en1", interfaces)).toBe(false);
    expect(acceptsDiscoverySource("fe80::77", interfaces)).toBe(false);
  });

  it("reads a unique-local source on one of this machine's prefixes, and nothing else", () => {
    expect(acceptsDiscoverySource("fd00:1::77", interfaces)).toBe(true);
    expect(acceptsDiscoverySource("fd00:2::77", interfaces)).toBe(false);
    // Global and loopback sources are dropped even on a prefix this machine holds.
    const global = { address: "2001:db8::1", netmask: SLASH_64, zone: "en0", scopeId: 14 };
    expect(acceptsDiscoverySource("2001:db8::77", [global])).toBe(false);
    expect(acceptsDiscoverySource("::1", interfaces)).toBe(false);
    // An IPv6 interface says nothing about IPv4 sources.
    expect(acceptsDiscoverySource("192.168.1.5", interfaces)).toBe(false);
  });

  it("compares IPv6 addresses by the prefix the netmask defines", () => {
    expect(onSameSubnet("fd00:1:2::1", "fd00:1:2:ffff::9", "ffff:ffff:ffff::")).toBe(true);
    expect(onSameSubnet("fd00:1:2::1", "fd00:1:2:ffff::9", SLASH_64)).toBe(false);
    expect(onSameSubnet("fd00:1::1", "fd00:1:0:0:0:0:0:2", SLASH_64)).toBe(true);
    expect(onSameSubnet("fd00:1::1", "192.168.1.1", SLASH_64)).toBe(false);
  });
});

/** A datagram socket that records what the transport does to it and fails binds on request. */
class FakeSocket extends NodeEvents.EventEmitter implements DatagramSocket {
  readonly options: NodeDgram.SocketOptions;
  private readonly log: Array<string>;
  private readonly bindFailure: string | undefined;
  constructor(
    options: NodeDgram.SocketOptions,
    log: Array<string>,
    bindFailure: string | undefined,
  ) {
    super();
    this.options = options;
    this.log = log;
    this.bindFailure = bindFailure;
  }
  private get role() {
    return `${this.options.type === "udp6" ? "v6" : "v4"} ${this.options.reuseAddr === true ? "receiver" : "sender"}`;
  }
  bind(target: number | { readonly address: string; readonly port: number }, callback: () => void) {
    this.log.push(`${this.role} bind ${typeof target === "number" ? "port" : target.address}`);
    queueMicrotask(() =>
      this.bindFailure === undefined
        ? callback()
        : this.emit(
            "error",
            Object.assign(new Error(this.bindFailure), { code: this.bindFailure }),
          ),
    );
  }
  close() {
    this.log.push(`${this.role} close`);
  }
  addMembership(group: string, address: string) {
    this.log.push(`${this.role} join ${group} ${address}`);
  }
  dropMembership(group: string, address: string) {
    this.log.push(`${this.role} leave ${group} ${address}`);
  }
  setMulticastInterface(address: string) {
    this.log.push(`${this.role} via ${address}`);
  }
  setMulticastTTL(ttl: number) {
    this.log.push(`${this.role} ttl ${ttl}`);
  }
  setMulticastLoopback(flag: boolean) {
    this.log.push(`${this.role} loopback ${flag}`);
  }
  send(
    _message: Uint8Array,
    port: number,
    address: string,
    callback: (error: Error | null) => void,
  ) {
    this.log.push(`${this.role} send ${address} ${port}`);
    callback(null);
  }
  /** A datagram arriving as the kernel reports it: the source carries its zone. */
  hear(text: string, source: string) {
    const family = source.includes(":") ? "IPv6" : "IPv4";
    this.emit("message", Buffer.from(text), {
      address: source,
      family,
      port: 9,
      size: text.length,
    });
  }
}

const entryOf = (address: string, family: "IPv4" | "IPv6", netmask: string, scopeid = 0) =>
  family === "IPv4"
    ? { address, netmask, family, mac: "00:00:00:00:00:00", internal: false, cidr: null }
    : { address, netmask, family, mac: "00:00:00:00:00:00", internal: false, cidr: null, scopeid };
const EN0_ENTRIES: Interfaces = {
  en0: [
    entryOf("192.168.1.10", "IPv4", "255.255.255.0"),
    entryOf("fe80::1", "IPv6", SLASH_64, 14),
    entryOf("fd00:1::10", "IPv6", SLASH_64, 0),
  ],
};
const GROUP6 = "ff02::5433";

/** The transport over fake sockets: the sockets made, and the log of what was done to them. */
const fakeNetwork = (
  interfaces: () => Interfaces,
  failures: Partial<Record<"udp4" | "udp6", string>> = {},
) => {
  const log: Array<string> = [];
  const sockets: Array<FakeSocket> = [];
  const layer = layerUdp({
    port: 41763,
    pollInterval: "10 seconds",
    networkInterfaces: interfaces,
    createSocket: (socketOptions) => {
      const type = socketOptions.type === "udp6" ? "udp6" : "udp4";
      const socket = new FakeSocket(
        socketOptions,
        log,
        socketOptions.reuseAddr === true ? failures[type] : undefined,
      );
      sockets.push(socket);
      return socket;
    },
  });
  return { log, sockets, layer };
};

const noHandlers = { onDatagram: () => Effect.void, onNetworkChange: Effect.void };

describe("IPv6 discovery transport", () => {
  it.effect(
    "joins the group once per interface by scope, and sends from its link-local address",
    () =>
      Effect.gen(function* () {
        const network = fakeNetwork(() => EN0_ENTRIES);
        const vias: Array<string> = [];
        yield* Effect.scoped(
          Effect.gen(function* () {
            const transport = yield* MeshDiscoveryTransport.pipe(Effect.provide(network.layer));
            const session = yield* transport.open(noHandlers);
            yield* session.broadcast((via) => {
              vias.push(`${via.address}%${via.zone} ${via.networks?.map((n) => n.address)}`);
              return new Uint8Array([1]);
            });
          }),
        );
        const v6 = network.log.filter((line) => line.startsWith("v6"));
        // One membership although the interface has a link-local and a unique-local address.
        expect(v6.filter((line) => line.includes("join"))).toEqual([
          `v6 receiver join ${GROUP6} fe80::1%en0`,
        ]);
        expect(v6).toContain("v6 sender bind fe80::1%en0");
        expect(v6).toContain("v6 sender via fe80::1%en0");
        expect(v6).toContain("v6 sender ttl 1");
        expect(v6).toContain(`v6 sender send ${GROUP6} 41763`);
        expect(vias).toEqual(["192.168.1.10%undefined undefined", "fe80::1%en0 fd00:1::10"]);
        // Neither family's receiver takes the other's traffic, and both close with the session.
        const receivers = network.sockets.filter((socket) => socket.options.reuseAddr === true);
        expect(
          receivers.map((socket) => [socket.options.type, socket.options.ipv6Only === true]),
        ).toEqual([
          ["udp4", false],
          ["udp6", true],
        ]);
        expect(v6).toContain("v6 receiver close");
      }),
  );

  it.effect("drops IPv6 datagrams from elsewhere before a flood can take an inbox slot", () =>
    Effect.gen(function* () {
      const network = fakeNetwork(() => EN0_ENTRIES);
      const holding = yield* Deferred.make<void>();
      const gate = yield* Deferred.make<void>();
      const done = yield* Deferred.make<void>();
      const received: Array<string> = [];
      const transport = yield* MeshDiscoveryTransport.pipe(
        Effect.provide(
          layerUdp({
            port: 41763,
            receiveBuffer: 4,
            pollInterval: "10 seconds",
            networkInterfaces: () => EN0_ENTRIES,
            createSocket: (socketOptions) => {
              const socket = new FakeSocket(socketOptions, [], undefined);
              network.sockets.push(socket);
              return socket;
            },
          }),
        ),
      );
      yield* Effect.scoped(
        Effect.gen(function* () {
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
          const receiver = network.sockets.find(
            (socket) => socket.options.type === "udp6" && socket.options.reuseAddr === true,
          );
          expect(receiver).toBeDefined();
          receiver?.hear("hold", "fe80::77%en0");
          yield* Deferred.await(holding);
          receiver?.hear("genuine", "fd00:1::77");
          // Global, off-prefix unique-local, wrong-zone and zoneless sources, past the inbox size.
          for (let index = 0; index < 10; index++) {
            for (const source of ["2001:db8::5", "fd00:9::5", "fe80::5%en1", "fe80::5"]) {
              receiver?.hear("flood", source);
            }
          }
          receiver?.hear("last", "fe80::78%en0");
          yield* Deferred.succeed(gate, undefined);
          yield* Deferred.await(done);
        }),
      );
      expect(received).toEqual(["hold", "genuine", "last"]);
    }),
  );

  it.effect("carries on with IPv4 alone on a host with no IPv6", () =>
    Effect.gen(function* () {
      const network = fakeNetwork(() => EN0_ENTRIES, { udp6: "EAFNOSUPPORT" });
      yield* Effect.scoped(
        Effect.gen(function* () {
          const transport = yield* MeshDiscoveryTransport.pipe(Effect.provide(network.layer));
          yield* transport.open(noHandlers);
        }),
      );
      expect(network.log.filter((line) => line.includes("join"))).toEqual([
        "v4 receiver join 239.255.84.51 192.168.1.10",
      ]);
      expect(network.log.some((line) => line.startsWith("v6 sender"))).toBe(false);
    }),
  );

  it.effect("fails to open while another program holds the port on IPv6", () =>
    Effect.gen(function* () {
      const network = fakeNetwork(() => EN0_ENTRIES, { udp6: "EADDRINUSE" });
      const failure = yield* Effect.scoped(
        Effect.gen(function* () {
          const transport = yield* MeshDiscoveryTransport.pipe(Effect.provide(network.layer));
          yield* transport.open(noHandlers);
        }),
      ).pipe(Effect.flip);
      expect(failure._tag).toBe("MeshDiscoveryBindError");
    }),
  );

  it.effect("leaves a vanished interface, and replaces the sender when its prefixes change", () =>
    Effect.gen(function* () {
      let current: Interfaces = EN0_ENTRIES;
      const network = fakeNetwork(() => current);
      let changes = 0;
      yield* Effect.scoped(
        Effect.gen(function* () {
          const transport = yield* MeshDiscoveryTransport.pipe(Effect.provide(network.layer));
          yield* transport.open({
            onDatagram: () => Effect.void,
            onNetworkChange: Effect.sync(() => void (changes += 1)),
          });
          expect(changes).toBe(1);
          const before = network.log.length;

          // A second unique-local prefix on the same interface: one sender, replaced, rejoined.
          current = {
            en0: [...(EN0_ENTRIES.en0 ?? []), entryOf("fd00:2::10", "IPv6", SLASH_64)],
          };
          yield* TestClock.adjust("10 seconds");
          expect(changes).toBe(2);
          expect(
            network.log.slice(before).filter((line) => line.startsWith("v6 receiver")),
          ).toEqual([
            "v6 receiver leave ff02::5433 fe80::1%en0",
            `v6 receiver join ${GROUP6} fe80::1%en0`,
          ]);

          current = {};
          yield* TestClock.adjust("10 seconds");
          expect(changes).toBe(3);
          expect(network.log.at(-2)).toBe("v6 receiver leave ff02::5433 fe80::1%en0");
          expect(network.log.at(-1)).toBe("v6 sender close");
        }),
      );
    }),
  );
});
