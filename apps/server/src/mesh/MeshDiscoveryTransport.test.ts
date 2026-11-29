// @effect-diagnostics nodeBuiltinImport:off - These tests drive real UDP sockets.
import * as NodeEvents from "node:events";
import * as NodeDgram from "node:dgram";
import * as NodeOS from "node:os";

import { describe, expect, it } from "@effect/vitest";
import * as NodeFileSystem from "@effect/platform-node/NodeFileSystem";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Queue from "effect/Queue";
import * as Ref from "effect/Ref";

import * as Layer from "effect/Layer";
import * as Logger from "effect/Logger";
import * as TestClock from "effect/testing/TestClock";

import * as HostProcess from "@t3tools/shared/HostProcess";

import { type LinuxBridges, NO_LINUX_BRIDGES, realInterfaceGroups } from "../startupAccess.ts";

import {
  acceptsDiscoverySource,
  type DatagramSocket,
  layerUdp,
  MESH_DISCOVERY_MULTICAST_TTL,
  MeshDiscoveryTransport,
  realInterfaces,
  scopedAddress,
  type MeshDiscoveryHandlers,
  type MeshDiscoverySession,
  onSameSubnet,
} from "./MeshDiscoveryTransport.ts";

type Interfaces = ReturnType<typeof NodeOS.networkInterfaces>;

const udpLayer = (options?: Parameters<typeof layerUdp>[0]) =>
  layerUdp(options).pipe(Layer.provide(NodeFileSystem.layer));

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

/**
 * Options for real sockets. The kernel picks each receiver's port as it binds, since one chosen
 * beforehand can be taken first, and `port` says which. Receivers bind unshared: between sharing
 * sockets Linux can pick a port already held. Bridge facts are empty, so sysfs plays no part in
 * which interfaces the transport reads.
 */
const realSockets = () => {
  const receivers = new Map<NodeDgram.SocketType, NodeDgram.Socket>();
  const receiverOf = (type: NodeDgram.SocketType) => {
    const receiver = receivers.get(type);
    if (receiver === undefined) throw new Error(`The transport opened no ${type} receiver.`);
    return receiver;
  };
  return {
    options: {
      port: 0,
      readBridges: () => Effect.succeed(NO_LINUX_BRIDGES),
      createSocket: (socketOptions: NodeDgram.SocketOptions) => {
        const receiver = socketOptions.reuseAddr === true;
        const socket = NodeDgram.createSocket({ ...socketOptions, reuseAddr: false });
        if (receiver) receivers.set(socketOptions.type, socket);
        return socket;
      },
    },
    port: (type: NodeDgram.SocketType) => receiverOf(type).address().port,
    /** Waits until the `type` receiver has read everything sent to it before this call. */
    caughtUp: (type: NodeDgram.SocketType) =>
      Effect.suspend(() => {
        const receiver = receiverOf(type);
        // No test lists loopback, so the transport drops this one.
        const loopback = type === "udp6" ? "::1" : "127.0.0.1";
        const arrived = Deferred.makeUnsafe<void>();
        receiver.on("message", (message) => {
          if (message.toString() === "caught up") Deferred.doneUnsafe(arrived, Effect.void);
        });
        return sendFrom(loopback, loopback, receiver.address().port, "caught up").pipe(
          Effect.andThen(Deferred.await(arrived)),
        );
      }),
  };
};

/**
 * Has the transport read `interfaces` often, and says when it has since run a whole sync. By then it
 * has also handed on whatever its sockets had read, so a test asserts on that instead of waiting for
 * a datagram that may never come.
 */
const polledInterfaces = (interfaces: () => Interfaces) =>
  Effect.gen(function* () {
    const reads = yield* Queue.unbounded<void>();
    return {
      options: {
        pollInterval: "10 millis",
        networkInterfaces: () => {
          Queue.offerUnsafe(reads, undefined);
          return interfaces();
        },
      } as const,
      // The second read starts only once the sync that made the first has ended.
      synced: Queue.clear(reads).pipe(
        Effect.andThen(Queue.take(reads)),
        Effect.andThen(Queue.take(reads)),
      ),
    };
  });

const sendFrom = (address: string, to: string, port: number, text: string) =>
  Effect.callback<void, Error>((resume) => {
    const socket = NodeDgram.createSocket(address.includes(":") ? "udp6" : "udp4");
    const done = (error: Error | null) =>
      socket.close(() => resume(error === null ? Effect.void : Effect.fail(error)));
    socket.once("error", done);
    socket.bind({ address, port: 0 }, () => socket.send(Buffer.from(text), port, to, done));
  });

/**
 * This machine's first IPv4 address on a real network that the transport reads from, as the test
 * host has one. A container bridge is no such network, and can rewrite the source of a datagram sent
 * to its own address.
 */
const hostInterface = () => {
  for (const { name, entries } of realInterfaceGroups(NodeOS.networkInterfaces(), "linux")) {
    const found = entries.find(
      (entry) =>
        entry.family === "IPv4" &&
        !entry.internal &&
        acceptsDiscoverySource(entry.address, [entry]),
    );
    if (found !== undefined) return { name, entry: found };
  }
  throw new Error("The test host has no IPv4 interface on a real network.");
};

const openWith = (options: Parameters<typeof layerUdp>[0]) =>
  Effect.gen(function* () {
    const received = yield* Queue.unbounded<{ text: string; source: string }>();
    const changes = yield* Ref.make(0);
    const transport = yield* MeshDiscoveryTransport.pipe(Effect.provide(udpLayer(options)));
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
        const sockets = realSockets();
        // Only the real interface is listed, so loopback is not one of this machine's networks.
        const polls = yield* polledInterfaces(() => ({ [host.name]: [host.entry] }));
        const { received } = yield* openWith({ ...sockets.options, ...polls.options });
        const port = sockets.port("udp4");
        yield* sendFrom("127.0.0.1", "127.0.0.1", port, "from loopback");
        yield* sendFrom(host.entry.address, host.entry.address, port, "from the network");
        yield* sockets.caughtUp("udp4");
        yield* polls.synced;
        expect(yield* Queue.clear(received)).toEqual([
          { text: "from the network", source: host.entry.address },
        ]);
      }),
    ),
  );

  it.live("sends with a time-to-live of one hop, so no router forwards an announcement", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const host = hostInterface();
        const { options } = realSockets();
        const ttls: Array<number> = [];
        yield* openWith({
          ...options,
          networkInterfaces: () => ({ [host.name]: [host.entry] }),
          createSocket: (socketOptions) => {
            const socket = options.createSocket(socketOptions);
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
        const { options } = realSockets();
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
          ...options,
          pollInterval: "10 millis",
          createSocket: (socketOptions) => {
            if (socketOptions.reuseAddr !== true) senderSockets += 1;
            return options.createSocket(socketOptions);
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
        const sockets = realSockets();
        const gate = yield* Deferred.make<void>();
        const polls = yield* polledInterfaces(() => ({ [host.name]: [host.entry] }));
        const received: Array<string> = [];
        const receiveBuffer = 4;
        const transport = yield* MeshDiscoveryTransport.pipe(
          Effect.provide(
            udpLayer({
              ...sockets.options,
              ...polls.options,
              receiveBuffer,
            }),
          ),
        );
        yield* transport.open({
          onDatagram: (bytes) =>
            Effect.gen(function* () {
              const text = new TextDecoder().decode(bytes);
              received.push(text);
              if (text === "hold") yield* Deferred.await(gate);
            }),
          onNetworkChange: Effect.void,
        });
        const port = sockets.port("udp4");
        yield* sendFrom(host.entry.address, host.entry.address, port, "hold");
        yield* sockets.caughtUp("udp4");
        yield* polls.synced;
        // The handler is busy now, so what follows waits in the inbox of four.
        expect(received).toEqual(["hold"]);
        yield* sendFrom(host.entry.address, host.entry.address, port, "genuine");
        // More than the inbox holds, from a source on no listed network.
        for (let index = 0; index < receiveBuffer * 10; index++) {
          yield* sendFrom("127.0.0.1", "127.0.0.1", port, "flood");
        }
        yield* sendFrom(host.entry.address, host.entry.address, port, "last");
        yield* sockets.caughtUp("udp4");
        yield* Deferred.succeed(gate, undefined);
        yield* polls.synced;
        expect(received).toEqual(["hold", "genuine", "last"]);
      }),
    ),
  );

  it.live("joins an interface that appears, and leaves and closes one that goes", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const host = hostInterface();
        const { options } = realSockets();
        const calls: Array<string> = [];
        let present = true;
        let netmask = host.entry.netmask;
        const polls = yield* polledInterfaces(() =>
          present ? { [host.name]: [{ ...host.entry, netmask }] } : {},
        );
        const changes = yield* Ref.make(0);
        const vias: Array<string> = [];
        const transport = yield* MeshDiscoveryTransport.pipe(
          Effect.provide(
            udpLayer({
              ...options,
              ...polls.options,
              createSocket: (socketOptions) => {
                const socket = options.createSocket(socketOptions);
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
        // Opening runs the first sync before it returns.
        const session = yield* transport.open({
          onDatagram: () => Effect.void,
          onNetworkChange: Ref.update(changes, (count) => count + 1),
        });
        const via = session.broadcast((interfaceVia) => {
          vias.push(interfaceVia.netmask);
          return undefined;
        });
        expect(calls).toEqual([`join ${host.entry.address}`]);
        expect(yield* Ref.get(changes)).toBe(1);

        present = false;
        yield* polls.synced;
        expect(calls).toEqual([
          `join ${host.entry.address}`,
          `leave ${host.entry.address}`,
          "close sender",
        ]);
        expect(yield* Ref.get(changes)).toBe(2);

        // Back with another netmask: announcements follow the new subnet.
        netmask = "255.255.255.255";
        present = true;
        yield* polls.synced;
        expect(yield* Ref.get(changes)).toBe(3);
        yield* via;
        expect(vias).toEqual(["255.255.255.255"]);

        // The same address with a new netmask, never absent: the sender is replaced.
        netmask = "255.255.0.0";
        yield* polls.synced;
        expect(yield* Ref.get(changes)).toBe(4);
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

describe("IPv4-mapped IPv6 sources", () => {
  it("drops a dotted IPv4-mapped source without throwing, and never matches it by prefix", () => {
    const interfaces = [EN0, EN0_ULA];
    // Without the dotted-form guard, BigInt rejects "1.2.3.4" inside the socket listener.
    expect(acceptsDiscoverySource("::ffff:192.168.1.5", interfaces)).toBe(false);
    expect(onSameSubnet("::ffff:192.168.1.5", "fd00:1::1", SLASH_64)).toBe(false);
  });
});

const HARDWARE = "aa:bb:cc:00:00:01";
const entryOf = (
  address: string,
  family: "IPv4" | "IPv6",
  netmask: string,
  scopeid = 0,
  mac = HARDWARE,
) =>
  family === "IPv4"
    ? { address, netmask, family, mac, internal: false, cidr: null }
    : { address, netmask, family, mac, internal: false, cidr: null, scopeid };
const EN0_ENTRIES: Interfaces = {
  en0: [
    entryOf("192.168.1.10", "IPv4", "255.255.255.0"),
    entryOf("fe80::1", "IPv6", SLASH_64, 14),
    entryOf("fd00:1::10", "IPv6", SLASH_64, 0),
  ],
};
const GROUP6 = "ff02::5433";

const errorCodeOf = (error: unknown) =>
  error instanceof Error && "code" in error && typeof error.code === "string"
    ? error.code
    : "EINVAL";
const fakeSocketError = (code: string) => Object.assign(new Error(code), { code });

/**
 * The kernel's side of the fake sockets: it knows the interfaces by name and index, refuses an
 * address scoped the way the platform does not read, refuses a second join of one group on one
 * interface, and fails the binds and receiver it is told to.
 */
class FakeHost {
  readonly log: Array<string> = [];
  readonly sockets: Array<FakeSocket> = [];
  readonly joined = new Set<string>();
  readonly senderFailures = new Map<string, Array<string>>();
  readonly joinFailures = new Map<string, Array<string>>();
  readonly sendResults = new Map<string, Array<string | undefined>>();
  readonly closed = new Set<FakeSocket>();
  /** Addresses that no longer resolve to an interface, as after it is unplugged. */
  readonly unresolvable = new Set<string>();
  readonly receiverFailures: Partial<Record<"udp4" | "udp6", string>>;
  readonly platform: NodeJS.Platform;
  readonly zones: ReadonlyMap<string, number>;
  constructor(
    platform: NodeJS.Platform,
    receiverFailures: Partial<Record<"udp4" | "udp6", string>> = {},
    zones: ReadonlyMap<string, number> = new Map([["en0", 14]]),
  ) {
    this.platform = platform;
    this.receiverFailures = receiverFailures;
    this.zones = zones;
  }
  /** The next bind of a sender at `address` fails with each of `codes`, in turn. */
  failSenderBind(address: string, ...codes: ReadonlyArray<string>) {
    this.senderFailures.set(address, [...codes]);
  }
  /** The next joins at `address` fail with each of `codes`, in turn. */
  failJoin(address: string, ...codes: ReadonlyArray<string>) {
    this.joinFailures.set(address, [...codes]);
  }
  /** The next sends from `address` fail with each of `codes` in turn; undefined sends. */
  failSend(address: string, ...codes: ReadonlyArray<string | undefined>) {
    this.sendResults.set(address, [...codes]);
  }
  /**
   * The interface behind `address` goes away: the kernel drops its membership, and the address
   * stops resolving. `stale` keeps the membership, as macOS does for an address that changed.
   */
  vanish(type: "udp4" | "udp6", group: string, address: string, stale = false) {
    if (!stale) this.joined.delete(this.memberKey(type, group, address));
    this.unresolvable.add(address);
  }
  /** The interfaces as the transport last read them, for the kernel's per-interface keys. */
  readInterfaces: (() => Interfaces) | undefined;
  /**
   * The kernel keys a membership by (group, interface): an IPv4 address of a second subnet on the
   * same interface names the same membership, and an IPv6 scoped address names its zone.
   */
  memberKey(type: "udp4" | "udp6", group: string, address: string) {
    if (type === "udp6") return `${type} ${group} ${address}`;
    for (const [name, entries = []] of Object.entries(this.readInterfaces?.() ?? {})) {
      if (entries.some((entry) => entry.address === address)) return `${type} ${group} ${name}`;
    }
    return `${type} ${group} ${address}`;
  }
  /**
   * A leave by an address that no longer resolves. Linux IPv6 reads the zone as scope zero and
   * macOS IPv4 matches the group on a null interface; each then drops the first membership of the
   * group, which belongs to another interface. Other combinations refuse the leave.
   */
  leaveUnresolvable(type: "udp4" | "udp6", group: string) {
    const takes =
      (type === "udp6" && this.platform === "linux") ||
      (type === "udp4" && this.platform === "darwin");
    const first = [...this.joined].find((key) => key.startsWith(`${type} ${group} `));
    if (!takes || first === undefined) throw fakeSocketError("EADDRNOTAVAIL");
    this.joined.delete(first);
  }
  /** Sockets created and not closed: each one holds a descriptor. */
  openSockets() {
    return this.sockets.filter((socket) => !this.closed.has(socket));
  }
  /** Throws as the kernel would for a scope it does not read or a link-local with none. */
  checkScope(scoped: string) {
    const [address = "", zone] = scoped.split("%");
    if (!address.includes(":")) return address;
    const linkLocal = address.toLowerCase().startsWith("fe80");
    if (zone === undefined) {
      if (linkLocal) throw fakeSocketError("EINVAL");
      return address;
    }
    const known =
      this.platform === "win32"
        ? [...this.zones.values()].some((index) => `${index}` === zone)
        : this.zones.has(zone);
    if (!known) throw fakeSocketError("EADDRNOTAVAIL");
    return address;
  }
}

/** A datagram socket that records what the transport does to it. */
class FakeSocket extends NodeEvents.EventEmitter implements DatagramSocket {
  readonly options: NodeDgram.SocketOptions;
  private readonly host: FakeHost;
  /** The address a sender is bound to, without its zone. */
  private bound = "";
  constructor(options: NodeDgram.SocketOptions, host: FakeHost) {
    super();
    this.options = options;
    this.host = host;
  }
  private get role() {
    return `${this.options.type === "udp6" ? "v6" : "v4"} ${this.options.reuseAddr === true ? "receiver" : "sender"}`;
  }
  private get isReceiver() {
    return this.options.reuseAddr === true;
  }
  bind(target: number | { readonly address: string; readonly port: number }, callback: () => void) {
    const label = typeof target === "number" ? "port" : target.address;
    this.host.log.push(`${this.role} bind ${label}`);
    let code: string | undefined;
    if (typeof target === "number") {
      code = this.host.receiverFailures[this.options.type === "udp6" ? "udp6" : "udp4"];
    } else {
      try {
        const bare = this.host.checkScope(target.address);
        this.bound = bare;
        code = this.host.senderFailures.get(bare)?.shift();
      } catch (error) {
        code = errorCodeOf(error);
      }
    }
    queueMicrotask(() =>
      code === undefined ? callback() : this.emit("error", fakeSocketError(code)),
    );
  }
  close() {
    this.host.log.push(`${this.role} close`);
    this.host.closed.add(this);
  }
  addMembership(group: string, address: string) {
    this.host.log.push(`${this.role} join ${group} ${address}`);
    this.host.checkScope(address);
    if (this.host.unresolvable.has(address)) throw fakeSocketError("EADDRNOTAVAIL");
    const failure = this.host.joinFailures.get(address)?.shift();
    if (failure !== undefined) throw fakeSocketError(failure);
    const key = this.host.memberKey(this.options.type === "udp6" ? "udp6" : "udp4", group, address);
    if (this.host.joined.has(key)) throw fakeSocketError("EADDRINUSE");
    this.host.joined.add(key);
  }
  dropMembership(group: string, address: string) {
    this.host.log.push(`${this.role} leave ${group} ${address}`);
    const type = this.options.type === "udp6" ? "udp6" : "udp4";
    if (this.host.unresolvable.has(address)) return this.host.leaveUnresolvable(type, group);
    if (!this.host.joined.delete(this.host.memberKey(type, group, address))) {
      throw fakeSocketError("EADDRNOTAVAIL");
    }
  }
  setMulticastInterface(address: string) {
    this.host.checkScope(address);
    this.host.log.push(`${this.role} via ${address}`);
  }
  setMulticastTTL(ttl: number) {
    this.host.log.push(`${this.role} ttl ${ttl}`);
  }
  setMulticastLoopback(flag: boolean) {
    this.host.log.push(`${this.role} loopback ${flag}`);
  }
  send(
    _message: Uint8Array,
    port: number,
    address: string,
    callback: (error: Error | null) => void,
  ) {
    this.host.log.push(`${this.role} send ${address} ${port}`);
    const code = this.host.sendResults.get(this.bound)?.shift();
    callback(code === undefined ? null : fakeSocketError(code));
  }
  /** A datagram arriving as the kernel reports it: the source carries its zone. */
  hear(text: string, source: string) {
    if (!this.isReceiver) throw new Error("Only a receiver hears datagrams.");
    const family = source.includes(":") ? "IPv6" : "IPv4";
    this.emit("message", Buffer.from(text), {
      address: source,
      family,
      port: 9,
      size: text.length,
    });
  }
}

/** The transport over fake sockets, on `host`. */
const fakeNetwork = (
  host: FakeHost,
  interfaces: () => Interfaces,
  extra: {
    readonly receiveBuffer?: number;
    readonly readBridges?: (names: ReadonlyArray<string>) => Effect.Effect<LinuxBridges>;
  } = {},
) => {
  host.readInterfaces = interfaces;
  return udpLayer({
    port: 41763,
    pollInterval: "10 seconds",
    networkInterfaces: interfaces,
    readBridges: () => Effect.succeed({ isolated: new Set(), ports: new Set() }),
    ...extra,
    createSocket: (socketOptions) => {
      const socket = new FakeSocket(socketOptions, host);
      host.sockets.push(socket);
      return socket;
    },
  }).pipe(Layer.provide(Layer.succeed(HostProcess.Platform, host.platform)));
};

const noHandlers = { onDatagram: () => Effect.void, onNetworkChange: Effect.void };

/** Opens the transport on `layer` and runs `body` with the session while it is open. */
const withSession = <A, E>(
  layer: ReturnType<typeof fakeNetwork>,
  handlers: MeshDiscoveryHandlers,
  body: (session: MeshDiscoverySession) => Effect.Effect<A, E>,
) =>
  Effect.scoped(
    Effect.gen(function* () {
      const transport = yield* MeshDiscoveryTransport.pipe(Effect.provide(layer));
      return yield* body(yield* transport.open(handlers));
    }),
  );

describe("IPv6 discovery transport", () => {
  it.effect(
    "joins the group once per interface by scope, and sends from its link-local address",
    () =>
      Effect.gen(function* () {
        const host = new FakeHost("linux");
        const vias: Array<string> = [];
        yield* withSession(
          fakeNetwork(host, () => EN0_ENTRIES),
          noHandlers,
          (session) =>
            session.broadcast((via) => {
              vias.push(`${via.address}%${via.zone} ${via.held}`);
              return new Uint8Array([1]);
            }),
        );
        const v6 = host.log.filter((line) => line.startsWith("v6"));
        // One membership although the interface has a link-local and a unique-local address.
        expect(v6.filter((line) => line.includes("join"))).toEqual([
          `v6 receiver join ${GROUP6} fe80::1%en0`,
        ]);
        expect(v6).toContain("v6 sender bind fe80::1%en0");
        expect(v6).toContain("v6 sender via fe80::1%en0");
        expect(v6).toContain("v6 sender ttl 1");
        expect(v6).toContain(`v6 sender send ${GROUP6} 41763`);
        expect(vias).toEqual(["192.168.1.10%undefined ", "fe80::1%en0 fd00:1::10"]);
        // Neither family's receiver takes the other's traffic, and both close with the session.
        const receivers = host.sockets.filter((socket) => socket.options.reuseAddr === true);
        expect(
          receivers.map((socket) => [socket.options.type, socket.options.ipv6Only === true]),
        ).toEqual([
          ["udp4", false],
          ["udp6", true],
        ]);
        expect(v6).toContain("v6 receiver close");
      }),
  );

  it.effect("scopes by interface index on Windows, where the name reads as scope zero", () =>
    Effect.gen(function* () {
      let current: Interfaces = EN0_ENTRIES;
      const host = new FakeHost("win32");
      yield* withSession(
        fakeNetwork(host, () => current),
        noHandlers,
        () =>
          Effect.gen(function* () {
            current = {};
            yield* TestClock.adjust("10 seconds");
          }),
      );
      const v6 = host.log.filter((line) => line.startsWith("v6"));
      expect(v6).toContain(`v6 receiver join ${GROUP6} fe80::1%14`);
      expect(v6).toContain("v6 sender bind fe80::1%14");
      expect(v6).toContain("v6 sender via fe80::1%14");
      expect(v6).toContain(`v6 receiver leave ${GROUP6} fe80::1%14`);
      expect(v6.some((line) => line.includes("%en0"))).toBe(false);
    }),
  );

  it.effect("opens no IPv6 sender and joins nothing on a peer-to-peer link or a tunnel", () =>
    Effect.gen(function* () {
      const host = new FakeHost("darwin");
      const onlyLinkLocal = (octet: number) => [entryOf(`fe80::${octet}`, "IPv6", SLASH_64, octet)];
      yield* withSession(
        fakeNetwork(host, () => ({
          awdl0: onlyLinkLocal(1),
          llw0: onlyLinkLocal(2),
          utun4: onlyLinkLocal(3),
        })),
        noHandlers,
        () => Effect.void,
      );
      expect(host.log.filter((line) => line.startsWith("v6 sender"))).toEqual([]);
      expect(host.log.filter((line) => line.includes(" join "))).toEqual([]);
    }),
  );

  it.effect("reads no datagram from the zone of a peer-to-peer link or a tunnel", () =>
    Effect.gen(function* () {
      const host = new FakeHost(
        "darwin",
        {},
        new Map([
          ["en0", 14],
          ["awdl0", 9],
        ]),
      );
      const heard: Array<string> = [];
      yield* withSession(
        fakeNetwork(host, () => ({
          en0: EN0_ENTRIES.en0 ?? [],
          awdl0: [entryOf("fe80::9", "IPv6", SLASH_64, 9)],
        })),
        {
          onDatagram: (bytes) =>
            Effect.sync(() => void heard.push(new TextDecoder().decode(bytes))),
          onNetworkChange: Effect.void,
        },
        () =>
          Effect.gen(function* () {
            const receiver = host.sockets.find(
              (socket) => socket.options.type === "udp6" && socket.options.reuseAddr === true,
            );
            receiver?.hear("radio", "fe80::77%awdl0");
            receiver?.hear("lan", "fe80::77%en0");
            yield* Effect.yieldNow;
          }),
      );
      expect(heard).toEqual(["lan"]);
    }),
  );

  it.effect("drops IPv6 datagrams from elsewhere before a flood can take an inbox slot", () =>
    Effect.gen(function* () {
      const host = new FakeHost("linux");
      const gate = yield* Deferred.make<void>();
      const received: Array<string> = [];
      yield* withSession(
        fakeNetwork(host, () => EN0_ENTRIES, { receiveBuffer: 4 }),
        {
          onDatagram: (bytes) =>
            Effect.gen(function* () {
              const text = new TextDecoder().decode(bytes);
              received.push(text);
              if (text === "hold") yield* Deferred.await(gate);
            }),
          onNetworkChange: Effect.void,
        },
        () =>
          Effect.gen(function* () {
            const receiver = host.sockets.find(
              (socket) => socket.options.type === "udp6" && socket.options.reuseAddr === true,
            );
            expect(receiver).toBeDefined();
            receiver?.hear("hold", "fe80::77%en0");
            yield* TestClock.adjust("10 seconds");
            // The handler is busy now, so what follows waits in the inbox of four.
            expect(received).toEqual(["hold"]);
            receiver?.hear("genuine", "fd00:1::77");
            // Global, off-prefix unique-local, wrong-zone and zoneless sources, past the inbox.
            for (let index = 0; index < 10; index++) {
              for (const source of ["2001:db8::5", "fd00:9::5", "fe80::5%en1", "fe80::5"]) {
                receiver?.hear("flood", source);
              }
            }
            receiver?.hear("last", "fe80::78%en0");
            yield* Deferred.succeed(gate, undefined);
            yield* TestClock.adjust("10 seconds");
          }),
      );
      expect(received).toEqual(["hold", "genuine", "last"]);
    }),
  );

  it.effect.each(["EAFNOSUPPORT", "EPROTONOSUPPORT", "EADDRNOTAVAIL"])(
    "carries on with IPv4 alone when the IPv6 bind fails with %s",
    (code) =>
      Effect.gen(function* () {
        const host = new FakeHost("linux", { udp6: code });
        yield* withSession(
          fakeNetwork(host, () => EN0_ENTRIES),
          noHandlers,
          () => Effect.void,
        );
        expect(host.log.filter((line) => line.includes("join"))).toEqual([
          "v4 receiver join 239.255.84.51 192.168.1.10",
        ]);
        expect(host.log.some((line) => line.startsWith("v6 sender"))).toBe(false);
      }),
  );

  it.effect.each(["EADDRINUSE", "EACCES"])(
    "fails to open when the IPv6 bind fails with %s",
    (code) =>
      Effect.gen(function* () {
        const host = new FakeHost("linux", { udp6: code });
        const failure = yield* withSession(
          fakeNetwork(host, () => EN0_ENTRIES),
          noHandlers,
          () => Effect.void,
        ).pipe(Effect.flip);
        expect(failure._tag).toBe("MeshDiscoveryBindError");
      }),
  );

  it.effect("leaves a vanished interface, and replaces the sender when its addresses change", () =>
    Effect.gen(function* () {
      let current: Interfaces = EN0_ENTRIES;
      const host = new FakeHost("linux");
      let changes = 0;
      yield* withSession(
        fakeNetwork(host, () => current),
        {
          onDatagram: () => Effect.void,
          onNetworkChange: Effect.sync(() => void (changes += 1)),
        },
        () =>
          Effect.gen(function* () {
            expect(changes).toBe(1);
            const before = host.log.length;

            // A second unique-local address on the same interface: one sender, replaced.
            current = {
              en0: [...(EN0_ENTRIES.en0 ?? []), entryOf("fd00:2::10", "IPv6", SLASH_64)],
            };
            yield* TestClock.adjust("10 seconds");
            expect(changes).toBe(2);
            expect(host.log.slice(before).filter((line) => line.startsWith("v6 receiver"))).toEqual(
              [
                "v6 receiver leave ff02::5433 fe80::1%en0",
                `v6 receiver join ${GROUP6} fe80::1%en0`,
              ],
            );

            current = {};
            yield* TestClock.adjust("10 seconds");
            expect(changes).toBe(3);
            const v6 = host.log.filter((line) => line.startsWith("v6"));
            expect(v6.at(-2)).toBe("v6 receiver leave ff02::5433 fe80::1%en0");
            expect(v6.at(-1)).toBe("v6 sender close");
          }),
      );
    }),
  );

  it.effect(
    "retries a link-local address still in duplicate-address detection at the next poll",
    () =>
      Effect.gen(function* () {
        const host = new FakeHost("linux");
        host.failSenderBind("fe80::1", "EADDRNOTAVAIL");
        let changes = 0;
        yield* withSession(
          fakeNetwork(host, () => EN0_ENTRIES),
          {
            onDatagram: () => Effect.void,
            onNetworkChange: Effect.sync(() => void (changes += 1)),
          },
          () =>
            Effect.gen(function* () {
              // The IPv4 sender opened, so the first sync announced; the IPv6 one did not.
              expect(changes).toBe(1);
              expect(host.log.filter((line) => line.startsWith("v6 sender via"))).toEqual([]);
              // The failed bind took no lasting membership, or the retry's join would be refused.
              expect(host.joined.has(`udp6 ${GROUP6} fe80::1%en0`)).toBe(false);
              yield* TestClock.adjust("10 seconds");
              expect(host.log.filter((line) => line.startsWith("v6 sender via"))).toEqual([
                "v6 sender via fe80::1%en0",
              ]);
              // The retry joined again, so the membership is held now, not skipped as already held.
              expect([...host.joined].filter((key) => key.startsWith("udp6"))).toEqual([
                `udp6 ${GROUP6} fe80::1%en0`,
              ]);
              // The address settled: that is a change, announced once.
              expect(changes).toBe(2);
              yield* TestClock.adjust("10 seconds");
              expect(changes).toBe(2);
            }),
        );
      }),
  );

  it.effect(
    "does not announce a change, nor open a socket, for a tentative address that stays so",
    () =>
      Effect.gen(function* () {
        const host = new FakeHost("linux");
        // More failures than polls, whatever the repeat does at start.
        host.failSenderBind("fe80::1", ...Array.from({ length: 8 }, () => "EADDRNOTAVAIL"));
        let changes = 0;
        yield* withSession(
          fakeNetwork(host, () => EN0_ENTRIES),
          {
            onDatagram: () => Effect.void,
            onNetworkChange: Effect.sync(() => void (changes += 1)),
          },
          () =>
            Effect.gen(function* () {
              yield* TestClock.adjust("10 seconds");
              yield* TestClock.adjust("10 seconds");
              expect(changes).toBe(1);
              expect(host.log.filter((line) => line.startsWith("v6 sender via"))).toEqual([]);
            }),
        );
      }),
  );

  it.effect(
    "does not retry an IPv6 address that failed for another reason until the interfaces change",
    () =>
      Effect.gen(function* () {
        const host = new FakeHost("linux");
        host.failSenderBind("fe80::1", "EPERM");
        yield* withSession(
          fakeNetwork(host, () => EN0_ENTRIES),
          noHandlers,
          () =>
            Effect.gen(function* () {
              yield* TestClock.adjust("10 seconds");
              yield* TestClock.adjust("10 seconds");
              expect(host.log.filter((line) => line.startsWith("v6 sender bind"))).toHaveLength(1);
            }),
        );
      }),
  );
  it.effect.each(["linux", "darwin", "win32"] as const)(
    "opens no IPv6 sender or join on a tunnel, whatever %s calls it",
    (platform) =>
      Effect.gen(function* () {
        const host = new FakeHost(platform);
        const none = "00:00:00:00:00:00";
        yield* withSession(
          fakeNetwork(host, () => ({
            tailscale0: [
              entryOf("fe80::5", "IPv6", SLASH_64, 5, none),
              entryOf("fd7a:115c:a1e0::5", "IPv6", SLASH_64, 5, none),
            ],
            tun0: [entryOf("fe80::6", "IPv6", SLASH_64, 6)],
            // Windows names its adapters in capitals.
            Tailscale: [entryOf("fe80::8", "IPv6", SLASH_64, 8)],
            // A name no pattern lists: it has no hardware address, which a tunnel has not.
            corp: [entryOf("fe80::7", "IPv6", SLASH_64, 7, none)],
          })),
          noHandlers,
          () => Effect.void,
        );
        expect(host.log.filter((line) => line.startsWith("v6 sender"))).toEqual([]);
        expect(host.log.filter((line) => line.includes(" join "))).toEqual([]);
      }),
  );

  it.effect("keeps a tunnel's IPv4 address, which is one more set of addresses", () =>
    Effect.gen(function* () {
      const host = new FakeHost("linux");
      const none = "00:00:00:00:00:00";
      yield* withSession(
        fakeNetwork(host, () => ({
          tailscale0: [
            entryOf("100.100.1.2", "IPv4", "255.192.0.0", 0, none),
            entryOf("fe80::5", "IPv6", SLASH_64, 5, none),
          ],
        })),
        noHandlers,
        () => Effect.void,
      );
      expect(host.log.filter((line) => line.includes(" join "))).toEqual([
        "v4 receiver join 239.255.84.51 100.100.1.2",
      ]);
      expect(host.log.filter((line) => line.startsWith("v6 sender"))).toEqual([]);
    }),
  );

  it.effect("announces an address held beside the first on one IPv4 interface", () =>
    Effect.gen(function* () {
      const host = new FakeHost("linux");
      const vias: Array<string> = [];
      yield* withSession(
        fakeNetwork(host, () => ({
          en0: [
            entryOf("192.168.1.10", "IPv4", "255.255.255.0"),
            entryOf("192.168.1.11", "IPv4", "255.255.255.0"),
          ],
        })),
        noHandlers,
        (session) =>
          session.broadcast((via) => {
            vias.push(`${via.address} ${via.held}`);
            return new Uint8Array([1]);
          }),
      );
      // One sender and one join for the interface, and it carries the second address.
      expect(vias).toEqual(["192.168.1.10 192.168.1.11"]);
      expect(host.log.filter((line) => line.includes(" join "))).toHaveLength(1);
    }),
  );

  it.effect("closes every sender socket whose bind fails, and warns once per episode", () =>
    Effect.gen(function* () {
      const host = new FakeHost("linux");
      host.failSenderBind("fe80::1", ...Array.from({ length: 12 }, () => "EADDRNOTAVAIL"));
      const warnings: Array<string> = [];
      const logger = Logger.make<unknown, void>(({ message }) => {
        if (`${message}`.includes("could not use")) warnings.push(`${message}`);
      });
      yield* withSession(
        fakeNetwork(host, () => EN0_ENTRIES),
        noHandlers,
        () =>
          Effect.gen(function* () {
            for (let poll = 0; poll < 5; poll++) yield* TestClock.adjust("10 seconds");
            // The IPv4 sender is open; every failed IPv6 sender socket was closed.
            expect(
              host.openSockets().filter((socket) => socket.options.reuseAddr !== true),
            ).toHaveLength(1);
            // Each poll tried again, so there were failures to close.
            expect(
              host.sockets.filter(
                (socket) => socket.options.type === "udp6" && socket.options.reuseAddr !== true,
              ).length,
            ).toBeGreaterThan(3);
          }),
      ).pipe(Effect.provide(Logger.layer([logger])));
      expect(warnings).toHaveLength(1);
    }),
  );

  it.effect("retries a join that fails while the address is tentative, and closes the sender", () =>
    Effect.gen(function* () {
      const host = new FakeHost("linux");
      host.failJoin("fe80::1%en0", "EADDRNOTAVAIL");
      yield* withSession(
        fakeNetwork(host, () => EN0_ENTRIES),
        noHandlers,
        () =>
          Effect.gen(function* () {
            // The sender opened and the join failed: the sender is closed, not left open.
            expect(
              host
                .openSockets()
                .filter(
                  (socket) => socket.options.type === "udp6" && socket.options.reuseAddr !== true,
                ),
            ).toHaveLength(0);
            yield* TestClock.adjust("10 seconds");
            // Opened once for the failed join and once more by the retry, which kept it.
            expect(host.log.filter((line) => line.startsWith("v6 sender via"))).toHaveLength(2);
            expect(
              host
                .openSockets()
                .filter(
                  (socket) => socket.options.type === "udp6" && socket.options.reuseAddr !== true,
                ),
            ).toHaveLength(1);
          }),
      );
    }),
  );

  it.effect("closes the sender of a join that failed for another reason, and does not retry", () =>
    Effect.gen(function* () {
      const host = new FakeHost("linux");
      host.failJoin("fe80::1%en0", "ENOBUFS");
      yield* withSession(
        fakeNetwork(host, () => EN0_ENTRIES),
        noHandlers,
        () =>
          Effect.gen(function* () {
            yield* TestClock.adjust("10 seconds");
            const v6Senders = host.sockets.filter(
              (socket) => socket.options.type === "udp6" && socket.options.reuseAddr !== true,
            );
            expect(v6Senders).toHaveLength(1);
            expect(host.openSockets()).not.toContain(v6Senders[0]);
          }),
      );
    }),
  );
  it.effect("keeps the other interface's membership when one goes away on Linux (IPv6)", () =>
    Effect.gen(function* () {
      const host = new FakeHost(
        "linux",
        {},
        new Map([
          ["en0", 14],
          ["eth1", 15],
        ]),
      );
      const both: Interfaces = {
        en0: [entryOf("fe80::1", "IPv6", SLASH_64, 14)],
        eth1: [entryOf("fe80::2", "IPv6", SLASH_64, 15)],
      };
      let current = both;
      yield* withSession(
        fakeNetwork(host, () => current),
        noHandlers,
        () =>
          Effect.gen(function* () {
            // The start-up polls have run, so the next poll is the one that leaves and rebuilds.
            yield* Effect.yieldNow;
            yield* Effect.yieldNow;
            host.vanish("udp6", GROUP6, "fe80::2%eth1");
            current = { en0: both.en0 ?? [] };
            yield* TestClock.adjust("10 seconds");
            expect([...host.joined]).toEqual([`udp6 ${GROUP6} fe80::1%en0`]);
          }),
      );
    }),
  );

  it.effect(
    "keeps the other interface's membership when an address goes away on macOS (IPv4)",
    () =>
      Effect.gen(function* () {
        const host = new FakeHost("darwin");
        const en1 = entryOf("192.168.2.5", "IPv4", "255.255.255.0");
        let current: Interfaces = {
          en0: [entryOf("192.168.1.10", "IPv4", "255.255.255.0")],
          en1: [en1],
        };
        const en0 = current.en0 ?? [];
        yield* withSession(
          fakeNetwork(host, () => current),
          noHandlers,
          () =>
            Effect.gen(function* () {
              // The start-up polls have run, so the next poll is the one that leaves and rebuilds.
              yield* Effect.yieldNow;
              yield* Effect.yieldNow;
              host.vanish("udp4", "239.255.84.51", "192.168.2.5");
              current = { en0 };
              yield* TestClock.adjust("10 seconds");
              expect([...host.joined]).toEqual(["udp4 239.255.84.51 en0"]);
            }),
        );
      }),
  );

  it.effect("rejoins at the next poll a membership the rebuild could not restore", () =>
    Effect.gen(function* () {
      const host = new FakeHost(
        "linux",
        {},
        new Map([
          ["en0", 14],
          ["eth1", 15],
        ]),
      );
      const both: Interfaces = {
        en0: [entryOf("fe80::1", "IPv6", SLASH_64, 14)],
        eth1: [entryOf("fe80::2", "IPv6", SLASH_64, 15)],
      };
      let current = both;
      yield* withSession(
        fakeNetwork(host, () => current),
        noHandlers,
        () =>
          Effect.gen(function* () {
            host.failJoin("fe80::1%en0", "ENOBUFS");
            // The start-up polls have run, so the next poll is the one that leaves and rebuilds.
            yield* Effect.yieldNow;
            yield* Effect.yieldNow;
            host.vanish("udp6", GROUP6, "fe80::2%eth1");
            current = { en0: both.en0 ?? [] };
            yield* TestClock.adjust("10 seconds");
            yield* TestClock.adjust("10 seconds");
            // Joined at start, again by the rebuild (which failed), and again by the verification.
            expect(
              host.log.filter((line) => line === `v6 receiver join ${GROUP6} fe80::1%en0`),
            ).toHaveLength(3);
            expect([...host.joined]).toEqual([`udp6 ${GROUP6} fe80::1%en0`]);
          }),
      );
    }),
  );

  it.effect("leaves a healthy interface's membership alone while another stays tentative", () =>
    Effect.gen(function* () {
      const host = new FakeHost(
        "linux",
        {},
        new Map([
          ["en0", 14],
          ["eth1", 15],
        ]),
      );
      host.failSenderBind("fe80::2", ...Array.from({ length: 12 }, () => "EADDRNOTAVAIL"));
      const both: Interfaces = {
        en0: [entryOf("fe80::1", "IPv6", SLASH_64, 14)],
        eth1: [entryOf("fe80::2", "IPv6", SLASH_64, 15)],
      };
      yield* withSession(
        fakeNetwork(host, () => both),
        noHandlers,
        () =>
          Effect.gen(function* () {
            for (let poll = 0; poll < 5; poll++) yield* TestClock.adjust("10 seconds");
            const en0 = host.log.filter((line) => line.endsWith("fe80::1%en0"));
            expect(en0.filter((line) => line.includes(" leave "))).toEqual([]);
            expect(en0.filter((line) => line.includes(" join "))).toHaveLength(1);
          }),
      );
    }),
  );

  it.effect(
    "keeps a subnet's membership when a sibling subnet of its interface fails to open",
    () =>
      Effect.gen(function* () {
        const host = new FakeHost("linux");
        host.failSenderBind("10.0.0.5", "EPERM");
        const reached: Array<string> = [];
        yield* withSession(
          fakeNetwork(host, () => ({
            en0: [
              entryOf("192.168.1.10", "IPv4", "255.255.255.0"),
              entryOf("10.0.0.5", "IPv4", "255.255.255.0"),
            ],
          })),
          noHandlers,
          (session) =>
            Effect.gen(function* () {
              // The second subnet's join was refused as already held, and its sender then failed.
              expect([...host.joined]).toEqual(["udp4 239.255.84.51 en0"]);
              yield* session.broadcast((via) => {
                reached.push(via.address);
                return new Uint8Array([1]);
              });
            }),
        );
        expect(reached).toEqual(["192.168.1.10"]);
        expect(host.log.filter((line) => line.startsWith("v4 receiver leave"))).toEqual([]);
      }),
  );

  it.effect("counts a join the interface already holds as joined", () =>
    Effect.gen(function* () {
      const host = new FakeHost("darwin");
      host.failJoin("192.168.1.10", "EADDRINUSE");
      const reached: Array<string> = [];
      yield* withSession(
        fakeNetwork(host, () => ({ en0: [entryOf("192.168.1.10", "IPv4", "255.255.255.0")] })),
        noHandlers,
        (session) =>
          session.broadcast((via) => {
            reached.push(via.address);
            return new Uint8Array([1]);
          }),
      );
      // The sender is kept, so announcements go out on it.
      expect(reached).toEqual(["192.168.1.10"]);
    }),
  );

  it.effect("opens one IPv6 sender on a bridge and none on its port", () =>
    Effect.gen(function* () {
      const host = new FakeHost("linux");
      const bridges: LinuxBridges = { isolated: new Set(), ports: new Set(["eno1"]) };
      yield* withSession(
        fakeNetwork(
          host,
          () => ({
            br0: [entryOf("fe80::1", "IPv6", SLASH_64, 3), entryOf("fd00::1", "IPv6", SLASH_64, 3)],
            eno1: [entryOf("fe80::2", "IPv6", SLASH_64, 2)],
          }),
          { readBridges: () => Effect.succeed(bridges) },
        ),
        noHandlers,
        () => Effect.void,
      );
      expect(host.log.filter((line) => line.startsWith("v6 sender bind"))).toEqual([
        "v6 sender bind fe80::1%br0",
      ]);
    }),
  );

  it.effect("opens no sender on an isolated bridge", () =>
    Effect.gen(function* () {
      const host = new FakeHost("linux");
      const bridges: LinuxBridges = { isolated: new Set(["incusbr0"]), ports: new Set() };
      yield* withSession(
        fakeNetwork(host, () => ({ incusbr0: [entryOf("10.9.0.1", "IPv4", "255.255.255.0")] }), {
          readBridges: () => Effect.succeed(bridges),
        }),
        noHandlers,
        () => Effect.void,
      );
      expect(host.log.filter((line) => line.includes(" join "))).toEqual([]);
    }),
  );

  it.effect("sends from an address in each IPv4 subnet, whichever the system lists first", () =>
    Effect.gen(function* () {
      const host = new FakeHost("linux");
      const vias: Array<string> = [];
      yield* withSession(
        fakeNetwork(host, () => ({
          en0: [
            entryOf("169.254.3.4", "IPv4", "255.255.0.0"),
            entryOf("192.168.1.10", "IPv4", "255.255.255.0"),
          ],
        })),
        noHandlers,
        (session) =>
          session.broadcast((via) => {
            vias.push(via.address);
            return new Uint8Array([1]);
          }),
      );
      expect(host.log.filter((line) => line.startsWith("v4 sender bind")).toSorted()).toEqual([
        "v4 sender bind 169.254.3.4",
        "v4 sender bind 192.168.1.10",
      ]);
      expect(vias.toSorted()).toEqual(["169.254.3.4", "192.168.1.10"]);
    }),
  );

  it.effect("announces an IPv4 address added to an interface after start", () =>
    Effect.gen(function* () {
      const host = new FakeHost("linux");
      const first = entryOf("192.168.1.10", "IPv4", "255.255.255.0");
      let current: Interfaces = { en0: [first] };
      const heldSeen: Array<string> = [];
      yield* withSession(
        fakeNetwork(host, () => current),
        noHandlers,
        (session) =>
          Effect.gen(function* () {
            current = { en0: [first, entryOf("192.168.1.11", "IPv4", "255.255.255.0")] };
            yield* TestClock.adjust("10 seconds");
            yield* session.broadcast((via) => {
              heldSeen.push(`${via.held}`);
              return undefined;
            });
          }),
      );
      expect(heldSeen).toEqual(["192.168.1.11"]);
    }),
  );

  it.effect("logs a new failure episode for an interface that went away and came back", () =>
    Effect.gen(function* () {
      const host = new FakeHost("linux");
      host.failSenderBind("fe80::1", "EPERM", "EPERM");
      let current: Interfaces = EN0_ENTRIES;
      const warnings: Array<string> = [];
      const logger = Logger.make<unknown, void>(({ message }) => {
        if (`${message}`.includes("could not use")) warnings.push(`${message}`);
      });
      yield* withSession(
        fakeNetwork(host, () => current),
        noHandlers,
        () =>
          Effect.gen(function* () {
            current = {};
            yield* TestClock.adjust("10 seconds");
            current = EN0_ENTRIES;
            yield* TestClock.adjust("10 seconds");
          }),
      ).pipe(Effect.provide(Logger.layer([logger])));
      expect(warnings).toHaveLength(2);
    }),
  );

  it.effect("warns once while an interface refuses sends, and again after one went through", () =>
    Effect.gen(function* () {
      const host = new FakeHost("darwin");
      // What macOS answers a process that has no access to the local network.
      const refused = "EHOSTUNREACH";
      host.failSend("fe80::1", refused, refused, undefined, refused, refused);
      let current: Interfaces = EN0_ENTRIES;
      const warnings: Array<unknown> = [];
      const logger = Logger.make<unknown, void>(({ message, logLevel }) => {
        if (logLevel === "Warn") warnings.push(message);
      });
      const warning = [
        "Mesh discovery could not send on an interface",
        { address: "fe80::1%en0", code: refused },
      ];
      yield* withSession(
        fakeNetwork(host, () => current),
        noHandlers,
        (session) =>
          Effect.gen(function* () {
            const announce = session.broadcast(() => new Uint8Array([1]));
            yield* announce;
            yield* announce;
            expect(warnings).toEqual([warning]);
            yield* announce;
            yield* announce;
            expect(warnings).toEqual([warning, warning]);
            // Gone and back is a new episode, though no send went through between.
            current = {};
            yield* TestClock.adjust("10 seconds");
            current = EN0_ENTRIES;
            yield* TestClock.adjust("10 seconds");
            yield* announce;
            expect(warnings).toEqual([warning, warning, warning]);
          }),
      ).pipe(Effect.provide(Logger.layer([logger])));
    }),
  );
});

/** A link-local IPv6 interface of this host that the transport itself would use. */
const ipv6Host = () =>
  // The strictest platform list: a candidate may be passed over, never a bridge taken.
  realInterfaces(NodeOS.networkInterfaces(), "linux").find(
    (entry) => !entry.internal && entry.zone !== undefined && entry.address.startsWith("fe80:"),
  );

describe("UDP discovery transport over IPv6", () => {
  const host = ipv6Host();
  // Skipped, visibly, where this host has no IPv6 link the transport would use.
  it.live.skipIf(host === undefined)(
    "joins the group on a real socket, and reads a link-local datagram in the zone it arrived in",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          if (host === undefined) return yield* Effect.die("unreachable: skipped without a host");
          const platform = yield* HostProcess.Platform;
          const scope = scopedAddress(host, platform);
          const polls = yield* polledInterfaces(() =>
            Object.fromEntries(
              Object.entries(NodeOS.networkInterfaces()).filter(([name]) => name === host.name),
            ),
          );
          const sockets = realSockets();
          const joins: Array<string> = [];
          const { received } = yield* openWith({
            ...sockets.options,
            ...polls.options,
            createSocket: (socketOptions) => {
              const socket = sockets.options.createSocket(socketOptions);
              const add = socket.addMembership.bind(socket);
              socket.addMembership = (group, address) => {
                add(group, address);
                joins.push(`${group} ${address}`);
              };
              return socket;
            },
          });
          expect(joins).toContain(`${GROUP6} ${scope}`);
          // To the interface's own address, not the group: delivery of a group datagram is the host's policy, which macOS local network privacy and a firewall that denies inbound both refuse.
          yield* sendFrom(scope, scope, sockets.port("udp6"), "over v6");
          yield* sockets.caughtUp("udp6");
          yield* polls.synced;
          expect(yield* Queue.clear(received)).toEqual([{ text: "over v6", source: scope }]);
        }),
      ),
  );
});
