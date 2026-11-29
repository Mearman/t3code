// @effect-diagnostics nodeBuiltinImport:off
import * as NodeHttp from "node:http";
import * as NodeFS from "node:fs";
import * as NodeNet from "node:net";
import * as NodePath from "node:path";
import * as NodeOS from "node:os";

import * as NodeServices from "@effect/platform-node/NodeServices";
import { describe, expect, it, afterEach } from "@effect/vitest";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as Effect from "effect/Effect";
import { HttpServer } from "effect/http";
import * as Layer from "effect/Layer";
import * as Logger from "effect/Logger";
import * as NetAddress from "effect/net/NetAddress";
import * as TestClock from "effect/testing/TestClock";

import { formatHostForUrl } from "@t3tools/shared/hostClassification";
import * as EnvironmentAuth from "./auth/EnvironmentAuth.ts";
import * as ServerConfig from "./config.ts";
import {
  acceptsPrivateNetworkConnection,
  closeNonPrivateNetworkConnections,
  defaultPrivateNetworkHost,
  headlessServeOutput,
  loopbackUrlHostForAddress,
  resolveHeadlessConnectionString,
  Ipv6FlagsPath,
  readHostNetworkFacts,
  resolveConfiguredLocalOrigin,
  resolveDefaultPrivateNetworkHost,
  resolveLocalOrigin,
  UNIQUE_LOCAL_SETTLE_TIMEOUT,
} from "./startupAccess.ts";

const createdDirectories: Array<string> = [];
/** A fresh temporary directory, removed after the test that made it. */
const tempDir = (prefix: string) => {
  const directory = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), prefix));
  createdDirectories.push(directory);
  return directory;
};
afterEach(() => {
  for (const directory of createdDirectories.splice(0)) {
    NodeFS.rmSync(directory, { recursive: true, force: true });
  }
});

const ipv4 = (address: string, internal = false): NodeOS.NetworkInterfaceInfo => ({
  address,
  netmask: "255.255.255.0",
  family: "IPv4",
  mac: "00:00:00:00:00:00",
  internal,
  cidr: `${address}/24`,
});

it("resolves wildcard hosts to a concrete external interface when one is available", () => {
  const connectionString = resolveHeadlessConnectionString("0.0.0.0", 3773, {
    interfaces: { en0: [ipv4("192.168.1.42")], lo0: [ipv4("127.0.0.1", true)] },
    platform: "linux",
  });

  expect(connectionString).toBe("http://192.168.1.42:3773");
});

it("skips public and container addresses for a private-network listener", () => {
  const interfaces = {
    eth0: [ipv4("203.0.113.7")],
    docker0: [ipv4("172.17.0.1")],
    bridge200: [ipv4("192.168.64.1")],
    eth1: [ipv4("10.0.0.5")],
  };

  expect(resolveHeadlessConnectionString("0.0.0.0", 3773, { interfaces, platform: "linux" })).toBe(
    "http://203.0.113.7:3773",
  );
  expect(
    resolveHeadlessConnectionString("0.0.0.0", 3773, {
      interfaces,
      privateNetworkOnly: true,
      platform: "linux",
    }),
  ).toBe("http://10.0.0.5:3773");
  expect(
    resolveHeadlessConnectionString("0.0.0.0", 3773, {
      interfaces: { eth0: [ipv4("203.0.113.7")] },
      privateNetworkOnly: true,
      platform: "linux",
    }),
  ).toBe("http://127.0.0.1:3773");
});

it("names the bound loopback address instead of localhost", () => {
  const options = { interfaces: {}, platform: "linux" as const };
  expect(resolveHeadlessConnectionString(undefined, 3773, options)).toBe("http://127.0.0.1:3773");
  expect(resolveHeadlessConnectionString("::", 3773, options)).toBe("http://[::1]:3773");
  expect(resolveLocalOrigin(undefined, 3773)).toBe("http://127.0.0.1:3773");
  expect(resolveLocalOrigin("0.0.0.0", 3773)).toBe("http://127.0.0.1:3773");
  expect(resolveLocalOrigin("[::]", 3773)).toBe("http://[::1]:3773");
  expect(resolveLocalOrigin("192.168.1.42", 3773)).toBe("http://192.168.1.42:3773");
});

it("prefers a LAN address over a tailnet one for a private-network pairing URL", () => {
  expect(
    resolveHeadlessConnectionString("0.0.0.0", 3773, {
      interfaces: { tailscale0: [ipv4("100.101.102.103")], en0: [ipv4("192.168.1.42")] },
      privateNetworkOnly: true,
      platform: "linux",
    }),
  ).toBe("http://192.168.1.42:3773");
});

it("skips Windows VirtualBox and VMware host-only adapters for a private-network listener", () => {
  expect(
    resolveHeadlessConnectionString("0.0.0.0", 3773, {
      interfaces: {
        "VirtualBox Host-Only Network": [{ ...ipv4("192.168.56.1"), mac: "0a:00:27:00:00:0a" }],
        "VMware Network Adapter VMnet8": [{ ...ipv4("192.168.159.1"), mac: "00:50:56:c0:00:08" }],
        "Wi-Fi": [{ ...ipv4("192.168.1.20"), mac: "3c:22:fb:12:34:56" }],
      },
      privateNetworkOnly: true,
      platform: "win32",
    }),
  ).toBe("http://192.168.1.20:3773");
});

it("skips NixOS container and systemd-nspawn veths for a private-network pairing URL", () => {
  expect(
    resolveHeadlessConnectionString("0.0.0.0", 3773, {
      interfaces: { "ve-jellyfin": [ipv4("192.168.53.193")], eth0: [ipv4("192.168.0.18")] },
      privateNetworkOnly: true,
      platform: "linux",
    }),
  ).toBe("http://192.168.0.18:3773");
});

it("targets the bound interface when the listener binds a specific address", () => {
  const hostFor = (ip: string) =>
    loopbackUrlHostForAddress(NetAddress.inetAddressFromIpStringUnsafe(ip, 3773));

  expect(hostFor("0.0.0.0")).toBe("127.0.0.1");
  expect(hostFor("::")).toBe("127.0.0.1");
  expect(hostFor("::1")).toBe("[::1]");
  expect(hostFor("127.0.0.1")).toBe("127.0.0.1");
  expect(hostFor("127.0.0.2")).toBe("127.0.0.2");
  expect(hostFor("100.101.102.103")).toBe("100.101.102.103");
});

describe("acceptsPrivateNetworkConnection", () => {
  const accepts = (localAddress: string | undefined, remoteAddress: string | undefined) =>
    acceptsPrivateNetworkConnection({ localAddress, remoteAddress });

  it("serves loopback, LAN, and tailnet clients", () => {
    expect(accepts("127.0.0.1", "127.0.0.1")).toBe(true);
    expect(accepts("::ffff:192.168.1.20", "::ffff:192.168.1.31")).toBe(true);
    expect(accepts("100.101.102.103", "100.90.1.2")).toBe(true);
  });

  it("serves IPv6 loopback and unique-local peers, and only those", () => {
    expect(accepts("::1", "::1")).toBe(true);
    expect(accepts("fd00:1::10", "fd00:1::31")).toBe(true);
    expect(accepts("fc00:1::10", "fdaa:2::31")).toBe(true);
    expect(accepts("fd00:1::10", "2001:db8::7")).toBe(false);
    expect(accepts("2001:db8::10", "fd00:1::31")).toBe(false);
    expect(accepts("fe80::1", "fe80::2")).toBe(false);
    expect(accepts("fd00:1::10", undefined)).toBe(false);
  });

  it("refuses an IPv4 peer in mapped form unless it is private, as a `::` listener sees it", () => {
    expect(accepts("::ffff:192.168.1.20", "::ffff:203.0.113.7")).toBe(false);
    expect(accepts("::ffff:192.168.1.20", "::ffff:169.254.1.2")).toBe(false);
    expect(accepts("::ffff:203.0.113.7", "::ffff:192.168.1.31")).toBe(false);
    expect(accepts("::ffff:192.168.1.20", "::ffff:192.168.1.31")).toBe(true);
  });

  it("closes connections from or to a public address", () => {
    // A cloud VM's public address is NATed to a private interface address.
    expect(accepts("172.31.4.10", "203.0.113.7")).toBe(false);
    expect(accepts("203.0.113.7", "192.168.1.31")).toBe(false);
    expect(accepts("169.254.10.1", "169.254.10.2")).toBe(false);
    expect(accepts(undefined, "192.168.1.31")).toBe(false);
  });
});

describe("defaultPrivateNetworkHost", () => {
  const v6 = (address: string, internal = false): NodeOS.NetworkInterfaceInfo => ({
    address,
    netmask: "ffff:ffff:ffff:ffff::",
    family: "IPv6",
    mac: "aa:bb:cc:dd:ee:ff",
    internal,
    cidr: `${address}/64`,
    scopeid: 0,
  });

  it("binds the IPv6 wildcard only where a real interface holds a stable unique-local address", () => {
    const lan = ipv4("192.168.1.10");
    const bind = (interfaces: Record<string, NodeOS.NetworkInterfaceInfo[]>) =>
      defaultPrivateNetworkHost(interfaces, "linux");
    expect(bind({ en0: [lan, v6("fd00:1::10")] })).toBe("::");
    expect(bind({ en0: [lan, v6("fc00:1::10")] })).toBe("::");
    // Link-local only, global only, or both: a `::` listener would take TCP from the internet.
    expect(bind({ en0: [lan, v6("fe80::1"), v6("2001:db8::10")] })).toBe("0.0.0.0");
    expect(bind({ en0: [lan], awdl0: [v6("fe80::a")] })).toBe("0.0.0.0");
    expect(bind({ en0: [lan], docker0: [v6("fe80::42")] })).toBe("0.0.0.0");
    // A unique-local address that only a tunnel, a container network or loopback holds.
    expect(bind({ en0: [lan], tun0: [v6("fd00:9::1")] })).toBe("0.0.0.0");
    expect(bind({ en0: [lan], docker0: [v6("fd00:9::1")] })).toBe("0.0.0.0");
    expect(bind({ lo: [ipv4("127.0.0.1", true), v6("fd00:9::1", true)] })).toBe("0.0.0.0");
    // A temporary or deprecated one is not stable.
    expect(
      defaultPrivateNetworkHost(
        { en0: [lan, v6("fd00:1::aaaa")] },
        "linux",
        new Set(["fd00:1:0:0:0:0:0:aaaa"]),
      ),
    ).toBe("0.0.0.0");
  });

  it("keeps a service started on `::` at the IPv4 loopback origin", () => {
    expect(resolveLocalOrigin("::", 3773, true)).toBe("http://127.0.0.1:3773");
    // An explicit `::` bind is not the service default, and keeps its IPv6 origin.
    expect(resolveLocalOrigin("::", 3773)).toBe("http://[::1]:3773");
  });

  it("never names a unique-local address that a 0.0.0.0 listener refuses", () => {
    const interfaces = { en0: [ipv4("192.168.1.10"), v6("fd00:1::10")] };
    const only: Parameters<typeof resolveHeadlessConnectionString>[2] = {
      interfaces: { en0: [v6("fd00:1::10")] },
      platform: "linux",
      privateNetworkOnly: true,
    };
    expect(resolveHeadlessConnectionString("0.0.0.0", 3773, only)).toBe("http://127.0.0.1:3773");
    expect(resolveHeadlessConnectionString("::", 3773, only)).toBe("http://[fd00:1::10]:3773");
    expect(resolveHeadlessConnectionString("[::]", 3773, only)).toBe("http://[fd00:1::10]:3773");
    // A LAN IPv4 address is still preferred when there is one.
    expect(resolveHeadlessConnectionString("::", 3773, { ...only, interfaces })).toBe(
      "http://192.168.1.10:3773",
    );
  });

  it("never names a link-local address, which needs a zone, for an explicit wildcard bind", () => {
    const interfaces = { en0: [v6("fe80::1")] };
    for (const host of ["0.0.0.0", "::", "::0", "0:0:0:0:0:0:0:0", "[::]", "::ffff:0.0.0.0"]) {
      expect(
        resolveHeadlessConnectionString(host, 3773, { interfaces, platform: "linux" }),
      ).toMatch(/^http:\/\/(127\.0\.0\.1|\[::1\]):3773$/u);
    }
    // A global address is named only for a listener that takes IPv6 peers.
    const global = { en0: [v6("fe80::1"), v6("2001:db8::10")] };
    expect(
      resolveHeadlessConnectionString("::", 3773, { interfaces: global, platform: "linux" }),
    ).toBe("http://[2001:db8::10]:3773");
    expect(
      resolveHeadlessConnectionString("0.0.0.0", 3773, { interfaces: global, platform: "linux" }),
    ).toBe("http://127.0.0.1:3773");
  });

  it("gives a zoned explicit bind a URL that parses, dropping the zone a URL cannot carry", () => {
    const text = resolveHeadlessConnectionString("fe80::1%eth0", 3773, {
      interfaces: {},
      platform: "linux",
    });
    expect(text).toBe("http://[fe80::1]:3773");
    expect(new URL(text).port).toBe("3773");
    expect(formatHostForUrl("fe80::1%eth0")).toBe("[fe80::1]");
  });

  it("treats the unspecified IPv6 address in any spelling as a wildcard bind", () => {
    for (const host of ["::0", "0:0:0:0:0:0:0:0", "[::0]", "::ffff:0.0.0.0", "::ffff:0:0"]) {
      expect(resolveLocalOrigin(host, 3773)).toMatch(/^http:\/\/(127\.0\.0\.1|\[::1\]):3773$/u);
    }
    expect(resolveLocalOrigin("::0", 3773)).toBe("http://[::1]:3773");
    expect(resolveLocalOrigin("fe80::1", 3773)).toBe("http://[fe80::1]:3773");
  });

  it("treats an isolated bridge or a bridge port as no network for the bind and the string", () => {
    const interfaces = { en0: [ipv4("192.168.1.10")], mybr0: [v6("fd42::1")] };
    const bridges = { isolated: new Set(["mybr0"]), ports: new Set<string>() };
    expect(defaultPrivateNetworkHost(interfaces, "linux")).toBe("::");
    expect(defaultPrivateNetworkHost(interfaces, "linux", new Set(), bridges)).toBe("0.0.0.0");
    const portOf = { en0: [ipv4("192.168.1.10")], eno1: [v6("fd42::2")] };
    const ports = { isolated: new Set<string>(), ports: new Set(["eno1"]) };
    expect(defaultPrivateNetworkHost(portOf, "linux", new Set(), ports)).toBe("0.0.0.0");
    expect(
      resolveHeadlessConnectionString("::", 3773, {
        interfaces: { mybr0: [v6("fd42::1")] },
        platform: "linux",
        privateNetworkOnly: true,
        bridges,
      }),
    ).toBe("http://[::1]:3773");
  });

  it("skips tunnels, container networks and unstable addresses for the connection string", () => {
    const interfaces = {
      utun4: [{ ...v6("fd7a:115c:a1e0::1"), mac: "00:00:00:00:00:00" }],
      docker0: [v6("fd00:9::1")],
      en0: [v6("fd00:1::aaaa"), v6("fd00:1::10")],
    };
    expect(
      resolveHeadlessConnectionString("::", 3773, {
        interfaces,
        platform: "linux",
        privateNetworkOnly: true,
        unstableIpv6: new Set(["fd00:1:0:0:0:0:0:aaaa"]),
      }),
    ).toBe("http://[fd00:1::10]:3773");
  });

  it("gives an IPv6-only private host a unique-local address in its connection string", () => {
    const interfaces = { en0: [v6("fd00:1::10"), v6("2001:db8::10")] };
    expect(
      resolveHeadlessConnectionString("::", 3773, {
        interfaces,
        platform: "linux",
        privateNetworkOnly: true,
      }),
    ).toBe("http://[fd00:1::10]:3773");
    expect(
      resolveHeadlessConnectionString("::", 3773, {
        interfaces: { en0: [v6("2001:db8::10")] },
        platform: "linux",
        privateNetworkOnly: true,
      }),
    ).toBe("http://[::1]:3773");
  });
});

describe("the service's local origin", () => {
  it("is the IPv4 loopback for a service default and the bound address otherwise", () => {
    expect(resolveConfiguredLocalOrigin({ host: "::", port: 3773, privateNetworkOnly: true })).toBe(
      "http://127.0.0.1:3773",
    );
    expect(resolveConfiguredLocalOrigin({ host: "::", port: 3773 })).toBe("http://[::1]:3773");
    expect(resolveConfiguredLocalOrigin({ host: "192.168.1.5", port: 3773 })).toBe(
      "http://192.168.1.5:3773",
    );
  });
});

const flagsFileSystem = (read: () => string, isolatedBridges: ReadonlyArray<string> = []) =>
  FileSystem.makeNoop({
    exists: (path) =>
      Effect.succeed(isolatedBridges.some((name) => path === `/sys/class/net/${name}/bridge`)),
    readDirectory: () => Effect.succeed([]),
    readFileString: (path) =>
      path === "/proc/net/if_inet6" ? Effect.sync(read) : Effect.fail(new Error("absent") as never),
  });

const ulaEntry = (flags: string) => `fd000001000000000000000000000010 02 40 00 ${flags} en0`;

describe("resolveDefaultPrivateNetworkHost", () => {
  const ula = {
    address: "fd00:1::10",
    netmask: "ffff:ffff:ffff:ffff::",
    family: "IPv6" as const,
    mac: "aa:bb:cc:dd:ee:ff",
    internal: false,
    cidr: "fd00:1::10/64",
    scopeid: 0,
  };
  const decide = (read: () => string, platform: NodeJS.Platform = "linux") =>
    resolveDefaultPrivateNetworkHost().pipe(
      Effect.provideService(HostProcess.Platform, platform),
      Effect.provideService(HostProcess.NetworkInterfaces, () => ({ en0: [ula] })),
      Effect.provideService(FileSystem.FileSystem, flagsFileSystem(read)),
    );

  it.effect("polls once a second while an address is tentative, then binds ::", () =>
    Effect.scoped(
      Effect.gen(function* () {
        // Each poll reads the flags twice (unstable, then tentative); settled from the fourth.
        let reads = 0;
        const read = () => ulaEntry(++reads <= 6 ? "40" : "00");
        const fiber = yield* Effect.forkScoped(decide(read));
        yield* Effect.yieldNow;
        // Without a sleep between polls it would already be done.
        expect(fiber.pollUnsafe()).toBeUndefined();
        expect(reads).toBe(2);
        yield* TestClock.adjust("1 second");
        expect(fiber.pollUnsafe()).toBeUndefined();
        expect(reads).toBe(4);
        yield* TestClock.adjust("1 second");
        expect(fiber.pollUnsafe()).toBeUndefined();
        expect(reads).toBe(6);
        yield* TestClock.adjust("1 second");
        expect(yield* Fiber.join(fiber)).toBe("::");
      }),
    ),
  );

  it.effect("reads the interfaces afresh on every poll", () =>
    Effect.scoped(
      Effect.gen(function* () {
        let interfaceReads = 0;
        // The address is there and tentative on the first read, and gone on the next.
        const fiber = yield* Effect.forkScoped(
          resolveDefaultPrivateNetworkHost().pipe(
            Effect.provideService(HostProcess.Platform, "linux"),
            Effect.provideService(HostProcess.NetworkInterfaces, () =>
              ++interfaceReads === 1 ? { en0: [ula] } : {},
            ),
            Effect.provideService(
              FileSystem.FileSystem,
              flagsFileSystem(() => ulaEntry("40")),
            ),
          ),
        );
        yield* Effect.yieldNow;
        yield* TestClock.adjust("2 seconds");
        // It stopped waiting as soon as the address was gone, not after the full timeout.
        expect(yield* Fiber.join(fiber)).toBe("0.0.0.0");
        expect(interfaceReads).toBeGreaterThanOrEqual(2);
      }),
    ),
  );

  it.effect("does not wait for an address that failed duplicate-address detection", () =>
    Effect.gen(function* () {
      const messages: Array<string> = [];
      const logger = Logger.make<unknown, void>(({ message }) => {
        messages.push(JSON.stringify(message));
      });
      // Linux keeps the tentative flag on a failed address: 0x48 and 0xc8.
      for (const flags of ["48", "c8"]) {
        // No clock is advanced, so a wait would never finish.
        const host = yield* decide(() => ulaEntry(flags)).pipe(
          Effect.provide(Logger.layer([logger])),
        );
        expect(host).toBe("0.0.0.0");
      }
      expect(messages.join()).toContain(
        "no real interface holds a stable unique-local IPv6 address",
      );
      expect(messages.join()).not.toContain("still in duplicate-address detection");
    }),
  );

  it.effect("does not count an isolated bridge's address, and chooses from the bridge facts", () =>
    Effect.gen(function* () {
      const host = yield* resolveDefaultPrivateNetworkHost().pipe(
        Effect.provideService(HostProcess.Platform, "linux"),
        Effect.provideService(HostProcess.NetworkInterfaces, () => ({ mybr0: [ula] })),
        Effect.provideService(
          FileSystem.FileSystem,
          flagsFileSystem(() => ulaEntry("00"), ["mybr0"]),
        ),
      );
      expect(host).toBe("0.0.0.0");
    }),
  );

  it.effect("gives up after the named timeout and says why", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const messages: Array<string> = [];
        const logger = Logger.make<unknown, void>(({ message }) => {
          messages.push(JSON.stringify(message));
        });
        const fiber = yield* Effect.forkScoped(
          decide(() => ulaEntry("40")).pipe(Effect.provide(Logger.layer([logger]))),
        );
        yield* TestClock.adjust(UNIQUE_LOCAL_SETTLE_TIMEOUT);
        yield* TestClock.adjust("2 seconds");
        expect(yield* Fiber.join(fiber)).toBe("0.0.0.0");
        expect(messages.join()).toContain("Listening on every IPv4 interface only");
      }),
    ),
  );

  it.effect("does not wait where nothing is tentative, and logs the decision", () =>
    Effect.gen(function* () {
      const messages: Array<string> = [];
      const logger = Logger.make<unknown, void>(({ message }) => {
        messages.push(JSON.stringify(message));
      });
      // A deprecated address is unstable but not settling: no wait.
      const host = yield* decide(() => ulaEntry("20")).pipe(Effect.provide(Logger.layer([logger])));
      expect(host).toBe("0.0.0.0");
      expect(messages.join()).toContain("Listening on every IPv4 interface only");
      const wide = yield* decide(() => ulaEntry("00")).pipe(Effect.provide(Logger.layer([logger])));
      expect(wide).toBe("::");
      expect(messages.join()).toContain("Listening on every IPv4 and IPv6 interface");
    }),
  );

  it.effect("does not wait on a platform that cannot say what is tentative", () =>
    Effect.gen(function* () {
      expect(yield* decide(() => ulaEntry("40"), "darwin")).toBe("::");
    }),
  );
});

describe("readHostNetworkFacts", () => {
  it.effect("reads the interfaces and the kernel's flags through the seams, on Linux only", () =>
    Effect.gen(function* () {
      const facts = (platform: NodeJS.Platform) =>
        readHostNetworkFacts().pipe(
          Effect.provideService(HostProcess.Platform, platform),
          Effect.provideService(HostProcess.NetworkInterfaces, () => ({ lo0: [] })),
          Effect.provideService(
            FileSystem.FileSystem,
            flagsFileSystem(() => ulaEntry("01")),
          ),
        );
      expect([...(yield* facts("linux")).unstableIpv6]).toEqual(["fd00:1:0:0:0:0:0:10"]);
      expect([...(yield* facts("darwin")).unstableIpv6]).toEqual([]);
      expect(Object.keys((yield* facts("linux")).interfaces)).toEqual(["lo0"]);
      const bridged = (yield* readHostNetworkFacts().pipe(
        Effect.provideService(HostProcess.Platform, "linux"),
        Effect.provideService(HostProcess.NetworkInterfaces, () => ({ mybr0: [] })),
        Effect.provideService(
          FileSystem.FileSystem,
          flagsFileSystem(() => ulaEntry("00"), ["mybr0"]),
        ),
      )).bridges;
      expect([...bridged.isolated]).toEqual(["mybr0"]);
    }),
  );
});

describe("a real :: listener", () => {
  const bindsIpv6 = (() => {
    try {
      return Object.values(NodeOS.networkInterfaces()).some((entries) =>
        entries?.some((entry) => entry.family === "IPv6"),
      );
    } catch {
      return false;
    }
  })();

  it.live.skipIf(!bindsIpv6)("takes an IPv4 client as a mapped address the gate accepts", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const seen = yield* Deferred.make<{
          local: string | undefined;
          remote: string | undefined;
        }>();
        const server = NodeNet.createServer((socket) => {
          Deferred.doneUnsafe(
            seen,
            Effect.succeed({ local: socket.localAddress, remote: socket.remoteAddress }),
          );
          socket.end();
        });
        yield* Effect.addFinalizer(() => Effect.sync(() => server.close()));
        const port = yield* Effect.callback<number, Error>((resume) => {
          server.once("error", (error) => resume(Effect.fail(error)));
          server.listen(0, "::", () =>
            resume(Effect.succeed((server.address() as NodeNet.AddressInfo).port)),
          );
        });
        yield* Effect.callback<void>((resume) => {
          const client = NodeNet.connect(port, "127.0.0.1", () => client.end());
          client.on("close", () => resume(Effect.void));
          client.on("error", () => resume(Effect.void));
        });
        const connection = yield* Deferred.await(seen);
        expect(connection.remote).toBe("::ffff:127.0.0.1");
        expect(
          acceptsPrivateNetworkConnection({
            localAddress: connection.local,
            remoteAddress: connection.remote,
          }),
        ).toBe(true);
      }),
    ),
  );
});

describe("closeNonPrivateNetworkConnections", () => {
  it.effect("logs the local and remote address of a connection it closes", () =>
    Effect.gen(function* () {
      const warnings: Array<Logger.Options<unknown>> = [];
      const server = NodeHttp.createServer();
      yield* closeNonPrivateNetworkConnections(server).pipe(
        Effect.provide(
          Logger.layer([Logger.make((entry) => warnings.push(entry))], {
            mergeWithExisting: false,
          }),
        ),
      );

      // An unconnected socket: Node reports neither address.
      const socket = new NodeNet.Socket();
      server.emit("connection", socket);

      expect(socket.destroyed).toBe(true);
      expect(warnings.map((entry) => entry.logLevel)).toEqual(["Warn"]);
      const line = Logger.formatLogFmt.log(warnings[0]!);
      expect(line).toMatch(/localAddress\W+undefined/);
      expect(line).toMatch(/remoteAddress\W+undefined/);
    }),
  );

  it.effect("logs a flood of closed connections at most once a minute, with a count", () =>
    Effect.gen(function* () {
      const warnings: Array<Logger.Options<unknown>> = [];
      const server = NodeHttp.createServer();
      yield* closeNonPrivateNetworkConnections(server).pipe(
        Effect.provide(
          Logger.layer([Logger.make((entry) => warnings.push(entry))], {
            mergeWithExisting: false,
          }),
        ),
      );
      const sockets = Array.from({ length: 1000 }, () => new NodeNet.Socket());
      for (const socket of sockets) server.emit("connection", socket);
      yield* TestClock.adjust("1 minute");
      server.emit("connection", new NodeNet.Socket());

      expect(sockets.every((socket) => socket.destroyed)).toBe(true);
      expect(warnings).toHaveLength(2);
      expect(Logger.formatLogFmt.log(warnings[1]!)).toMatch(/closedSinceLastLog\W+999/);
    }),
  );
});

describe("headlessServeOutput", () => {
  const output = (serviceManaged: boolean, host?: string) =>
    Effect.gen(function* () {
      let issued = 0;
      const text = yield* headlessServeOutput({ serviceManaged }).pipe(
        Effect.provide(
          Layer.mergeAll(
            Layer.mock(EnvironmentAuth.EnvironmentAuth)({
              issueStartupPairingCredential: () =>
                Effect.sync(() => {
                  issued += 1;
                  return {
                    id: "startup",
                    credential: "FIXTURECODE1",
                    expiresAt: DateTime.makeUnsafe("2026-01-01T00:05:00Z"),
                  };
                }),
            }),
            Layer.mock(HttpServer.HttpServer)({
              address: NetAddress.inetAddressFromIpStringUnsafe("127.0.0.1", 3773),
            }),
            NodeServices.layer,
            Layer.effect(
              ServerConfig.ServerConfig,
              Effect.map(ServerConfig.ServerConfig, (config) =>
                host === undefined ? config : { ...config, host, privateNetworkOnly: true },
              ),
            ).pipe(
              Layer.provide(
                ServerConfig.layerTest(process.cwd(), { prefix: "t3code-startup-access-test-" }),
              ),
              Layer.provide(NodeServices.layer),
            ),
          ),
        ),
      );
      return { text, issued };
    });

  it.effect("prints pairing details for a server run in a terminal", () =>
    Effect.gen(function* () {
      const { text, issued } = yield* output(false);
      expect(issued).toBe(1);
      expect(text).toContain("Token: FIXTURECODE1");
      expect(text).toContain("#token=FIXTURECODE1");
    }),
  );

  it.effect("names a stable unique-local address, skipping the kernel's temporary one", () =>
    Effect.gen(function* () {
      const dir = tempDir("t3-serve-flags-");
      const flags = NodePath.join(dir, "if_inet6");
      NodeFS.writeFileSync(
        flags,
        [
          "fd00000100000000000000000000aaaa 02 40 00 01 en0",
          "fd000001000000000000000000000010 02 40 00 00 en0",
        ].join("\n"),
      );
      const entry = (address: string): NodeOS.NetworkInterfaceInfo => ({
        address,
        netmask: "ffff:ffff:ffff:ffff::",
        family: "IPv6",
        mac: "aa:bb:cc:dd:ee:ff",
        internal: false,
        cidr: `${address}/64`,
        scopeid: 0,
      });
      const { text } = yield* output(false, "::").pipe(
        Effect.provideService(Ipv6FlagsPath, flags),
        Effect.provideService(HostProcess.Platform, "linux"),
        Effect.provideService(HostProcess.NetworkInterfaces, () => ({
          en0: [entry("fd00:1::aaaa"), entry("fd00:1::10")],
        })),
      );
      expect(text).toContain("Connection string: http://[fd00:1::10]:3773");
    }),
  );

  it.effect("prints the address and the pair command for the background service", () =>
    Effect.gen(function* () {
      const { text, issued } = yield* output(true);
      expect(issued).toBe(0);
      expect(text).not.toContain("oken");
      expect(text).toBe(
        [
          "T3 Code server is ready.",
          "Connection string: http://127.0.0.1:3773",
          "Run `t3 pair` on this machine to connect a device.",
          "",
        ].join("\n"),
      );
    }),
  );
});
