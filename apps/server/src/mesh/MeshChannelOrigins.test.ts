// @effect-diagnostics nodeBuiltinImport:off - a real-time bound while the test clock is held.
import * as NodeTimers from "node:timers";

import * as NodeServices from "@effect/platform-node/NodeServices";
import { describe, expect, it } from "@effect/vitest";
import * as ConfigProvider from "effect/ConfigProvider";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Ref from "effect/Ref";
import * as Sink from "effect/Sink";
import * as Stream from "effect/Stream";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";
import * as TestClock from "effect/testing/TestClock";

import { CloudManagedEndpointRuntime } from "../cloud/ManagedEndpointRuntime.ts";
import * as ServerConfig from "../config.ts";
import { DESKTOP_RENDERER_ORIGINS } from "../httpCors.ts";
import {
  admitsMeshOrigin,
  canonicalHost,
  layer,
  machineNames,
  MeshChannelOrigins,
  type MeshChannelKnownOrigins,
  type MeshHandshakeArrival,
} from "./MeshChannelOrigins.ts";

const LAN = "192.168.1.20";
const OTHER_LAN = "10.0.0.5";
const known: MeshChannelKnownOrigins = {
  addresses: new Set(["127.0.0.1", "::1", LAN, OTHER_LAN, "fe80::1"]),
  names: new Set(["box", "box.local", "box.tail.ts.net", "box-1234.t3-connect.example"]),
  origins: new Set([...DESKTOP_RENDERER_ORIGINS, "https://app.t3.codes"]),
};

/** A browser on `peer` that dialled `host`, arriving on this machine's `local` address. */
const arrival = (
  host: string | undefined,
  local: string,
  peer: string,
  forwardedHost?: string,
): MeshHandshakeArrival => ({
  host,
  forwardedHost,
  localAddress: local,
  peerAddress: peer,
});
const fromLan = (host: string) => arrival(host, LAN, "192.168.1.77");
const fromLoopback = (host: string) => arrival(host, "127.0.0.1", "127.0.0.1");

describe("canonicalHost", () => {
  it.each([
    ["BOX", "box"],
    ["box.local.", "box.local"],
    ["box..", "box"],
    ["bücher.example", "xn--bcher-kva.example"],
    ["[::1]", "::1"],
    ["[FE80::1]", "fe80::1"],
    ["fe80::1%en0", "fe80::1"],
    ["[fe80::0:0:1]", "fe80::1"],
    ["::ffff:192.168.1.20", "192.168.1.20"],
    ["[::ffff:c0a8:114]", "192.168.1.20"],
    ["127.0.0.1", "127.0.0.1"],
  ])("canonicalises %s as %s", (raw, canonical) => {
    expect(canonicalHost(raw)).toBe(canonical);
  });

  it.each(["", ".", "[]", "%en0", "a b", "box/x"])("refuses %j", (raw) => {
    expect(canonicalHost(raw)).toBeUndefined();
  });
});

describe("machineNames", () => {
  it("lists interface addresses apart from the host name and its first label's .local name", () => {
    const names = machineNames(
      {
        lo: [
          {
            address: "127.0.0.1",
            netmask: "255.0.0.0",
            family: "IPv4",
            mac: "00:00:00:00:00:00",
            internal: true,
            cidr: "127.0.0.1/8",
          },
        ],
        en0: [
          {
            address: LAN,
            netmask: "255.255.255.0",
            family: "IPv4",
            mac: "aa:bb:cc:dd:ee:ff",
            internal: false,
            cidr: `${LAN}/24`,
          },
          {
            address: "fe80::1%en0",
            netmask: "ffff:ffff:ffff:ffff::",
            family: "IPv6",
            mac: "aa:bb:cc:dd:ee:ff",
            internal: false,
            cidr: "fe80::1/64",
            scopeid: 4,
          },
        ],
      },
      "Box.lan",
    );
    expect([...names.addresses].toSorted()).toEqual(["127.0.0.1", LAN, "fe80::1"].toSorted());
    expect([...names.names].toSorted()).toEqual(["box.lan", "box.local"].toSorted());
  });
});

describe("admitsMeshOrigin", () => {
  it.each<{ readonly name: string; readonly origin: string; readonly at: MeshHandshakeArrival }>([
    { name: "the desktop renderer", origin: "t3code://app", at: fromLan("anything") },
    { name: "the hosted app", origin: "https://app.t3.codes", at: fromLan(`${LAN}:3773`) },
    {
      name: "an address on that address",
      origin: `http://${LAN}:3773`,
      at: fromLan(`${LAN}:3773`),
    },
    { name: "an explicit default port", origin: `http://${LAN}:80`, at: fromLan(LAN) },
    { name: "an implicit default port", origin: `http://${LAN}`, at: fromLan(`${LAN}:80`) },
    {
      name: "an IPv6 address on that address",
      origin: "http://[fe80::1]:3773",
      at: arrival("[fe80::1]:3773", "fe80::1%en0", "fe80::77"),
    },
    {
      name: "localhost from a loopback peer",
      origin: "http://localhost:3773",
      at: fromLoopback("localhost:3773"),
    },
    {
      name: "127.0.0.1 from a loopback peer",
      origin: "http://127.0.0.1:3773",
      at: fromLoopback("127.0.0.1:3773"),
    },
    {
      name: "a loopback address from an IPv4-mapped loopback peer",
      origin: "http://127.0.0.1:3773",
      at: arrival("127.0.0.1:3773", "::ffff:127.0.0.1", "::ffff:127.0.0.1"),
    },
    { name: "the host name on an own address", origin: "http://BOX:3773", at: fromLan("box:3773") },
    {
      name: "the .local name on an own address",
      origin: "http://box.local.:3773",
      at: fromLan("box.local:3773"),
    },
    {
      name: "the tailnet name through Tailscale Serve",
      origin: "https://box.tail.ts.net",
      at: arrival("127.0.0.1:3773", "127.0.0.1", "127.0.0.1", "box.tail.ts.net"),
    },
    {
      name: "the T3 Connect name through its connector",
      origin: "https://box-1234.t3-connect.example",
      at: arrival("box-1234.t3-connect.example", "127.0.0.1", "127.0.0.1"),
    },
    {
      name: "the proxy's own entry, the last one forwarded",
      origin: "https://box.tail.ts.net",
      at: arrival("127.0.0.1:3773", "127.0.0.1", "127.0.0.1", "attacker.example, box.tail.ts.net"),
    },
  ])("admits $name", ({ origin, at }) => {
    expect(admitsMeshOrigin(origin, at, known)).toBe(true);
  });

  it.each<{ readonly name: string; readonly origin: string; readonly at: MeshHandshakeArrival }>([
    { name: "null", origin: "null", at: fromLan(LAN) },
    { name: "an empty host", origin: "http://", at: fromLan("") },
    // A host of dots canonicalises to empty, which a loopback test would otherwise admit.
    { name: "a host of one dot", origin: "http://.", at: fromLoopback(".") },
    { name: "a host of dots on a port", origin: "http://..:3773", at: fromLoopback("..:3773") },
    { name: "a file page", origin: "file://", at: fromLan(LAN) },
    {
      name: "a file origin naming a loopback host",
      origin: "file://127.0.0.1",
      at: fromLoopback("127.0.0.1"),
    },
    { name: "a non-http scheme", origin: `ftp://${LAN}`, at: fromLan(LAN) },
    { name: "an unparseable origin", origin: "not an origin", at: fromLan(LAN) },
    { name: "an Origin with a path", origin: `http://${LAN}:3773/x`, at: fromLan(`${LAN}:3773`) },
    { name: "an Origin with a query", origin: `http://${LAN}:3773?x`, at: fromLan(`${LAN}:3773`) },
    {
      name: "an Origin with a fragment",
      origin: `http://${LAN}:3773#x`,
      at: fromLan(`${LAN}:3773`),
    },
    { name: "an Origin with a user", origin: `http://u@${LAN}:3773`, at: fromLan(`${LAN}:3773`) },
    {
      name: "an Origin with a password alone",
      origin: `http://:pw@${LAN}:3773`,
      at: fromLan(`${LAN}:3773`),
    },
    { name: "a Host with a user", origin: `http://${LAN}:3773`, at: fromLan(`u@${LAN}:3773`) },
    {
      name: "a Host with a password alone",
      origin: `http://${LAN}:3773`,
      at: fromLan(`:pw@${LAN}:3773`),
    },
    { name: "a Host with a path", origin: `http://${LAN}:3773`, at: fromLan(`${LAN}:3773/x`) },
    { name: "a Host with a query", origin: `http://${LAN}:3773`, at: fromLan(`${LAN}:3773?x`) },
    { name: "a Host with a fragment", origin: `http://${LAN}:3773`, at: fromLan(`${LAN}:3773#x`) },
    // A loopback address is judged as loopback, by its peer, even though it is also an own address.
    {
      name: "a loopback address arriving on loopback from a peer elsewhere",
      origin: "http://127.0.0.1:3773",
      at: arrival("127.0.0.1:3773", "127.0.0.1", "192.168.1.77"),
    },
    // Rebinding: the attacker's name matches Host and arrives here, but is not a name this machine knows.
    {
      name: "an attacker's name re-pointed here",
      origin: "http://attacker.example:3773",
      at: fromLan("attacker.example:3773"),
    },
    {
      name: "a look-alike name",
      origin: "http://box.attacker.example",
      at: fromLan("box.attacker.example"),
    },
    {
      name: "another build's hosted app",
      origin: "https://nightly.app.t3.codes",
      at: fromLan("x"),
    },
    { name: "another port", origin: `http://${LAN}:5173`, at: fromLan(`${LAN}:3773`) },
    { name: "another scheme's default port", origin: `https://${LAN}`, at: fromLan(`${LAN}:80`) },
    {
      name: "another known host than the one dialled",
      origin: "http://box:3773",
      at: fromLan(`${LAN}:3773`),
    },
    { name: "no Host", origin: `http://${LAN}:3773`, at: arrival(undefined, LAN, "192.168.1.77") },
    {
      name: "a loopback Origin from a peer elsewhere",
      origin: "http://localhost:5173",
      at: arrival("localhost:5173", "127.0.0.1", "192.168.1.77"),
    },
    {
      name: "an address Origin that arrived on another local address",
      origin: `http://${LAN}:3773`,
      at: arrival(`${LAN}:3773`, OTHER_LAN, "10.0.0.9"),
    },
    {
      name: "a name Origin that arrived on an address that is not this machine's",
      origin: "http://box:3773",
      at: arrival("box:3773", "172.16.0.1", "172.16.0.9"),
    },
    {
      name: "a forwarded host from a peer that is not a loopback proxy",
      origin: "https://box.tail.ts.net",
      at: arrival(`${LAN}:3773`, LAN, "192.168.1.77", "box.tail.ts.net"),
    },
  ])("refuses $name", ({ origin, at }) => {
    expect(admitsMeshOrigin(origin, at, known)).toBe(false);
  });
});

const tailscaleStatus = (dnsName: string) =>
  ChildProcessSpawner.make(() =>
    Effect.succeed(
      ChildProcessSpawner.makeHandle({
        pid: ChildProcessSpawner.ProcessId(1),
        exitCode: Effect.succeed(ChildProcessSpawner.ExitCode(0)),
        isRunning: Effect.succeed(false),
        kill: () => Effect.void,
        unref: Effect.succeed(Effect.void),
        stdin: Sink.drain,
        stdout: Stream.make(
          new TextEncoder().encode(JSON.stringify({ Self: { DNSName: dnsName } })),
        ),
        stderr: Stream.empty,
        all: Stream.empty,
        getInputFd: () => Sink.drain,
        getOutputFd: () => Stream.empty,
      }),
    ),
  );

const serverLayer = (options: {
  readonly connectHostname: Effect.Effect<string | null> | string | null;
  readonly spawner: ChildProcessSpawner.ChildProcessSpawner["Service"];
  readonly env?: Record<string, string>;
}) =>
  layer.pipe(
    Layer.provide(
      Layer.mergeAll(
        Layer.effect(
          ServerConfig.ServerConfig,
          Effect.map(ServerConfig.ServerConfig, (config) => ({
            ...config,
            devUrl: new URL("http://localhost:5733"),
            devAllowedOrigins: ["http://dev.example:5733"],
          })),
        ).pipe(
          Layer.provide(ServerConfig.layerTest(process.cwd(), { prefix: "t3-mesh-origins-" })),
          Layer.provide(NodeServices.layer),
        ),
        Layer.mock(CloudManagedEndpointRuntime)({
          inspectConnector: Effect.map(
            Effect.isEffect(options.connectHostname)
              ? options.connectHostname
              : Effect.succeed(options.connectHostname),
            (hostname) => ({
              pid: 1,
              readyConnections: 1,
              hostname,
              origin: null,
              protocol: "http2",
            }),
          ),
        }),
        Layer.succeed(ChildProcessSpawner.ChildProcessSpawner, options.spawner),
        ConfigProvider.layer(ConfigProvider.fromEnv({ env: options.env ?? {} })),
      ),
    ),
  );

// Real time an admission may take: it never waits on a read, so this only bounds a broken one.
const ADMISSION_WITHIN_MS = 2_000;

/** `effect`, failing once `ms` of real time pass: a layer that waits on a read never finishes building. */
const withinRealTime = <A, E, R>(effect: Effect.Effect<A, E, R>, ms: number) =>
  Effect.raceFirst(
    effect,
    Effect.promise(
      () =>
        new Promise<never>((_, reject) =>
          // @effect-diagnostics-next-line globalTimers:off - real time while the test clock is held.
          NodeTimers.setTimeout(() => reject(new Error("It waited on a read.")), ms).unref(),
        ),
    ),
  );

/** Whether a page at `origin` that dialled its own host is admitted, arriving on loopback. */
const admits = (origin: string) =>
  Effect.flatMap(MeshChannelOrigins, (origins) => origins.known).pipe(
    Effect.raceFirst(
      Effect.promise(
        () =>
          new Promise<never>((_, reject) =>
            // @effect-diagnostics-next-line globalTimers:off - real time while the test clock is held.
            NodeTimers.setTimeout(
              () => reject(new Error("The admission waited on a read.")),
              ADMISSION_WITHIN_MS,
            ).unref(),
          ),
      ),
    ),
    Effect.map((current) => {
      const url = new URL(origin);
      return admitsMeshOrigin(
        origin,
        url.protocol === "https:"
          ? arrival("127.0.0.1:3773", "127.0.0.1", "127.0.0.1", url.host)
          : arrival(url.host, "127.0.0.1", "127.0.0.1"),
        current,
      );
    }),
  );

describe("the server's origins", () => {
  it.effect("add its T3 Connect address, tailnet name, trusted origins and hosted app", () =>
    Effect.gen(function* () {
      // The first reads run in the background; let them answer.
      yield* TestClock.adjust(Duration.millis(1));
      for (const origin of [
        "https://box-1234.t3-connect.example",
        "http://box.tail.ts.net:3773",
        "http://localhost:5733",
        "http://dev.example:5733",
        "t3code://app",
        "https://app.t3.codes",
      ]) {
        expect(yield* admits(origin), origin).toBe(true);
      }
      expect(yield* admits("https://nightly.app.t3.codes")).toBe(false);
      expect(yield* admits("http://dev.example:5734")).toBe(false);
    }).pipe(
      Effect.provide(
        serverLayer({
          connectHostname: "box-1234.t3-connect.example",
          spawner: tailscaleStatus("box.tail.ts.net."),
        }),
      ),
    ),
  );

  it.effect("admit a fork's hosted app by its configured URL", () =>
    Effect.gen(function* () {
      // The first reads run in the background; let them answer.
      yield* TestClock.adjust(Duration.millis(1));
      expect(yield* admits("https://fork.example")).toBe(true);
      expect(yield* admits("https://app.t3.codes")).toBe(false);
    }).pipe(
      Effect.provide(
        serverLayer({
          connectHostname: null,
          spawner: tailscaleStatus(""),
          env: { T3CODE_HOSTED_APP_URL: "https://fork.example" },
        }),
      ),
    ),
  );

  it.effect("read a failing tailnet name once per cache life, however many admissions ask", () =>
    Effect.gen(function* () {
      let spawned = 0;
      const failing = ChildProcessSpawner.make(() =>
        Effect.suspend(() => {
          spawned += 1;
          return Effect.die(new Error("ENOENT: tailscale"));
        }),
      );
      yield* Effect.gen(function* () {
        yield* TestClock.adjust(Duration.millis(1));
        for (let index = 0; index < 5; index += 1) {
          yield* admits("http://localhost:3773");
          yield* TestClock.adjust(Duration.millis(1));
        }
        expect(spawned).toBe(1);
      }).pipe(Effect.provide(serverLayer({ connectHostname: null, spawner: failing })));
    }),
  );

  it.effect("name no tailnet where Tailscale cannot run", () =>
    Effect.gen(function* () {
      // The first reads run in the background; let them answer.
      yield* TestClock.adjust(Duration.millis(1));
      const known = yield* Effect.flatMap(MeshChannelOrigins, (origins) => origins.known);
      expect([...known.names].toSorted()).toEqual([...machineNames().names].toSorted());
      expect(yield* admits("http://box.tail.ts.net")).toBe(false);
      expect(yield* admits("http://localhost:3773")).toBe(true);
    }).pipe(
      Effect.provide(
        serverLayer({
          connectHostname: null,
          spawner: ChildProcessSpawner.make(() => Effect.die(new Error("ENOENT: tailscale"))),
        }),
      ),
    ),
  );

  it.effect("never wait on a hung read, and serve the last names while one refreshes", () =>
    withinRealTime(
      Effect.gen(function* () {
        const connect = yield* Ref.make<string | null>("old.t3-connect.example");
        const hung = yield* Ref.make(false);
        const read = Effect.flatMap(Ref.get(hung), (isHung) =>
          isHung ? Effect.never : Ref.get(connect),
        );
        yield* Effect.gen(function* () {
          // The first read has not answered yet: admissions go on with the OS's names.
          expect(yield* admits("http://localhost:3773")).toBe(true);
          yield* TestClock.adjust(Duration.millis(1));
          expect(yield* admits("https://old.t3-connect.example")).toBe(true);
          // Every read from now on hangs: past the cache's life the last names still serve at once.
          yield* Ref.set(hung, true);
          yield* Ref.set(connect, "new.t3-connect.example");
          yield* TestClock.adjust(Duration.minutes(5));
          expect(yield* admits("https://old.t3-connect.example")).toBe(true);
          expect(yield* admits("http://localhost:3773")).toBe(true);
          // Let the refresh just started reach its read, so it hangs before reads answer again.
          yield* TestClock.adjust(Duration.millis(1));
          // A read that answers again replaces them.
          yield* Ref.set(hung, false);
          yield* TestClock.adjust(Duration.minutes(5));
          yield* admits("http://localhost:3773");
          yield* TestClock.adjust(Duration.millis(1));
          expect(yield* admits("https://new.t3-connect.example")).toBe(true);
          expect(yield* admits("https://old.t3-connect.example")).toBe(false);
        }).pipe(
          Effect.provide(
            serverLayer({
              connectHostname: read,
              spawner: ChildProcessSpawner.make(() => Effect.never),
            }),
          ),
        );
      }),
      ADMISSION_WITHIN_MS * 5,
    ),
  );
});
