import * as NodeServices from "@effect/platform-node/NodeServices";
import { describe, expect, it } from "@effect/vitest";
import * as ConfigProvider from "effect/ConfigProvider";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Sink from "effect/Sink";
import * as Stream from "effect/Stream";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";

import { CloudManagedEndpointRuntime } from "../cloud/ManagedEndpointRuntime.ts";
import * as ServerConfig from "../config.ts";
import { DESKTOP_RENDERER_ORIGINS } from "../httpCors.ts";
import {
  admitsMeshOrigin,
  layer,
  machineHosts,
  MeshChannelOrigins,
  type MeshChannelKnownOrigins,
} from "./MeshChannelOrigins.ts";

const known: MeshChannelKnownOrigins = {
  hosts: new Set(["192.168.1.20", "fe80::1", "box", "box.local", "box.tail.ts.net"]),
  origins: new Set([...DESKTOP_RENDERER_ORIGINS, "https://app.t3.codes"]),
};

describe("admitsMeshOrigin", () => {
  it.each([
    "http://localhost:3773",
    "http://127.0.0.1",
    "http://127.9.9.9:1",
    "http://[::1]:3773",
    "http://192.168.1.20:80",
    "http://[fe80::1]:3773",
    "http://BOX:3773",
    "https://box.local",
    "http://box.tail.ts.net.:3773",
    "t3code://app",
    "https://app.t3.codes",
  ])("admits %s", (origin) => {
    expect(admitsMeshOrigin(origin, known)).toBe(true);
  });

  it.each([
    "null",
    "file://",
    "http://attacker.example",
    "http://box.attacker.example",
    "http://192.168.1.21",
    "https://nightly.app.t3.codes",
    // The trusted origins are whole origins: another port or scheme is another origin.
    "http://app.t3.codes",
    "t3code://other",
    "ftp://box",
    "not an origin",
  ])("refuses %s", (origin) => {
    expect(admitsMeshOrigin(origin, known)).toBe(false);
  });
});

describe("machineHosts", () => {
  it("lists every interface address, the host name and its .local name", () => {
    const hosts = machineHosts(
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
            address: "192.168.1.20",
            netmask: "255.255.255.0",
            family: "IPv4",
            mac: "aa:bb:cc:dd:ee:ff",
            internal: false,
            cidr: "192.168.1.20/24",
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
      "Box",
    );
    expect(hosts.toSorted()).toEqual(
      ["127.0.0.1", "192.168.1.20", "fe80::1", "box", "box.local"].toSorted(),
    );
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
  readonly connectHostname: string | null;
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
          inspectConnector: Effect.succeed({
            pid: 1,
            readyConnections: 1,
            hostname: options.connectHostname,
            origin: null,
            protocol: "http2",
          }),
        }),
        Layer.succeed(ChildProcessSpawner.ChildProcessSpawner, options.spawner),
        ConfigProvider.layer(ConfigProvider.fromEnv({ env: options.env ?? {} })),
      ),
    ),
  );

const admits = (origin: string) =>
  Effect.flatMap(MeshChannelOrigins, (origins) => origins.known).pipe(
    Effect.map((current) => admitsMeshOrigin(origin, current)),
  );

describe("the server's origins", () => {
  it.effect("add its T3 Connect address, tailnet name, trusted origins and hosted app", () =>
    Effect.gen(function* () {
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

  it.effect("name no tailnet where Tailscale cannot run", () =>
    Effect.gen(function* () {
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
});
