// @effect-diagnostics nodeBuiltinImport:off - Raw clients speak to the route over sockets.
import * as NodeHttp from "node:http";
import * as NodeOS from "node:os";

import { NodeHttpServer } from "@effect/platform-node";
import { MESH_CHANNEL_ROUTE } from "@t3tools/contracts";
import {
  MESH_FEATURE_KEEPALIVE,
  MESH_FEATURE_WS_STREAMS,
  MESH_MAX_RECORD_BYTES,
  meshRecord,
} from "@t3tools/shared/mesh/channel";
import { generateMeshIdentityKeyPair } from "@t3tools/shared/mesh/identity";
import { MESH_KEEPALIVE_PAYLOAD_BYTES, MESH_STREAM_WINDOW_BYTES } from "@t3tools/shared/mesh/mux";
import { describe, expect, it } from "@effect/vitest";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as TestClock from "effect/testing/TestClock";
import { WebSocket } from "ws";

import { DESKTOP_RENDERER_ORIGINS } from "../httpCors.ts";
import { descriptorOf } from "../peer/PeerLinks.testkit.ts";
import {
  certified,
  closesWithin,
  MESH_TRANSPORTS,
  meshSettings,
  rawChannel,
  requestOver,
  serveMachine,
  withIdentity,
} from "./MeshChannel.testkit.ts";
import { machineHosts } from "./MeshChannelOrigins.ts";
import { MeshChannelLimits } from "./MeshChannelRoute.ts";
import {
  clientFrame,
  closeFrame,
  OPCODE,
  probeWebSocket,
  type WebSocketProbe,
} from "./MeshChannelWebSocket.testkit.ts";
import { MeshStreamSocket } from "./MeshStreamSocket.ts";

const box = descriptorOf("environment-box", "Box");
const DEFAULTS = MeshChannelLimits.defaultValue();
// Real time a closed connection has to show it is closed; deadlines run on the test clock.
const SETTLE_MS = 2_000;
// The bounds a deployment relies on, apart from the defaults so a looser default fails.
const PER_SOURCE_BOUND = 4;
const BURST_BOUND = 8;
const IDLE_BOUND = Duration.seconds(35);
// Room for a test that opens many channels from one source to test something else.
const ROOMY = {
  anonymous: {
    ...DEFAULTS.anonymous,
    maxOpen: 512,
    maxPerSource: 512,
    admissionBurst: 512,
  },
};

const machine = (
  options: Omit<
    Parameters<typeof serveMachine<never, never>>[0],
    "descriptor" | "proof" | "channel"
  > = {},
) =>
  Effect.gen(function* () {
    const identity = generateMeshIdentityKeyPair();
    const served = yield* serveMachine({
      descriptor: withIdentity(box, identity),
      proof: identity,
      channel: certified(identity, box.environmentId),
      ...options,
    });
    return { ...served, identity, port: Number(new URL(served.url).port) };
  });
type Machine = Effect.Success<ReturnType<typeof machine>>;

const openWs = (b: Machine, options: Parameters<typeof rawChannel>[3] = {}) =>
  rawChannel(b.url, b.identity, box.environmentId, { transport: "websocket", ...options });

const probe = (b: Machine, options: Omit<Parameters<typeof probeWebSocket>[1], "path">) =>
  Effect.promise(() => probeWebSocket(b.url, { path: MESH_CHANNEL_ROUTE, ...options }));

// The selected subprotocol is exactly `t3-mesh`, whichever header line it is.
const SELECTED_MESH = /\r\nsec-websocket-protocol: t3-mesh(\r\n|$)/u;

const statusOf = (raw: { readonly status: string | undefined }) =>
  raw.status === undefined ? 101 : Number(raw.status.split(" ")[1]);

/** Runs a test's body in its own scope with a test HTTP server. */
const live = <A, E, R>(effect: Effect.Effect<A, E, R>) =>
  Effect.scoped(effect).pipe(Effect.provide(NodeHttpServer.layerTest));

/** Opens `count` channels with `options`, each closed before the next, and counts those that opened. */
const opened = (b: Machine, count: number, options: Parameters<typeof rawChannel>[3] = {}) =>
  Effect.gen(function* () {
    let channels = 0;
    for (let index = 0; index < count; index += 1) {
      const raw = yield* openWs(b, options);
      if (raw.channel !== undefined) channels += 1;
      raw.socket.destroy();
      yield* Effect.promise(() => raw.closed);
    }
    return channels;
  });

describe("the handshake", () => {
  it.effect("selects t3-mesh alone, agrees features inside the handshake and never deflate", () =>
    live(
      Effect.gen(function* () {
        const b = yield* machine();
        const raw = yield* openWs(b, {
          headers: "Sec-WebSocket-Extensions: permessage-deflate; client_max_window_bits\r\n",
        });
        expect(raw.channel).toBeDefined();
        const head = (raw.head ?? "").toLowerCase();
        expect(head).toMatch(SELECTED_MESH);
        expect(head).not.toContain("sec-websocket-extensions");
        expect(raw.features).toBe(MESH_FEATURE_KEEPALIVE | MESH_FEATURE_WS_STREAMS);
      }),
    ),
  );

  it.effect.each([
    { name: "none", protocols: undefined },
    { name: "another protocol alone", protocols: "chat" },
    { name: "t3-mesh with another", protocols: "t3-mesh, chat" },
    { name: "t3-mesh twice", protocols: "t3-mesh, t3-mesh" },
    { name: "a ticket alone", protocols: "t3-mesh-ticket.abc" },
    { name: "two tickets", protocols: "t3-mesh, t3-mesh-ticket.abc, t3-mesh-ticket.def" },
    { name: "a ticket that is not base64url", protocols: "t3-mesh, t3-mesh-ticket.a+b" },
    { name: "an empty entry", protocols: "t3-mesh, " },
  ])("refuses $name as the subprotocols, before admission", ({ protocols }) =>
    live(
      Effect.gen(function* () {
        const b = yield* machine({
          limits: {
            anonymous: { ...DEFAULTS.anonymous, maxOpen: 1, maxPerSource: 1, admissionBurst: 1 },
          },
        });
        for (let index = 0; index < 3; index += 1) {
          expect((yield* probe(b, { protocols })).status).toBe(400);
        }
        // None of them held the one slot or spent the one admission.
        expect((yield* openWs(b)).channel).toBeDefined();
      }),
    ),
  );

  it.effect("takes a ticket offered as a second subprotocol, and never echoes it", () =>
    live(
      Effect.gen(function* () {
        const b = yield* machine();
        for (const protocols of [
          "t3-mesh-ticket.c2VjcmV0LXRpY2tldA, t3-mesh",
          "t3-mesh, t3-mesh-ticket.c2VjcmV0LXRpY2tldA",
        ]) {
          const raw = yield* openWs(b, { protocols });
          expect(raw.channel).toBeDefined();
          expect(raw.head).not.toContain("c2VjcmV0LXRpY2tldA");
          expect((raw.head ?? "").toLowerCase()).toMatch(SELECTED_MESH);
        }
      }),
    ),
  );

  it.effect("compresses nothing: a frame marked compressed is a framing violation", () =>
    live(
      Effect.gen(function* () {
        const b = yield* machine();
        const answered = yield* probe(b, {
          headers: "Sec-WebSocket-Extensions: permessage-deflate\r\n",
          frames: [clientFrame(0xc0 | OPCODE.binary, Uint8Array.of(0))],
        });
        expect(answered.head.toLowerCase()).not.toContain("sec-websocket-extensions");
        expect(answered.closeCode).toBe(1002);
      }),
    ),
  );
});

// Ported from the browser proof's strict fixture: the real route now answers each frame a browser never sends.
describe("frames", () => {
  const ONE_RECORD = MESH_MAX_RECORD_BYTES;
  it.effect.each<{
    readonly name: string;
    readonly frames: ReadonlyArray<Uint8Array>;
    readonly code: number;
  }>([
    {
      name: "an unmasked frame",
      frames: [clientFrame(0x80 | OPCODE.binary, Uint8Array.of(0), false)],
      code: 1002,
    },
    {
      name: "a text message",
      frames: [clientFrame(0x80 | OPCODE.text, Buffer.from("hello"))],
      code: 1003,
    },
    {
      // Every text message is refused alike, never judged as UTF-8 first.
      name: "a text message that is not UTF-8",
      frames: [clientFrame(0x80 | OPCODE.text, Uint8Array.of(0xff, 0xfe))],
      code: 1003,
    },
    {
      name: "reserved bits",
      frames: [clientFrame(0xc0 | OPCODE.binary, Uint8Array.of(0))],
      code: 1002,
    },
    { name: "an unknown opcode", frames: [clientFrame(0x83, Uint8Array.of(0))], code: 1002 },
    {
      name: "a fragmented control frame",
      frames: [clientFrame(OPCODE.ping, Uint8Array.of(0))],
      code: 1002,
    },
    {
      name: "a control frame over 125 bytes",
      frames: [clientFrame(0x80 | OPCODE.ping, new Uint8Array(126))],
      code: 1002,
    },
    {
      name: "a continuation with no message",
      frames: [clientFrame(0x80, Uint8Array.of(0))],
      code: 1002,
    },
    {
      name: "a new message inside a fragmented one",
      frames: [
        clientFrame(OPCODE.binary, Uint8Array.of(0)),
        clientFrame(0x80 | OPCODE.binary, Uint8Array.of(0)),
      ],
      code: 1002,
    },
    {
      name: "a message one byte over one record",
      frames: [clientFrame(0x82, new Uint8Array(ONE_RECORD + 1))],
      code: 1009,
    },
    {
      name: "a fragmented message one byte over one record",
      frames: [
        clientFrame(OPCODE.binary, new Uint8Array(ONE_RECORD)),
        clientFrame(0x80, Uint8Array.of(0)),
      ],
      code: 1009,
    },
    // Exactly one record is within the bound: read as records, an empty first record breaks the channel.
    {
      name: "a message of exactly one record that breaks the channel",
      frames: [clientFrame(0x82, new Uint8Array(ONE_RECORD))],
      code: 1008,
    },
  ])("closes $name with $code", ({ frames, code }) =>
    live(
      Effect.gen(function* () {
        const b = yield* machine();
        const answered: WebSocketProbe = yield* probe(b, { frames });
        expect(answered.status).toBe(101);
        expect(answered.closeCode).toBe(code);
      }),
    ),
  );

  it.effect("closes a text message on an open channel with 1003", () =>
    live(
      Effect.gen(function* () {
        const b = yield* machine();
        const raw = yield* openWs(b);
        expect(raw.channel).toBeDefined();
        raw.socket.write(clientFrame(0x80 | OPCODE.text, Buffer.from("hello")));
        expect(yield* Effect.promise(() => raw.closeCode)).toBe(1003);
      }),
    ),
  );

  it.effect("closes a channel violation with 1008 and an idle channel with 1000", () =>
    live(
      Effect.gen(function* () {
        const b = yield* machine();
        const broken = yield* openWs(b);
        expect(broken.channel).toBeDefined();
        // A record no key opens.
        broken.send(meshRecord(new Uint8Array(40)));
        expect(yield* Effect.promise(() => broken.closeCode)).toBe(1008);
        const idle = yield* openWs(b);
        expect(idle.channel).toBeDefined();
        yield* TestClock.adjust(IDLE_BOUND);
        expect(yield* Effect.promise(() => idle.closeCode)).toBe(1000);
      }),
    ),
  );

  it.effect("closes with 1000 when linking is turned off", () =>
    live(
      Effect.gen(function* () {
        const settings = yield* meshSettings;
        const b = yield* machine({ settings: settings.layer });
        const raw = yield* openWs(b);
        expect(raw.channel).toBeDefined();
        yield* settings.setLinking(false);
        expect(yield* Effect.promise(() => raw.closeCode)).toBe(1000);
      }),
    ),
  );

  it.effect.each([4003, 4008, 4009])("ends the channel when the page closes with %i", (code) =>
    live(
      Effect.gen(function* () {
        const b = yield* machine();
        const raw = yield* openWs(b);
        expect(raw.channel).toBeDefined();
        raw.socket.write(closeFrame(code));
        // The responder answers the page's close with its code, and the connection ends.
        expect(yield* Effect.promise(() => raw.closeCode)).toBe(code);
        expect(yield* closesWithin(raw, SETTLE_MS)).toBe(true);
      }),
    ),
  );
});

describe("message boundaries", () => {
  const request = (raw: Effect.Success<ReturnType<typeof openWs>>) => {
    const channel = raw.channel;
    if (channel === undefined) return Effect.die("no channel");
    return requestOver(channel, "GET /.well-known/t3/environment HTTP/1.1\r\nHost: x\r\n\r\n");
  };

  it.effect("reads the first record split at every offset", () =>
    live(
      Effect.gen(function* () {
        const b = yield* machine({ limits: ROOMY });
        // The initiator's first record: two length bytes and the 48-byte NK message.
        for (let cut = 1; cut < 50; cut += 1) {
          const raw = yield* openWs(b, {
            cuts: (records) =>
              records.flatMap((record) => [record.subarray(0, cut), record.subarray(cut)]),
          });
          expect(raw.channel, `split at ${cut}`).toBeDefined();
          raw.socket.destroy();
        }
      }),
    ),
  );

  it.effect("reads records sent a byte per message, and several records in one message", () =>
    live(
      Effect.gen(function* () {
        const b = yield* machine();
        const bytewise = yield* openWs(b, {
          cuts: (records) =>
            records.flatMap((record) => [...record].map((byte) => Uint8Array.of(byte))),
        });
        expect(Number((yield* request(bytewise)).slice(9, 12))).toBe(200);
        const together = yield* openWs(b, {
          cuts: (records) => [Buffer.concat(records)],
        });
        const channel = together.channel;
        if (channel === undefined) return yield* Effect.die("no channel");
        // Three requests in one turn: their records go out as one message.
        const answers = yield* Effect.all(
          [request(together), request(together), request(together)],
          {
            concurrency: "unbounded",
          },
        );
        expect(answers.map((answer) => Number(answer.slice(9, 12)))).toEqual([200, 200, 200]);
      }),
    ),
  );

  it.effect("carries keepalives and a stream larger than one record", () =>
    live(
      Effect.gen(function* () {
        const b = yield* machine();
        const raw = yield* openWs(b);
        const channel = raw.channel;
        if (channel === undefined) return yield* Effect.die("no channel");
        // The certificate and the reply came first; the PONG is the next record.
        const before = raw.received();
        channel.ping(new Uint8Array(MESH_KEEPALIVE_PAYLOAD_BYTES).fill(9));
        yield* Effect.promise(() => raw.receivedAtLeast(before + 1));
        expect(channel.closed).toBe(false);
        // Past the stream window, so records keep arriving after the socket pauses for a whole-record message.
        const body = "x".repeat(MESH_STREAM_WINDOW_BYTES * 2);
        // Node's HTTP client over a stream socket waits for credit, as a real client does.
        const echoed = yield* Effect.promise(
          () =>
            new Promise<unknown>((resolve, reject) => {
              const stream = new MeshStreamSocket(channel);
              stream.attach(channel.open("http", new Uint8Array(0), stream.handlers));
              const request = NodeHttp.request(
                {
                  method: "POST",
                  path: "/test/echo",
                  headers: { "content-type": "text/plain" },
                  createConnection: () => stream,
                },
                (response) => {
                  const parts: Array<Buffer> = [];
                  response.on("data", (part: Buffer) => parts.push(part));
                  response.on("end", () => resolve(JSON.parse(Buffer.concat(parts).toString())));
                },
              );
              request.on("error", reject);
              request.end(body);
            }),
        );
        expect(echoed).toEqual({ method: "POST", body });
        expect(raw.received()).toBeGreaterThan(before + 3);
      }),
    ),
  );
});

describe("origins", () => {
  const ownNames = () => [
    "localhost",
    "127.0.0.1",
    "127.1.2.3",
    "[::1]",
    NodeOS.hostname(),
    `${NodeOS.hostname()}.local`,
    ...machineHosts().map((host) => (host.includes(":") ? `[${host}]` : host)),
  ];

  it.effect.each(MESH_TRANSPORTS)(
    "refuses a rebinding page before admission, whatever its Host says (%s)",
    (transport) =>
      live(
        Effect.gen(function* () {
          const b = yield* machine({
            limits: {
              anonymous: { ...DEFAULTS.anonymous, maxOpen: 1, maxPerSource: 1, admissionBurst: 1 },
            },
          });
          const attacker = `attacker.example:${b.port}`;
          for (let index = 0; index < 3; index += 1) {
            const refused = yield* rawChannel(b.url, b.identity, box.environmentId, {
              transport,
              host: attacker,
              headers:
                `Origin: http://${attacker}\r\nSec-Fetch-Site: same-origin\r\n` +
                `X-Forwarded-Host: ${attacker}\r\n`,
            });
            expect(statusOf(refused)).toBe(403);
          }
          // They held no slot and spent no admission.
          expect(
            (yield* rawChannel(b.url, b.identity, box.environmentId, { transport })).channel,
          ).toBeDefined();
        }),
      ),
  );

  it.effect.each([
    ["null", "null"],
    ["a file page", "file://"],
    ["another site", "https://example.com"],
    ["a look-alike of a known name", `http://${NodeOS.hostname()}.attacker.example`],
    ["another hosted app", "https://evil.t3.codes"],
  ] as const)("refuses %s as the Origin", ([, origin]) =>
    live(
      Effect.gen(function* () {
        const b = yield* machine();
        expect(statusOf(yield* openWs(b, { headers: `Origin: ${origin}\r\n` }))).toBe(403);
      }),
    ),
  );

  it.effect("admits every name this machine knows for itself, on any port", () =>
    live(
      Effect.gen(function* () {
        const b = yield* machine({ limits: ROOMY });
        for (const name of ownNames()) {
          for (const port of [b.port, 9]) {
            const raw = yield* openWs(b, { headers: `Origin: http://${name}:${port}\r\n` });
            expect(raw.channel, `${name}:${port}`).toBeDefined();
            raw.socket.destroy();
          }
        }
      }),
    ),
  );

  it.effect(
    "admits the mobile app, whose Origin React Native derives from the address it dials",
    () =>
      live(
        Effect.gen(function* () {
          const b = yield* machine({ limits: ROOMY });
          // `ws://host:port` becomes `http://host:port`; Android keeps a default port the Host drops.
          const dialled = new URL(b.url);
          const derived = [
            `http://${dialled.host}`,
            ...machineHosts()
              .filter((host) => !host.includes(":"))
              .map((host) => `http://${host}:80`),
          ];
          for (const origin of derived) {
            const raw = yield* openWs(b, { headers: `Origin: ${origin}\r\n` });
            expect(raw.channel, origin).toBeDefined();
            raw.socket.destroy();
          }
        }),
      ),
  );

  it.effect(
    "admits the desktop renderer, and configured names and origins the server provides",
    () =>
      live(
        Effect.gen(function* () {
          const b = yield* machine({
            limits: ROOMY,
            origins: {
              known: Effect.succeed({
                hosts: new Set([
                  ...machineHosts(),
                  "box.example-tailnet.ts.net",
                  "box.t3-connect.example",
                ]),
                origins: new Set([...DESKTOP_RENDERER_ORIGINS, "https://app.t3.codes"]),
              }),
            },
          });
          for (const origin of [
            ...DESKTOP_RENDERER_ORIGINS,
            "https://app.t3.codes",
            "http://box.example-tailnet.ts.net:3773",
            "https://box.t3-connect.example",
          ]) {
            const raw = yield* openWs(b, { headers: `Origin: ${origin}\r\n` });
            expect(raw.channel, origin).toBeDefined();
            raw.socket.destroy();
          }
          // A hosted app on another build channel is not this server's.
          expect(
            statusOf(yield* openWs(b, { headers: "Origin: https://nightly.app.t3.codes\r\n" })),
          ).toBe(403);
        }),
      ),
  );

  it.effect("cannot let a page's channels starve a ticketless client from the same address", () =>
    live(
      Effect.gen(function* () {
        const b = yield* machine();
        // A page the user visits shares the user's own source address.
        for (let index = 0; index < 4 * BURST_BOUND; index += 1) {
          const page = yield* openWs(b, { headers: "Origin: https://attacker.example\r\n" });
          expect(statusOf(page)).toBe(403);
        }
        // The user's own client, with no ticket, still has its whole share.
        const held = [];
        for (let index = 0; index < PER_SOURCE_BOUND; index += 1) {
          const own = yield* openWs(b);
          expect(own.channel).toBeDefined();
          held.push(own);
        }
      }),
    ),
  );
});

describe("admission rate", () => {
  it.effect.each(MESH_TRANSPORTS)(
    "a source opening and dropping channels runs a burst, then one per refill (%s)",
    (transport) =>
      live(
        Effect.gen(function* () {
          const b = yield* machine({
            limits: {
              anonymous: { ...DEFAULTS.anonymous, maxOpen: 512, maxPerSource: 512 },
            },
          });
          const options = { transport };
          expect(yield* opened(b, 3 * BURST_BOUND, options)).toBeLessThanOrEqual(BURST_BOUND);
          yield* TestClock.adjust(DEFAULTS.anonymous.admissionRefill);
          expect(yield* opened(b, 3, options)).toBe(1);
          // Another source is not held back by this one.
          expect(
            (yield* rawChannel(b.url, b.identity, box.environmentId, {
              transport,
              headers: "X-Forwarded-For: 203.0.113.7\r\n",
            })).channel,
          ).toBeDefined();
        }),
      ),
  );
});

describe("ws streams", () => {
  /** A WebSocket client whose connection is a `ws` stream of `raw`'s channel. */
  const socketOver = (raw: Effect.Success<ReturnType<typeof openWs>>) =>
    Effect.promise(
      () =>
        new Promise<string>((resolve, reject) => {
          const channel = raw.channel;
          if (channel === undefined) return reject(new Error("no channel"));
          const stream = new MeshStreamSocket(channel);
          stream.attach(channel.open("ws", new Uint8Array(0), stream.handlers));
          const client = new WebSocket("ws://x/test/socket", { createConnection: () => stream });
          client.on("open", () => client.send("over a mesh stream"));
          client.on("message", (data) => {
            resolve(String(data));
            client.close();
          });
          client.on("error", reject);
        }),
    );

  it.effect("carry a WebSocket upgrade to the machine's own listener", () =>
    live(
      Effect.gen(function* () {
        const b = yield* machine();
        const raw = yield* openWs(b);
        expect(yield* socketOver(raw)).toBe("over a mesh stream");
      }),
    ),
  );

  it.effect("are refused by a responder that did not offer them, which still takes http", () =>
    live(
      Effect.gen(function* () {
        const b = yield* machine({ limits: { features: MESH_FEATURE_KEEPALIVE } });
        const raw = yield* openWs(b);
        const channel = raw.channel;
        if (channel === undefined) return yield* Effect.die("no channel");
        expect(raw.features).toBe(MESH_FEATURE_KEEPALIVE);
        const refused = yield* socketOver(raw).pipe(
          Effect.as("answered"),
          Effect.catchDefect(() => Effect.succeed("refused")),
        );
        expect(refused).toBe("refused");
        const answer = yield* requestOver(
          channel,
          "GET /.well-known/t3/environment HTTP/1.1\r\nHost: x\r\n\r\n",
        );
        expect(Number(answer.slice(9, 12))).toBe(200);
      }),
    ),
  );
});
