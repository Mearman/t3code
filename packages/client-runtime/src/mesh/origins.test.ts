import { describe, expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import { FetchHttpClient, HttpClient } from "effect/http";
import * as Layer from "effect/Layer";
import * as Socket from "effect/socket/Socket";
import { vi } from "vite-plus/test";

import { isMeshTransportError, MeshTransportError } from "./failure.ts";
import {
  fakeMeshNetwork,
  manualClock,
  meshMachine,
  memoryTickets,
  seededRandom,
  settle,
} from "./meshMachine.testkit.ts";
import {
  isMeshUrl,
  MeshSocket,
  meshTarget,
  routeMeshFetch,
  routeMeshWebSockets,
} from "./origins.ts";
import { createMeshClientTransport } from "./transport.ts";

const FINGERPRINT = "abcdefghijklmnopqrstuvwxyz234567";

function meshWorld(answer?: Parameters<typeof fakeMeshNetwork>[1]) {
  const machine = meshMachine();
  const network = fakeMeshNetwork(() => ({ kind: "serve", machine }), answer);
  const clock = manualClock();
  const transport = createMeshClientTransport({
    webSocket: network.webSocket,
    crypto: seededRandom().crypto,
    nowSeconds: clock.nowSeconds,
    every: clock.every,
    tickets: memoryTickets().store,
    onTicketStoreFailure: () => {},
    identities: (fingerprint) =>
      fingerprint === machine.fingerprint
        ? {
            identityPublicKey: machine.identity.publicKey,
            environmentId: machine.environmentId,
            routes: ["ws://192.0.2.10:3773/.well-known/t3/mesh-channel"],
          }
        : undefined,
  });
  return { machine, network, transport };
}

const F = FINGERPRINT;
// Spellings of a mesh host, as a WHATWG parser, React Native's or a written authority may read them; each must stay inside the runtime.
const MESH_SPELLINGS: ReadonlyArray<string> = [
  `http://${F}.t3-mesh.invalid/`,
  `http://${F}.t3-mesh.invalid./`,
  `http://${F}.t3-mesh.invalid../`,
  `http://${F}.t3-mesh.invalid...../`,
  `http://${F}.t3-mesh.invalid%2E/`,
  `http://${F}.t3-mesh.invalid%2e%2e/`,
  `http://${F}%2Et3-mesh%2Einvalid/`,
  `http://${F}.t3-mesh%2einvalid./`,
  `http://${F.toUpperCase()}.T3-MESH.INVALID/`,
  `HTTP://${F}.T3-Mesh.Invalid../`,
  `http://${F}.t3-mesh。invalid/`,
  `http://${F}．t3-mesh．invalid/`,
  `http://${F}.t3-mesh.invalid｡/`,
  `http://${F}.ｔ３-mesh.invalid/`,
  `http://user:pass@${F}.t3-mesh.invalid/`,
  `http://user@${F}.t3-mesh.invalid../`,
  `http://evil.example@${F}.t3-mesh.invalid/`,
  `http://[${F}.t3-mesh.invalid]/`,
  `http://${F}.t3-mesh.invalid:80/`,
  `http://${F}.t3-mesh.invalid:3773/`,
  `http://${F}.t3-mesh.invalid.:80/`,
  `http://${F}.t3-mesh.invalid:80./`,
  `http://${F}.t3-mesh.invalid:/`,
  `http://${F}.t3-mesh.invalid:99999/`,
  `http://${F}.t3-mesh.inv\talid/`,
  `http://${F}.t3-mesh.inv\nalid/`,
  `http://${F}.t3-mesh.inv\ralid/`,
  ` http://${F}.t3-mesh.invalid/`,
  `http://${F}.t3-mesh.invalid/ `,
  `\thttp://${F}.t3-mesh.invalid/`,
  `http:\\\\${F}.t3-mesh.invalid\\x`,
  `http:/${F}.t3-mesh.invalid/`,
  `http:${F}.t3-mesh.invalid/`,
  `http:///${F}.t3-mesh.invalid/`,
  `http://${F}.t3-mesh.invalid%/`,
  `http://${F}.t3-mesh.inv%zzalid/`,
  `http://${F}.t3-mesh.invalid#@evil.example/`,
  `http://${F}.t3-mesh.inv­alid/`,
  `http://${F}.t3-mesh.invalid​/`,
  `http://${F}.T3-MESH.INVALID%2E./`,
  `http://${F}.t3-mesh.invalid%00/`,
  `http://${F}.t3-mesh.invalid.%2E:80%2E/`,
  `http://${F}.t3-mesh.invalid️/`,
  `http://t3-mesh.invalid/`,
  `ws://${F}.t3-mesh.invalid/ws`,
  `wss://${F}.t3-mesh.invalid./ws`,
  `ws://${F}.t3-mesh.invalid:/ws`,
  `ws://${F}.t3-mesh.invalid../ws`,
  `https://${F}.T3-MESH.invalid./`,
  // Without a scheme a page resolves these against itself, keeping the host: Chrome's fetch and WebSocket do.
  `//${F}.t3-mesh.invalid/`,
  `///${F}.t3-mesh.invalid/`,
  `\\\\${F}.t3-mesh.invalid\\`,
  `/\\${F}.t3-mesh.invalid/`,
  `\\/${F}.t3-mesh.invalid/`,
  `//${F}.t3-mesh.invalid:80/`,
  ` //${F}.t3-mesh.invalid/`,
  `//${F}.\uFF54\uFF13-mesh.invalid../`,
  // A WHATWG parser refuses these, so only the written authority reads them, as a parser like React Native's may not refuse them.
  `http://[${F}。t3-mesh。invalid]/`,
  `http://[${F}.T3-MESH.INVALID]/`,
  `http://[${F}.t3-mesh.invalid]:80/`,
  `http://[${F}.t3-mesh.invalid.]:80/`,
  `http://[${F}.t3-mesh%2Einvalid]/`,
  `http://user@[${F}.t3-mesh.invalid]/`,
  `//[${F}.t3-mesh.invalid]/`,
  ` http://[${F}.t3-mesh.invalid]/`,
  // Refused by the parser, so only the written authority reads them: a backslash scheme-less form, and one slash after the scheme.
  `\\\\${F}.t3-mesh.invalid:99999\\`,
  `http:/${F}.t3-mesh.invalid:99999/`,
  `\thttp://[${F}.t3-mesh.inv\talid]/`,
  `http://[${F}.t3-mesh.invalid..]:80/`,
  `http://[${F}.t3-mesh.invalid]:80../`,
];

// Look-alikes whose host is not in the mesh domain: these reach the platform.
const LOOK_ALIKES: ReadonlyArray<string> = [
  "http://evilt3-mesh.invalid/",
  "http://x.t3-mesh.invalid.example.com/",
  "http://t3-mesh.invalid.evil.example/",
  "http://evil.example/t3-mesh.invalid",
  `http://${F}.t3-mesh.invalid@evil.example/`,
  "http://evil.example/?h=.t3-mesh.invalid",
  "http://evil.example#.t3-mesh.invalid",
  "http://evil.example\\.t3-mesh.invalid",
  `http://${F}.t3-mesh.invalid:80@evil.example/`,
  `http://evil.example/${F}.t3-mesh.invalid`,
  "http://t3-mesh.invalidx/",
  `http://${F}.t3-mesh.invalid.:80@evil.example./`,
  `/${F}.t3-mesh.invalid/`,
  "//evil.example/t3-mesh.invalid",
];

describe("isMeshUrl", () => {
  it.each(MESH_SPELLINGS)("keeps %j inside the runtime", (url) => {
    expect(isMeshUrl(url)).toBe(true);
  });

  it.each([...LOOK_ALIKES, "http://192.0.2.10:3773/", "not a url", "/api/x"])(
    "leaves %j to the platform",
    (url) => {
      expect(isMeshUrl(url)).toBe(false);
    },
  );
});

describe("meshTarget", () => {
  it("names the fingerprint and drops the fragment", () => {
    const target = meshTarget(`http://${FINGERPRINT}.t3-mesh.invalid/api?a=1#frag`, "http:");
    expect(isMeshTransportError(target)).toBe(false);
    if (isMeshTransportError(target)) return;
    expect(target.fingerprint).toBe(FINGERPRINT);
    expect(target.url.href).toBe(`http://${FINGERPRINT}.t3-mesh.invalid/api?a=1`);
  });

  it.each([
    `http://${FINGERPRINT}.t3-mesh.invalid:80/`,
    `ws://${FINGERPRINT}.t3-mesh.invalid:80/`,
    `http://${FINGERPRINT}.t3-mesh.invalid:/`,
  ])("refuses %s, which writes a port", (url) => {
    const target = meshTarget(url, url.startsWith("ws") ? "ws:" : "http:");
    expect(isMeshTransportError(target) && target.failure).toBe("invalid_request");
  });
});

describe("routeMeshFetch", () => {
  it("sends a mesh request through the channel, never to the platform", async () => {
    const { machine, transport } = meshWorld();
    const platform = vi.fn<typeof globalThis.fetch>();
    const routed = routeMeshFetch(platform, async () => transport);
    const response = await routed(`${machine.origin}/api`);
    expect(await response.text()).toBe("ok");
    expect(platform).not.toHaveBeenCalled();
  });

  it.each(MESH_SPELLINGS)("never hands %j to the platform's fetch", async (url) => {
    const platform = vi.fn<typeof globalThis.fetch>(async () => new Response("platform"));
    const routed = routeMeshFetch(platform, async () => meshWorld().transport);
    const inputs: Array<string | URL | Request> = [url];
    const parsed = URL.parse(url);
    if (parsed !== null) {
      inputs.push(parsed);
      // A Request refuses a URL with credentials; the string and URL forms still go through.
      if (parsed.username === "" && parsed.password === "") inputs.push(new Request(parsed));
    }
    for (const input of inputs) await routed(input).catch(() => undefined);
    expect(platform).not.toHaveBeenCalled();
  });

  it.each(LOOK_ALIKES.filter((url) => URL.parse(url) !== null))(
    "hands the look-alike %j to the platform's fetch",
    async (url) => {
      const platform = vi.fn<typeof globalThis.fetch>(async () => new Response("platform"));
      const routed = routeMeshFetch(platform, async () => {
        throw new Error("the mesh code was loaded");
      });
      expect(await (await routed(url)).text()).toBe("platform");
    },
  );

  // Effect's followRedirects strips authorization and cookie across origins but not dpop, so a Location out of the channel would carry the proof to the platform.
  it.effect("gives Effect's redirect follower no Location out of the channel", () => {
    const { machine, network, transport } = meshWorld(() => ({
      status: 302,
      headers: [["location", "http://192.0.2.10:3773/next"]],
    }));
    const platform = vi.fn<typeof globalThis.fetch>(async () => new Response("platform"));
    const fetch = routeMeshFetch(platform, async () => transport);
    return Effect.gen(function* () {
      const client = (yield* HttpClient.HttpClient).pipe(HttpClient.followRedirects());
      const response = yield* client.get(`${machine.origin}/start`, {
        headers: { authorization: "Bearer a", dpop: "proof" },
      });
      expect(response.status).toBe(302);
      expect(platform).not.toHaveBeenCalled();
      expect(network.heard).toHaveLength(1);
    }).pipe(
      Effect.provide(
        FetchHttpClient.layer.pipe(Layer.provide(Layer.succeed(FetchHttpClient.Fetch, fetch))),
      ),
    );
  });

  it("leaves other requests to the platform and never loads the mesh code for them", async () => {
    const platform = vi.fn<typeof globalThis.fetch>(async () => new Response("platform"));
    const load = vi.fn(async () => meshWorld().transport);
    const routed = routeMeshFetch(platform, load);
    expect(await (await routed("http://192.0.2.10:3773/api")).text()).toBe("platform");
    expect(await (await routed(new URL("http://192.0.2.10:3773/b"))).text()).toBe("platform");
    expect(load).not.toHaveBeenCalled();
  });

  it("routes a Request object by its URL", async () => {
    const { machine, transport } = meshWorld();
    const platform = vi.fn<typeof globalThis.fetch>();
    const routed = routeMeshFetch(platform, async () => transport);
    expect((await routed(new Request(`${machine.origin}/api`))).status).toBe(200);
    expect(platform).not.toHaveBeenCalled();
  });
});

describe("routeMeshWebSockets", () => {
  it.each(MESH_SPELLINGS)("never hands %j to the platform's WebSocket", async (url) => {
    const platform = vi.fn(() => {
      throw new Error("the platform saw a mesh URL");
    });
    const socket = routeMeshWebSockets(platform, async () => meshWorld().transport)(url);
    await new Promise<void>((resolve) => socket.addEventListener("close", () => resolve()));
    expect(platform).not.toHaveBeenCalled();
  });

  it("leaves other URLs to the platform and never loads the mesh code for them", () => {
    const made: Array<string> = [];
    const platform = (url: string) => {
      made.push(url);
      return new MeshSocket(url, () => new Promise(() => {}));
    };
    const load = vi.fn(async () => meshWorld().transport);
    routeMeshWebSockets(platform, load)("ws://192.0.2.10:3773/ws", ["t3"]);
    expect(made).toEqual(["ws://192.0.2.10:3773/ws"]);
    expect(load).not.toHaveBeenCalled();
  });

  it.effect("runs Effect's socket layer over a mesh stream", () => {
    const { machine, network, transport } = meshWorld();
    const platform = vi.fn(() => {
      throw new Error("the platform saw a mesh URL");
    });
    const construct = routeMeshWebSockets(platform, async () => transport);
    const url = `${machine.origin.replace("http:", "ws:")}/ws`;
    return Effect.gen(function* () {
      const socket = yield* Socket.makeWebSocket(url);
      const reader = yield* socket.reader;
      const writer = yield* socket.writer;
      yield* writer.write("round trip");
      const [first] = yield* reader.pull;
      expect(first).toBe("round trip");
      expect(platform).not.toHaveBeenCalled();
      expect(network.heard[0]?.head.target).toBe("/ws");
    }).pipe(Effect.scoped, Effect.provideService(Socket.WebSocketConstructor, construct));
  });

  it("dispatches the transport's failure on error, then a 1006 close", async () => {
    const failure = new MeshTransportError({ failure: "not_pinned", detail: "none" });
    const socket = routeMeshWebSockets(
      () => {
        throw new Error("platform");
      },
      async () => ({ connectWebSocket: () => Promise.reject(failure) }),
    )(`ws://${FINGERPRINT}.t3-mesh.invalid/ws`);
    const events: Array<Socket.WebSocketEvent & { readonly error?: unknown }> = [];
    const closed = new Promise<void>((resolve) => {
      socket.addEventListener("error", (event) => events.push(event));
      socket.addEventListener("close", (event) => {
        events.push(event);
        resolve();
      });
    });
    await closed;
    expect(events.map((event) => event.type)).toEqual(["error", "close"]);
    expect(events[0]?.error).toBe(failure);
    expect(events[1]?.code).toBe(1006);
    expect(socket.readyState).toBe(MeshSocket.CLOSED);
  });

  it("refuses handshake headers, which only travel inside", () => {
    const route = routeMeshWebSockets(
      () => {
        throw new Error("platform");
      },
      async () => meshWorld().transport,
    );
    expect(() =>
      route(`ws://${FINGERPRINT}.t3-mesh.invalid/ws`, { headers: { authorization: "x" } }),
    ).toThrow(TypeError);
  });
});

describe("MeshSocket", () => {
  it("closes as 1006 and abandons the connection when closed while connecting", async () => {
    let abandoned = false;
    const socket = new MeshSocket(`ws://${FINGERPRINT}.t3-mesh.invalid/ws`, (signal) => {
      signal.addEventListener("abort", () => {
        abandoned = true;
      });
      return new Promise(() => {});
    });
    const closes: Array<number | undefined> = [];
    socket.addEventListener("close", (event) => closes.push(event.code));
    socket.close();
    expect(closes).toEqual([1006]);
    expect(abandoned).toBe(true);
    expect(socket.readyState).toBe(MeshSocket.CLOSED);
  });

  it("pulls no message while paused, so the server waits on stream credit", async () => {
    const { machine, transport } = meshWorld();
    const url = `${machine.origin.replace("http:", "ws:")}/ws`;
    const inner = await transport.connectWebSocket(url, {
      protocols: [],
      signal: new AbortController().signal,
    });
    let receives = 0;
    const counted = {
      ...inner,
      receive: () => {
        receives += 1;
        return inner.receive();
      },
    };
    const socket = new MeshSocket(url, async () => counted);
    const messages: Array<unknown> = [];
    socket.addEventListener("message", (event) => messages.push(event.data));
    await new Promise<void>((resolve) =>
      socket.addEventListener("open", () => {
        socket.pause();
        resolve();
      }),
    );
    socket.send("one");
    await settle();
    expect(receives).toBe(0);
    expect(messages).toEqual([]);
    const arrived = new Promise<unknown>((resolve) =>
      socket.addEventListener("message", (event) => resolve(event.data)),
    );
    socket.resume();
    expect(await arrived).toBe("one");
    expect(receives).toBeGreaterThan(0);
  });
});
