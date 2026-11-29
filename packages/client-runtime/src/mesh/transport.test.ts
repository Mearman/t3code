import { describe, expect, it } from "@effect/vitest";
import type { MeshCrypto } from "@t3tools/shared/mesh/crypto";
import { httpHeaderValues } from "@t3tools/shared/mesh/http1";
import { MESH_KEEPALIVE_INTERVAL_MS } from "@t3tools/shared/mesh/keepalive";
import { SOCKET_FRAME_PART_BYTES } from "@t3tools/shared/socketFrameParts";
import { vi } from "vite-plus/test";

import {
  isMeshTransportError,
  meshFailureIsBlocking,
  type MeshTransportFailure,
} from "./failure.ts";
import {
  countingSignal,
  fakeMeshNetwork,
  manualClock,
  type MeshMachine,
  meshMachine,
  memoryTickets,
  NOW,
  type RouteBehaviour,
  seededRandom,
  settle,
  text,
} from "./meshMachine.testkit.ts";
import {
  createMeshClientTransport,
  MESH_CHANNEL_OPEN_TIMEOUT_MS,
  MESH_QUEUED_STREAMS_MAX,
  MESH_TICKET_STORE_TIMEOUT_MS,
  MESH_SOCKET_CLOSE_TIMEOUT_MS,
  type MeshClientTransportOptions,
  type MeshStoredTicket,
  type MeshTicketStore,
} from "./transport.ts";

const ROUTE = "ws://192.0.2.10:3773/.well-known/t3/mesh-channel";

function setup(
  input: {
    readonly machine?: MeshMachine;
    readonly routes?: ReadonlyArray<string>;
    readonly behaviour?: (url: string, machine: MeshMachine) => RouteBehaviour;
    readonly pinnedKey?: Uint8Array;
    /** Stored tickets by fingerprint, each bound to `ROUTE` unless given its route. */
    readonly tickets?: Record<string, string | MeshStoredTicket>;
    readonly randomBytes?: (length: number) => Uint8Array;
    readonly crypto?: (crypto: MeshCrypto) => MeshCrypto;
    readonly nowSeconds?: () => number;
    readonly answer?: Parameters<typeof fakeMeshNetwork>[1];
    readonly served?: Parameters<typeof fakeMeshNetwork>[2];
    readonly pinned?: boolean;
    /** Replaces the memory store's calls, keeping its contents. */
    readonly store?: (memory: MeshTicketStore) => MeshTicketStore;
  } = {},
) {
  const machine = input.machine ?? meshMachine();
  const network = fakeMeshNetwork(
    (url) => input.behaviour?.(url, machine) ?? { kind: "serve", machine },
    input.answer,
    input.served,
  );
  const clock = manualClock();
  const tickets = memoryTickets(
    Object.fromEntries(
      Object.entries(input.tickets ?? {}).map(([fingerprint, stored]) => [
        fingerprint,
        typeof stored === "string" ? { ticket: stored, route: ROUTE } : stored,
      ]),
    ),
  );
  const random = seededRandom();
  const storeFailures: Array<unknown> = [];
  const options: MeshClientTransportOptions = {
    webSocket: network.webSocket,
    crypto: (input.crypto ?? ((crypto: MeshCrypto) => crypto))(
      input.randomBytes === undefined
        ? random.crypto
        : { ...random.crypto, randomBytes: input.randomBytes },
    ),
    nowSeconds: input.nowSeconds ?? clock.nowSeconds,
    every: clock.every,
    tickets: input.store === undefined ? tickets.store : input.store(tickets.store),
    onTicketStoreFailure: (error) => storeFailures.push(error),
    identities: (fingerprint) =>
      input.pinned === false || fingerprint !== machine.fingerprint
        ? undefined
        : {
            identityPublicKey: input.pinnedKey ?? machine.identity.publicKey,
            environmentId: machine.environmentId,
            routes: input.routes ?? [ROUTE],
          },
  };
  const transport = createMeshClientTransport(options);
  return { machine, network, clock, tickets, random, storeFailures, transport };
}

const failureOf = async (work: Promise<unknown>): Promise<MeshTransportFailure> => {
  try {
    await work;
  } catch (error) {
    if (isMeshTransportError(error)) return error.failure;
    throw error;
  }
  throw new Error("expected a mesh transport failure");
};

describe("mesh fetch", () => {
  it("carries a request and its bearer through the channel to the pinned identity", async () => {
    const { machine, network, transport } = setup();
    const response = await transport.fetch(`${machine.origin}/api/auth/session?x=1`, {
      method: "POST",
      headers: { authorization: "Bearer token-a", dpop: "proof-a", "content-type": "text/plain" },
      body: "hello",
    });
    expect(response.status).toBe(200);
    expect(await response.text()).toBe("ok");
    const [heard] = network.heard;
    expect(heard?.head.target).toBe("/api/auth/session?x=1");
    expect(httpHeaderValues(heard?.head.headers ?? [], "host")).toEqual([
      `${machine.fingerprint}.t3-mesh.invalid`,
    ]);
    expect(httpHeaderValues(heard?.head.headers ?? [], "authorization")).toEqual([
      "Bearer token-a",
    ]);
    expect(httpHeaderValues(heard?.head.headers ?? [], "dpop")).toEqual(["proof-a"]);
    expect(text(heard?.body ?? new Uint8Array())).toBe("hello");
    expect(network.sockets.map((socket) => [socket.url, socket.protocols])).toEqual([
      [ROUTE, ["t3-mesh"]],
    ]);
    // The bearer went inside the channel: nothing on the outer socket reads as it.
    const outer = network.sockets.flatMap((socket) => socket.sent.map((bytes) => text(bytes)));
    expect(outer.some((sent) => sent.includes("token-a"))).toBe(false);
  });

  it("opens the platform socket with binary messages and the t3-mesh subprotocol", async () => {
    const { machine, network, transport } = setup();
    await transport.fetch(`${machine.origin}/`);
    expect(network.sockets).toHaveLength(1);
    expect(network.sockets[0]?.binaryType).toBe("arraybuffer");
    expect(network.sockets[0]?.protocols).toEqual(["t3-mesh"]);
  });

  it.each([
    ["an explicit default port", (origin: string) => origin.replace(".invalid", ".invalid:80")],
    ["another port", (origin: string) => origin.replace(".invalid", ".invalid:3773")],
    ["https", (origin: string) => origin.replace("http:", "https:")],
    ["credentials", (origin: string) => origin.replace("http://", "http://user:pass@")],
    ["a trailing dot", (origin: string) => `${origin}.`],
    ["a host outside the mesh", () => "http://192.0.2.10:3773"],
    ["a malformed fingerprint", () => "http://abc.t3-mesh.invalid"],
  ])("refuses a URL with %s before opening anything", async (_name, make) => {
    const { machine, network, transport } = setup();
    expect(await failureOf(transport.fetch(`${make(machine.origin)}/api`))).toBe("invalid_request");
    expect(network.sockets).toHaveLength(0);
  });

  // A `URL` or `Request` has already dropped a default port, so it names the same origin the proof was signed for; only a written string still carries one.
  it("takes a URL object, whose default port the URL parser already dropped", async () => {
    const { machine, network, transport } = setup();
    const response = await transport.fetch(new URL(`${machine.origin}:80/x`));
    expect(response.status).toBe(200);
    expect(httpHeaderValues(network.heard[0]?.head.headers ?? [], "host")).toEqual([
      `${machine.fingerprint}.t3-mesh.invalid`,
    ]);
  });

  it("refuses a request that asks for the cookie session", async () => {
    const { machine, network, transport } = setup();
    const outcome = failureOf(transport.fetch(`${machine.origin}/`, { credentials: "include" }));
    expect(await outcome).toBe("invalid_request");
    expect(network.sockets).toHaveLength(0);
  });

  it("fails with no pinned identity and opens nothing", async () => {
    const { machine, network, transport } = setup({ pinned: false });
    expect(await failureOf(transport.fetch(`${machine.origin}/`))).toBe("not_pinned");
    expect(network.sockets).toHaveLength(0);
  });

  it("blocks an entry whose pinned key the origin does not name", async () => {
    const other = meshMachine();
    const { machine, network, transport } = setup({ pinnedKey: other.identity.publicKey });
    expect(await failureOf(transport.fetch(`${machine.origin}/`))).toBe("identity_changed");
    expect(network.sockets).toHaveLength(0);
  });

  it("refuses a certificate another identity signed", async () => {
    const impostor = meshMachine();
    const machine = meshMachine({ signer: impostor.identity.privateKey });
    const { transport, network } = setup({ machine });
    expect(await failureOf(transport.fetch(`${machine.origin}/`))).toBe("identity_refused");
    expect(network.heard).toHaveLength(0);
  });

  it("reports an expired certificate only when the pinned identity signed it", async () => {
    const expired = meshMachine({ notAfter: NOW - 1 });
    expect(await failureOf(setup({ machine: expired }).transport.fetch(`${expired.origin}/`))).toBe(
      "certificate_expired",
    );
    const impostor = meshMachine();
    const forged = meshMachine({ notAfter: NOW - 1, signer: impostor.identity.privateKey });
    expect(await failureOf(setup({ machine: forged }).transport.fetch(`${forged.origin}/`))).toBe(
      "identity_refused",
    );
  });

  it("reports a route that never opens as unreachable", async () => {
    const { machine, transport } = setup({ behaviour: () => ({ kind: "refuse" }) });
    expect(await failureOf(transport.fetch(`${machine.origin}/`))).toBe("unreachable");
  });

  it("gives up a dark route at the open bound", async () => {
    const { machine, clock, transport } = setup({ behaviour: () => ({ kind: "dark" }) });
    const outcome = failureOf(transport.fetch(`${machine.origin}/`));
    await settle();
    clock.fire(MESH_CHANNEL_OPEN_TIMEOUT_MS);
    expect(await outcome).toBe("unreachable");
  });

  it.each([1002, 1003, 1008, 1009])(
    "reports a responder close with %i as an incompatible machine",
    async (code) => {
      const { machine, transport } = setup({ behaviour: () => ({ kind: "close", code }) });
      expect(await failureOf(transport.fetch(`${machine.origin}/`))).toBe("incompatible");
    },
  );

  it("reports a close with an ordinary code before the handshake as transient", async () => {
    const { machine, transport } = setup({ behaviour: () => ({ kind: "close", code: 1001 }) });
    expect(await failureOf(transport.fetch(`${machine.origin}/`))).toBe("unreachable");
  });

  it("tries the next route when one does not answer", async () => {
    const second = "wss://desk.example.com/.well-known/t3/mesh-channel";
    const { machine, network, transport } = setup({
      routes: [ROUTE, second],
      behaviour: (url, served) =>
        url === ROUTE ? { kind: "refuse" } : { kind: "serve", machine: served },
    });
    expect((await transport.fetch(`${machine.origin}/`)).status).toBe(200);
    expect(network.sockets.map((socket) => socket.url)).toEqual([ROUTE, second]);
  });

  // Routes are hints: an address that reached some other machine says nothing about the pinned one.
  it.each<
    [string, ReadonlyArray<"impostor" | "refuse" | "expired" | "fault">, MeshTransportFailure]
  >([
    ["a stale hint at another machine and a dark real one", ["impostor", "refuse"], "unreachable"],
    ["a dark route and a stale hint", ["refuse", "impostor"], "unreachable"],
    ["only other machines", ["impostor", "impostor"], "identity_refused"],
    ["a fault close and a dark route", ["fault", "refuse"], "unreachable"],
    ["only fault closes", ["fault", "fault"], "incompatible"],
    ["other machines and fault closes", ["impostor", "fault"], "incompatible"],
    // A certificate is sent to any caller, so an expired one proves nothing about the pinned machine: it ranks after a fault close and before another machine, and only when no route failed transiently.
    ["an expired certificate beside a dark route", ["refuse", "expired"], "unreachable"],
    ["an expired certificate before a dark route", ["expired", "refuse"], "unreachable"],
    ["an expired certificate and another machine", ["impostor", "expired"], "certificate_expired"],
    ["an expired certificate and a fault close", ["expired", "fault"], "incompatible"],
    ["only expired certificates", ["expired", "expired"], "certificate_expired"],
  ])("aggregates %s as %s", async (_name, kinds, expected) => {
    const machine = meshMachine();
    const impostor = meshMachine();
    // Its certificate is signed by the pinned identity, so its signature verifies.
    const expired = meshMachine({ notAfter: NOW - 1, signer: machine.identity.privateKey });
    const routes = kinds.map((_kind, index) => `ws://192.0.2.${20 + index}/c`);
    const { transport } = setup({
      machine,
      routes,
      behaviour: (url) => {
        const kind = kinds[routes.indexOf(url)];
        switch (kind) {
          case "impostor":
            return { kind: "serve", machine: impostor };
          case "expired":
            return { kind: "serve", machine: expired };
          case "fault":
            return { kind: "close", code: 1008 };
          default:
            return { kind: "refuse" };
        }
      },
    });
    expect(await failureOf(transport.fetch(`${machine.origin}/`))).toBe(expected);
  });

  it("reaches the pinned machine on a later route past a replayed expired certificate", async () => {
    const machine = meshMachine();
    const expired = meshMachine({ notAfter: NOW - 1, signer: machine.identity.privateKey });
    const stale = "ws://192.0.2.30/c";
    const { network, transport } = setup({
      machine,
      routes: [stale, ROUTE],
      behaviour: (url, served) =>
        url === stale ? { kind: "serve", machine: expired } : { kind: "serve", machine: served },
    });
    expect((await transport.fetch(`${machine.origin}/`)).status).toBe(200);
    expect(network.sockets.map((socket) => socket.url)).toEqual([stale, ROUTE]);
  });

  it("fails blocking when the platform socket keeps binaryType other than arraybuffer", async () => {
    const { machine, network, transport } = setup({
      routes: [ROUTE, "ws://192.0.2.11/c"],
      behaviour: (_url, served) => ({
        kind: "serve",
        machine: served,
        socket: "fixed-binary-type",
      }),
    });
    expect(await failureOf(transport.fetch(`${machine.origin}/`))).toBe("unsupported_socket");
    // The unusable socket is closed, not left open.
    expect(network.sockets[0]?.closes.map((close) => close.code)).toEqual([1000]);
    // The platform's socket is this device's, so another route fails the same way.
    expect(network.sockets).toHaveLength(1);
  });

  // A peer that sends text is that route's fault, so the pinned machine's next route is still dialled.
  it.each([
    ["a WebSocket server at a hint address", { kind: "text" } as const],
    ["a socket with no binaryType", "no-binary-type" as const],
  ])("treats text from %s as that route's failure", async (_name, kind) => {
    const hint = "ws://192.0.2.50/c";
    const { machine, network, transport } = setup({
      routes: [hint, ROUTE],
      behaviour: (url, served) =>
        url !== hint
          ? { kind: "serve", machine: served }
          : typeof kind === "string"
            ? { kind: "serve", machine: served, socket: kind }
            : kind,
    });
    expect((await transport.fetch(`${machine.origin}/`)).status).toBe(200);
    expect(network.sockets.map((socket) => socket.url)).toEqual([hint, ROUTE]);
  });

  it("reports only text-sending routes as incompatible", async () => {
    const { machine, transport } = setup({ behaviour: () => ({ kind: "text" }) });
    expect(await failureOf(transport.fetch(`${machine.origin}/`))).toBe("incompatible");
  });

  it("reports a peer message over one record as incompatible", async () => {
    const { machine, network, transport } = setup({ behaviour: () => ({ kind: "oversize" }) });
    expect(await failureOf(transport.fetch(`${machine.origin}/`))).toBe("incompatible");
    expect(network.sockets[0]?.closes.map((close) => close.code)).toEqual([4009]);
  });

  it("reports no route as unreachable", async () => {
    const { machine, network, transport } = setup({ routes: [] });
    expect(await failureOf(transport.fetch(`${machine.origin}/`))).toBe("unreachable");
    expect(network.sockets).toHaveLength(0);
  });

  it("refuses a route with credentials before dialling", async () => {
    const { machine, network, transport } = setup({ routes: ["ws://user:pass@192.0.2.10/c"] });
    expect(await failureOf(transport.fetch(`${machine.origin}/`))).toBe("invalid_request");
    expect(network.sockets).toHaveLength(0);
  });

  it("dials one route once when two spell the same URL", async () => {
    const { machine, network, transport } = setup({
      routes: ["ws://192.0.2.10:80/c", "ws://192.0.2.10/c"],
      behaviour: () => ({ kind: "refuse" }),
    });
    await failureOf(transport.fetch(`${machine.origin}/`));
    expect(network.sockets.map((socket) => socket.url)).toEqual(["ws://192.0.2.10/c"]);
  });

  it("cancels the open bound once the channel opens", async () => {
    const { machine, clock, transport } = setup();
    await transport.fetch(`${machine.origin}/`);
    // The first timer of the open bound's length is the deadline; the keepalive comes after it.
    const deadline = clock.timers.find((timer) => timer.ms === MESH_CHANNEL_OPEN_TIMEOUT_MS);
    expect(deadline?.stopped).toBe(true);
    expect(
      clock.timers.filter((timer) => timer.ms === MESH_TICKET_STORE_TIMEOUT_MS),
    ).not.toHaveLength(0);
    expect(
      clock.timers.every((timer) => timer.ms !== MESH_TICKET_STORE_TIMEOUT_MS || timer.stopped),
    ).toBe(true);
  });

  it("dials a route without its default port", async () => {
    const { machine, network, transport } = setup({
      routes: ["ws://192.0.2.10:80/.well-known/t3/mesh-channel", "wss://desk.example.com:443/c"],
      behaviour: (url, served) =>
        url.startsWith("ws:") ? { kind: "refuse" } : { kind: "serve", machine: served },
    });
    await transport.fetch(`${machine.origin}/`);
    expect(network.sockets.map((socket) => socket.url)).toEqual([
      "ws://192.0.2.10/.well-known/t3/mesh-channel",
      "wss://desk.example.com/c",
    ]);
  });

  it("refuses a route that is not a WebSocket URL", async () => {
    const { machine, network, transport } = setup({ routes: ["http://192.0.2.10:3773/"] });
    expect(await failureOf(transport.fetch(`${machine.origin}/`))).toBe("invalid_request");
    expect(network.sockets).toHaveLength(0);
  });

  it("fails with random_failed and tries no other route when the random source throws", async () => {
    const { machine, network, transport } = setup({
      routes: [ROUTE, "ws://192.0.2.11/c"],
      randomBytes: () => {
        throw new Error("no entropy");
      },
    });
    expect(await failureOf(transport.fetch(`${machine.origin}/`))).toBe("random_failed");
    expect(network.sockets).toHaveLength(1);
  });

  it("completes with globalThis.crypto removed, drawing only from the platform's source", async () => {
    const { machine, random, transport } = setup();
    vi.stubGlobal("crypto", undefined);
    try {
      expect(globalThis.crypto).toBeUndefined();
      expect((await transport.fetch(`${machine.origin}/`)).status).toBe(200);
    } finally {
      vi.unstubAllGlobals();
    }
    expect(random.counted.draws).toBeGreaterThan(0);
  });

  it("drops a cookie set inside the channel and gives a bodiless status no body", async () => {
    const { machine, transport } = setup({
      answer: ({ head }) =>
        head.target === "/empty"
          ? { status: 204, headers: [["set-cookie", "a=b"]] }
          : {
              status: 200,
              headers: [
                ["set-cookie", "a=b"],
                ["x-kept", "1"],
              ],
              body: new Uint8Array([1]),
            },
    });
    const full = await transport.fetch(`${machine.origin}/`);
    expect(full.headers.get("set-cookie")).toBeNull();
    expect(full.headers.get("x-kept")).toBe("1");
    const empty = await transport.fetch(`${machine.origin}/empty`);
    expect(empty.status).toBe(204);
    expect(empty.body).toBeNull();
  });

  it("rejects an aborted request with the signal's reason", async () => {
    const { machine, network, transport } = setup();
    const controller = new AbortController();
    controller.abort(new Error("gone"));
    await expect(
      transport.fetch(`${machine.origin}/`, { signal: controller.signal }),
    ).rejects.toThrow("gone");
    expect(network.sockets).toHaveLength(0);
  });
});

describe("mesh redirects", () => {
  it.each([
    ["another origin", "http://192.0.2.10:3773/next", undefined],
    ["https on the same host name", "https://FP.t3-mesh.invalid/next", undefined],
    ["the same origin", "/next", "/next"],
  ])(
    "never follows a 3xx and passes its Location only within the origin: %s",
    async (_name, location, kept) => {
      const machine = meshMachine();
      const { network, transport } = setup({
        machine,
        answer: () => ({
          status: 302,
          headers: [["location", location.replace("FP", machine.fingerprint)]],
        }),
      });
      const response = await transport.fetch(`${machine.origin}/start`, { redirect: "follow" });
      expect(response.status).toBe(302);
      expect(response.headers.get("location") ?? undefined).toBe(kept);
      expect(network.heard.map((exchange) => exchange.head.target)).toEqual(["/start"]);
    },
  );

  it.each(["http://[", "http://", "//"])("drops the unparseable Location %j", async (location) => {
    const { machine, transport } = setup({
      answer: () => ({ status: 302, headers: [["location", location]] }),
    });
    expect((await transport.fetch(`${machine.origin}/`)).headers.get("location")).toBeNull();
  });

  it.each([301, 302, 303, 307, 308])(
    "rejects a %i answer to a request with redirect: error, as fetch does",
    async (status) => {
      const { machine, transport } = setup({
        answer: () => ({ status, headers: [["location", "/next"]] }),
      });
      await expect(
        transport.fetch(`${machine.origin}/`, { redirect: "error" }),
      ).rejects.toBeInstanceOf(TypeError);
    },
  );
});

describe("mesh channels", () => {
  it("rejects a request aborted mid-flight with the signal's reason and frees its stream", async () => {
    const held = new Promise<never>(() => {});
    const { machine, network, transport } = setup({ answer: () => held });
    const controller = new AbortController();
    const outcome = transport.fetch(`${machine.origin}/`, { signal: controller.signal });
    await network.servedCount(1);
    while (network.heard.length === 0) await settle(1);
    controller.abort(new Error("left"));
    await expect(outcome).rejects.toThrow("left");
    await settle();
    expect(network.served[0]?.channel.streams).toBe(0);
  });

  it("rejects a queued request at once when it is aborted, freeing its place", async () => {
    const { machine, network, transport } = setup({ answer: () => new Promise<never>(() => {}) });
    const held = Array.from({ length: 32 }, (_, index) =>
      transport.fetch(`${machine.origin}/${index}`).catch(() => undefined),
    );
    while (network.heard.length < 32) await settle(1);
    const controller = new AbortController();
    const queued = transport.fetch(`${machine.origin}/queued`, { signal: controller.signal });
    await settle();
    controller.abort(new Error("left"));
    await expect(queued).rejects.toThrow("left");
    // Its place is free: a full queue is exactly the bound of others.
    const others = Array.from({ length: MESH_QUEUED_STREAMS_MAX }, (_, index) =>
      transport.fetch(`${machine.origin}/other${index}`).catch((error: unknown) => error),
    );
    await settle();
    expect(await failureOf(transport.fetch(`${machine.origin}/over`))).toBe("queue_full");
    transport.close();
    await Promise.all([...held, ...others]);
    expect(
      (await Promise.all(others)).some(
        (error) => isMeshTransportError(error) && error.failure === "queue_full",
      ),
    ).toBe(false);
  });

  // The signal aborts the moment the channel's own wait lets go of it, so the request reaches the queue already aborted.
  it("rejects with the reason a socket aborted between its channel and the queue", async () => {
    const { machine, network, transport } = setup({ answer: () => new Promise<never>(() => {}) });
    const held = Array.from({ length: 32 }, (_, index) =>
      transport.fetch(`${machine.origin}/${index}`).catch(() => undefined),
    );
    while (network.heard.length < 32) await settle(1);
    const counted = countingSignal({ abortOnRemove: true });
    const queued = transport.connectWebSocket(`${machine.origin.replace("http:", "ws:")}/ws`, {
      protocols: [],
      signal: counted.signal,
    });
    await expect(queued).rejects.toBe(counted.signal.reason);
    expect(counted.live()).toBe(0);
    transport.close();
    await Promise.all(held);
  });

  // A server that ends first wakes a waiter before this side has ended, so its slot is not free yet: that waiter keeps its place at the front.
  it("serves queued requests in the order they came, whatever end frees the slot", async () => {
    const releases = new Map<string, () => void>();
    const { machine, network, transport } = setup({
      answer: ({ head }) =>
        new Promise((resolve) => releases.set(head.target, () => resolve({ status: 200 }))),
    });
    const busy = Array.from({ length: 32 }, (_, index) =>
      transport.fetch(`${machine.origin}/${index}`),
    );
    while (network.heard.length < 32) await settle(1);
    const queued = ["/a", "/b", "/c"].map((path) =>
      transport.fetch(`${machine.origin}${path}`).catch(() => undefined),
    );
    await settle();
    releases.get("/0")?.();
    await busy[0];
    while (network.heard.length < 33) await settle(1);
    releases.get("/1")?.();
    await busy[1];
    while (network.heard.length < 34) await settle(1);
    expect(network.heard.slice(32).map((exchange) => exchange.head.target)).toEqual(["/a", "/b"]);
    transport.close();
    await Promise.allSettled([...busy, ...queued]);
  });

  it("rejects a request aborted on its way to the queue", async () => {
    const { machine, network, transport } = setup({ answer: () => new Promise<never>(() => {}) });
    const held = Array.from({ length: 32 }, (_, index) =>
      transport.fetch(`${machine.origin}/${index}`).catch(() => undefined),
    );
    while (network.heard.length < 32) await settle(1);
    const controller = new AbortController();
    const queued = transport.fetch(`${machine.origin}/queued`, { signal: controller.signal });
    // Aborted after the fetch's own check and before it waits for a slot.
    controller.abort(new Error("left"));
    await expect(queued).rejects.toThrow("left");
    transport.close();
    await Promise.all(held);
  });

  it("rejects a queued socket at once when its signal aborts", async () => {
    const { machine, network, transport } = setup({ answer: () => new Promise<never>(() => {}) });
    const held = Array.from({ length: 32 }, (_, index) =>
      transport.fetch(`${machine.origin}/${index}`).catch(() => undefined),
    );
    while (network.heard.length < 32) await settle(1);
    const controller = new AbortController();
    const queued = transport.connectWebSocket(`${machine.origin.replace("http:", "ws:")}/ws`, {
      protocols: [],
      signal: controller.signal,
    });
    await settle();
    controller.abort(new Error("left"));
    await expect(queued).rejects.toThrow("left");
    transport.close();
    await Promise.all(held);
  });

  it("starts a queued request only once this side reads the server's close", async () => {
    const { machine, network, transport } = setup();
    const url = `${machine.origin.replace("http:", "ws:")}/ws`;
    const sockets = [];
    for (let index = 0; index < 32; index += 1) {
      sockets.push(
        await transport.connectWebSocket(url, {
          protocols: [],
          signal: new AbortController().signal,
        }),
      );
    }
    let settled = false;
    const queued = transport.fetch(`${machine.origin}/queued`).finally(() => {
      settled = true;
    });
    const [first] = sockets;
    if (first === undefined) throw new Error("no socket");
    await first.send("bye");
    // The server's close and end have arrived; this side has not read them, so its stream is still open.
    await settle();
    expect(settled).toBe(false);
    let event = await first.receive();
    while (event.type !== "close") event = await first.receive();
    expect((await queued).status).toBe(200);
    expect(network.heard.at(-1)?.head.target).toBe("/queued");
  });

  it("sends a request once more when its channel takes no stream, and no more", async () => {
    const { machine, network, transport } = setup({ served: { closeOnOpen: true } });
    expect(await failureOf(transport.fetch(`${machine.origin}/`))).toBe("closed");
    expect(network.heard).toHaveLength(0);
    expect(network.sockets).toHaveLength(2);
  });

  it("never sends again a request refused after its answer began", async () => {
    const { machine, network, transport } = setup({
      answer: () => ({ status: 200, refuseAfterHead: true, body: new Uint8Array([1]) }),
    });
    await failureOf(transport.fetch(`${machine.origin}/`));
    expect(network.heard).toHaveLength(1);
    expect(network.sockets).toHaveLength(1);
  });

  it("queues requests over the channel's stream limit on the same channel", async () => {
    let release: () => void = () => {};
    const held = new Promise<void>((resolve) => {
      release = resolve;
    });
    const { machine, network, transport } = setup({
      answer: async () => {
        await held;
        return { status: 200 };
      },
    });
    const requests = Array.from({ length: 40 }, (_, index) =>
      transport.fetch(`${machine.origin}/${index}`),
    );
    while (network.heard.length < 32) await settle(1);
    await settle();
    expect(network.heard).toHaveLength(32);
    release();
    const responses = await Promise.all(requests);
    expect(responses.every((response) => response.status === 200)).toBe(true);
    expect(network.heard).toHaveLength(40);
    expect(network.sockets).toHaveLength(1);
  });

  // One request waits while 32 are held; releasing one frees one slot, which needs the stream to close at both ends.
  it.each([
    ["this side ends last", false],
    ["the server ends last", true],
  ])("starts a queued request once one slot frees, when %s", async (_name, serverLast) => {
    let releaseFirst: () => void = () => {};
    const first = new Promise<void>((resolve) => {
      releaseFirst = resolve;
    });
    let endFirst: () => void = () => {};
    const ended = new Promise<void>((resolve) => {
      endFirst = resolve;
    });
    const { machine, network, transport } = setup({
      answer: async ({ head }) => {
        if (head.target !== "/0") {
          if (head.target !== "/32") await new Promise<never>(() => {});
          return { status: 200 };
        }
        await first;
        return { status: 200, ...(serverLast ? { endAfter: ended } : {}) };
      },
    });
    const requests = Array.from({ length: 33 }, (_, index) =>
      transport.fetch(`${machine.origin}/${index}`),
    );
    while (network.heard.length < 32) await settle(1);
    releaseFirst();
    expect((await requests[0])?.status).toBe(200);
    await settle();
    endFirst();
    expect((await requests[32])?.status).toBe(200);
  });

  it("refuses a request once the queue for a stream is full", async () => {
    const { machine, network, transport } = setup({ answer: () => new Promise<never>(() => {}) });
    const requests = Array.from({ length: 32 + MESH_QUEUED_STREAMS_MAX }, (_, index) =>
      transport.fetch(`${machine.origin}/${index}`).catch(() => undefined),
    );
    while (network.heard.length < 32) await settle(1);
    expect(await failureOf(transport.fetch(`${machine.origin}/over`))).toBe("queue_full");
    transport.close();
    await Promise.all(requests);
  });

  it("sends a queued request to a fresh channel when its channel closes", async () => {
    const { machine, network, transport } = setup({
      answer: ({ head }) =>
        head.target === "/queued" ? { status: 200 } : new Promise<never>(() => {}),
    });
    const held = Array.from({ length: 32 }, (_, index) =>
      transport.fetch(`${machine.origin}/${index}`).catch(() => undefined),
    );
    const queued = transport.fetch(`${machine.origin}/queued`);
    while (network.heard.length < 32) await settle(1);
    network.served[0]?.channel.close();
    expect((await queued).status).toBe(200);
    expect(network.sockets).toHaveLength(2);
    await Promise.all(held);
  });

  it("drops a closed channel from the pool, so a refusal on the next one still has its retry", async () => {
    const { machine, network, transport } = setup({
      served: { refuseStreams: (channelIndex) => channelIndex === 1 },
    });
    await transport.fetch(`${machine.origin}/`);
    network.served[0]?.channel.close();
    await settle();
    expect((await transport.fetch(`${machine.origin}/`)).status).toBe(200);
    expect(network.sockets).toHaveLength(3);
  });

  it("closes a channel that finishes opening after the transport closed", async () => {
    const { machine, network, transport } = setup();
    const outcome = failureOf(transport.fetch(`${machine.origin}/`));
    transport.close();
    expect(await outcome).toBe("closed");
    await settle();
    expect(network.sockets[0]?.readyState).toBe(3);
  });

  it("shares one channel between every request to an identity", async () => {
    const { machine, network, transport } = setup();
    await Promise.all([
      transport.fetch(`${machine.origin}/a`),
      transport.fetch(`${machine.origin}/b`),
    ]);
    await transport.fetch(`${machine.origin}/c`);
    expect(network.sockets).toHaveLength(1);
    expect(network.heard.map((exchange) => exchange.head.target).sort()).toEqual([
      "/a",
      "/b",
      "/c",
    ]);
  });

  it("sends requests after a drain notice to a fresh channel while the open one finishes", async () => {
    let release: () => void = () => {};
    const held = new Promise<void>((resolve) => {
      release = resolve;
    });
    const { machine, network, transport } = setup({
      answer: async ({ head }) => {
        if (head.target === "/slow") await held;
        return { status: 200, body: new TextEncoder().encode(head.target) };
      },
    });
    const slow = transport.fetch(`${machine.origin}/slow`);
    await network.servedCount(1);
    await settle();
    network.served[0]?.notice("drain");
    await settle();
    const fresh = await transport.fetch(`${machine.origin}/fresh`);
    expect(await fresh.text()).toBe("/fresh");
    expect(network.sockets).toHaveLength(2);
    release();
    expect(await (await slow).text()).toBe("/slow");
  });

  it("sends a request the responder refused before answering again on a fresh channel", async () => {
    const { machine, network, transport } = setup();
    await transport.fetch(`${machine.origin}/first`);
    const first = network.served[0];
    if (first === undefined) throw new Error("no channel");
    first.refuseStreams = true;
    const response = await transport.fetch(`${machine.origin}/again`);
    expect(response.status).toBe(200);
    expect(network.sockets).toHaveLength(2);
  });

  it("opens a new channel once the old one closed", async () => {
    const { machine, network, transport } = setup();
    await transport.fetch(`${machine.origin}/`);
    network.served[0]?.channel.close();
    await settle();
    await transport.fetch(`${machine.origin}/`);
    expect(network.sockets).toHaveLength(2);
  });

  it("paces keepalives with the platform's clock only when the responder offers them", async () => {
    const offered = setup();
    await offered.transport.fetch(`${offered.machine.origin}/`);
    expect(
      offered.clock.timers.filter(
        (timer) => timer.ms === MESH_KEEPALIVE_INTERVAL_MS && !timer.stopped,
      ),
    ).toHaveLength(1);
    const plain = setup({
      behaviour: (_url, machine) => ({
        kind: "serve",
        machine,
        features: 0,
      }),
    });
    await plain.transport.fetch(`${plain.machine.origin}/`);
    expect(
      plain.clock.timers.filter(
        (timer) => timer.ms === MESH_KEEPALIVE_INTERVAL_MS && !timer.stopped,
      ),
    ).toHaveLength(0);
  });

  it("closes its channels on close and refuses later requests", async () => {
    const { machine, network, transport } = setup();
    await transport.fetch(`${machine.origin}/`);
    transport.close();
    await settle();
    expect(network.sockets[0]?.readyState).toBe(3);
    expect(await failureOf(transport.fetch(`${machine.origin}/`))).toBe("closed");
    expect(network.sockets).toHaveLength(1);
  });

  it("sends a refused request once more and then fails, whatever the responder does", async () => {
    const { machine, network, transport } = setup({ served: { refuseStreams: true } });
    expect(await failureOf(transport.fetch(`${machine.origin}/`))).toBe("closed");
    expect(network.sockets).toHaveLength(2);
  });
});

describe("mesh tickets", () => {
  it("keeps a ticket offered on an opening that failed, and offers it again", async () => {
    const machine = meshMachine();
    const { network, tickets, transport } = setup({
      machine,
      tickets: { [machine.fingerprint]: "t-1" },
      behaviour: () => ({ kind: "refuse" }),
    });
    await failureOf(transport.fetch(`${machine.origin}/`));
    await failureOf(transport.fetch(`${machine.origin}/`));
    await settle();
    expect(network.sockets.map((socket) => socket.protocols)).toEqual([
      ["t3-mesh", "t3-mesh-ticket.t-1"],
      ["t3-mesh", "t3-mesh-ticket.t-1"],
    ]);
    expect(tickets.stored.get(machine.fingerprint)?.ticket).toBe("t-1");
  });

  it("spends a ticket offered on an earlier route of an opening another route completed", async () => {
    const machine = meshMachine();
    const second = "ws://192.0.2.11/c";
    const { tickets, transport } = setup({
      machine,
      routes: [ROUTE, second],
      tickets: { [machine.fingerprint]: "t-1" },
      behaviour: (url, served) =>
        url === ROUTE ? { kind: "refuse" } : { kind: "serve", machine: served },
    });
    await transport.fetch(`${machine.origin}/`);
    await settle();
    expect(tickets.stored.has(machine.fingerprint)).toBe(false);
  });

  it("opens without a ticket when the store cannot load, and reports the failure", async () => {
    const failure = new Error("storage gone");
    const { machine, network, storeFailures, transport } = setup({
      store: (memory) => ({ ...memory, load: () => Promise.reject(failure) }),
    });
    expect((await transport.fetch(`${machine.origin}/`)).status).toBe(200);
    expect(network.sockets[0]?.protocols).toEqual(["t3-mesh"]);
    expect(storeFailures).toEqual([failure]);
  });

  it("opens without a ticket when the store never answers, once the store bound passes", async () => {
    const machine = meshMachine();
    const { clock, network, storeFailures, transport } = setup({
      machine,
      store: (memory) => ({ ...memory, load: () => new Promise(() => {}) }),
    });
    const outcome = transport.fetch(`${machine.origin}/`);
    await settle();
    clock.fire(MESH_TICKET_STORE_TIMEOUT_MS);
    expect((await outcome).status).toBe(200);
    expect(network.sockets[0]?.protocols).toEqual(["t3-mesh"]);
    expect(storeFailures).toHaveLength(1);
  });

  it("goes on after a save that never answers, once the store bound passes", async () => {
    const machine = meshMachine();
    const { clock, network, transport } = setup({
      machine,
      store: (memory) => ({ ...memory, save: () => new Promise(() => {}) }),
    });
    await transport.fetch(`${machine.origin}/`);
    network.served[0]?.notice("ticket t-2");
    network.served[0]?.notice("drain");
    await settle();
    const next = transport.fetch(`${machine.origin}/`);
    await settle();
    clock.fire(MESH_TICKET_STORE_TIMEOUT_MS);
    expect((await next).status).toBe(200);
  });

  it("never lets a save that answers after its bound overwrite a newer ticket", async () => {
    let saves = 0;
    let releaseFirst: () => void = () => {};
    const machine = meshMachine();
    const { clock, network, tickets, transport } = setup({
      machine,
      store: (memory) => ({
        ...memory,
        save: (fingerprint, ticket) => {
          saves += 1;
          if (saves > 1) return memory.save(fingerprint, ticket);
          return new Promise<void>((resolve) => {
            releaseFirst = () => void memory.save(fingerprint, ticket).then(resolve);
          });
        },
      }),
    });
    await transport.fetch(`${machine.origin}/`);
    network.served[0]?.notice("ticket t-1");
    await settle();
    clock.fire(MESH_TICKET_STORE_TIMEOUT_MS);
    network.served[0]?.notice("ticket t-2");
    await settle();
    releaseFirst();
    await settle();
    expect(tickets.stored.get(machine.fingerprint)?.ticket).toBe("t-2");
  });

  it("reports a store call that fails after its bound only once", async () => {
    let failLate: () => void = () => {};
    const { clock, machine, storeFailures, transport } = setup({
      store: (memory) => ({
        ...memory,
        load: () =>
          new Promise((_resolve, reject) => {
            failLate = () => reject(new Error("failed late"));
          }),
      }),
    });
    const outcome = transport.fetch(`${machine.origin}/`);
    await settle();
    clock.fire(MESH_TICKET_STORE_TIMEOUT_MS);
    expect((await outcome).status).toBe(200);
    failLate();
    await settle();
    expect(storeFailures).toHaveLength(1);
  });

  // A store call stalled past its bound must not hold what comes after it: loads go without a ticket at once, and writes wait, keeping only the latest per identity.
  it("opens at once without a ticket while a store call is stalled, and loads nothing more", async () => {
    let loads = 0;
    const { clock, machine, network, storeFailures, transport } = setup({
      store: (memory) => ({
        ...memory,
        load: () => {
          loads += 1;
          return new Promise(() => {});
        },
      }),
    });
    const first = transport.fetch(`${machine.origin}/`);
    await settle();
    clock.fire(MESH_TICKET_STORE_TIMEOUT_MS);
    expect((await first).status).toBe(200);
    network.served[0]?.notice("drain");
    await settle();
    // No timer fires: a load while the store is stalled does not wait for one.
    expect((await transport.fetch(`${machine.origin}/`)).status).toBe(200);
    expect(loads).toBe(1);
    expect(storeFailures).toHaveLength(1);
  });

  it("keeps only the latest ticket to save while the store is stalled, and saves it once the store answers", async () => {
    let release: () => void = () => {};
    let saves = 0;
    const machine = meshMachine();
    const { clock, network, tickets, transport } = setup({
      machine,
      store: (memory) => ({
        ...memory,
        save: (fingerprint, ticket) => {
          saves += 1;
          if (saves > 1) return memory.save(fingerprint, ticket);
          return new Promise<void>((resolve) => {
            release = () => void memory.save(fingerprint, ticket).then(resolve);
          });
        },
      }),
    });
    await transport.fetch(`${machine.origin}/`);
    network.served[0]?.notice("ticket t-1");
    await settle();
    clock.fire(MESH_TICKET_STORE_TIMEOUT_MS);
    network.served[0]?.notice("ticket t-2");
    network.served[0]?.notice("ticket t-3");
    await settle();
    expect(saves).toBe(1);
    release();
    await settle();
    expect(saves).toBe(2);
    expect(tickets.stored.get(machine.fingerprint)?.ticket).toBe("t-3");
  });

  it("keeps a ticket queued before a store call stalled, and saves it once the store answers", async () => {
    let release: () => void = () => {};
    let saves = 0;
    const machine = meshMachine();
    const { clock, network, tickets, transport } = setup({
      machine,
      store: (memory) => ({
        ...memory,
        save: (fingerprint, ticket) => {
          saves += 1;
          if (saves > 1) return memory.save(fingerprint, ticket);
          return new Promise<void>((resolve) => {
            release = () => void memory.save(fingerprint, ticket).then(resolve);
          });
        },
      }),
    });
    await transport.fetch(`${machine.origin}/`);
    network.served[0]?.notice("ticket t-1");
    network.served[0]?.notice("ticket t-2");
    await settle();
    // t-2 was queued while t-1's save ran, before that save passed its bound.
    clock.fire(MESH_TICKET_STORE_TIMEOUT_MS);
    release();
    await settle();
    expect(tickets.stored.get(machine.fingerprint)?.ticket).toBe("t-2");
  });

  it("starts a store call's bound when the call starts, not when it is queued", async () => {
    let releaseSave: () => void = () => {};
    const machine = meshMachine();
    const { network, storeFailures, transport } = setup({
      machine,
      store: (memory) => ({
        ...memory,
        save: (fingerprint, ticket) =>
          new Promise<void>((resolve) => {
            releaseSave = () => void memory.save(fingerprint, ticket).then(resolve);
          }),
      }),
    });
    await transport.fetch(`${machine.origin}/`);
    network.served[0]?.notice("ticket t-1");
    network.served[0]?.notice("drain");
    await settle();
    // The save is slow but within its bound; the load queues behind it.
    const next = transport.fetch(`${machine.origin}/`);
    await settle();
    releaseSave();
    expect((await next).status).toBe(200);
    expect(storeFailures).toHaveLength(0);
    expect(network.sockets[1]?.protocols).toEqual(["t3-mesh", "t3-mesh-ticket.t-1"]);
  });

  it("bounds a store call within a route's own handshake bound", () => {
    expect(MESH_TICKET_STORE_TIMEOUT_MS).toBeLessThan(MESH_CHANNEL_OPEN_TIMEOUT_MS);
  });

  it("keeps working when the failure callback itself throws", async () => {
    let loads = 0;
    const machine = meshMachine();
    const network = fakeMeshNetwork(() => ({ kind: "serve", machine }));
    const clock = manualClock();
    const memory = memoryTickets();
    const thrown: Array<unknown> = [];
    const transport = createMeshClientTransport({
      webSocket: network.webSocket,
      crypto: seededRandom().crypto,
      nowSeconds: clock.nowSeconds,
      every: clock.every,
      tickets: {
        ...memory.store,
        load: async (fingerprint) => {
          loads += 1;
          if (loads === 1) throw new Error("load failed");
          return memory.store.load(fingerprint);
        },
      },
      onTicketStoreFailure: () => {
        throw new Error("callback threw");
      },
      identities: () => ({
        identityPublicKey: machine.identity.publicKey,
        environmentId: machine.environmentId,
        routes: [ROUTE],
      }),
    });
    // The callback's throw surfaces in its own microtask, as an event listener's does; the test takes it in place of the runner.
    const runner = process.listeners("uncaughtException");
    process.removeAllListeners("uncaughtException");
    process.on("uncaughtException", (error) => thrown.push(error));
    try {
      expect((await transport.fetch(`${machine.origin}/`)).status).toBe(200);
      network.served[0]?.notice("drain");
      await settle();
      expect((await transport.fetch(`${machine.origin}/`)).status).toBe(200);
      expect(loads).toBe(2);
      await settle();
      expect(thrown.map(String)).toEqual(["Error: callback threw"]);
    } finally {
      process.removeAllListeners("uncaughtException");
      for (const listener of runner) process.on("uncaughtException", listener);
    }
  });

  it("reports a store that fails to save and keeps using it", async () => {
    let saves = 0;
    const { machine, network, storeFailures, tickets, transport } = setup({
      store: (memory) => ({
        ...memory,
        save: (fingerprint, ticket) => {
          saves += 1;
          if (saves === 1) throw new Error("save threw");
          return memory.save(fingerprint, ticket);
        },
      }),
    });
    await transport.fetch(`${machine.origin}/`);
    network.served[0]?.notice("ticket t-2");
    network.served[0]?.notice("ticket t-3");
    await settle();
    expect(storeFailures).toHaveLength(1);
    expect(tickets.stored.get(machine.fingerprint)?.ticket).toBe("t-3");
  });

  it("loads a ticket only after a save in flight has landed", async () => {
    let releaseSave: () => void = () => {};
    const saving = new Promise<void>((resolve) => {
      releaseSave = resolve;
    });
    const { machine, network, transport } = setup({
      store: (memory) => ({
        ...memory,
        save: async (fingerprint, ticket) => {
          await saving;
          return memory.save(fingerprint, ticket);
        },
      }),
    });
    await transport.fetch(`${machine.origin}/`);
    network.served[0]?.notice("ticket t-2");
    network.served[0]?.notice("drain");
    await settle();
    const next = transport.fetch(`${machine.origin}/`);
    await settle();
    releaseSave();
    await next;
    expect(network.sockets[1]?.protocols).toEqual(["t3-mesh", "t3-mesh-ticket.t-2"]);
  });

  it("offers no stored ticket that is not a subprotocol token", async () => {
    const machine = meshMachine();
    const { network, transport } = setup({
      machine,
      tickets: { [machine.fingerprint]: "bad ticket" },
    });
    await transport.fetch(`${machine.origin}/`);
    expect(network.sockets[0]?.protocols).toEqual(["t3-mesh"]);
  });

  it("keeps the ticket a channel issues as it opens in place of the spent one", async () => {
    const machine = meshMachine();
    const { tickets, transport } = setup({
      machine,
      tickets: { [machine.fingerprint]: "t-1" },
      served: { ticketOnOpen: "t-2" },
    });
    await transport.fetch(`${machine.origin}/`);
    await settle();
    expect(tickets.stored.get(machine.fingerprint)?.ticket).toBe("t-2");
  });

  it("offers the stored ticket as a subprotocol and forgets it once spent", async () => {
    const machine = meshMachine();
    const { network, tickets, transport } = setup({
      machine,
      tickets: { [machine.fingerprint]: "t-1" },
    });
    await transport.fetch(`${machine.origin}/`);
    await settle();
    expect(network.sockets[0]?.protocols).toEqual(["t3-mesh", "t3-mesh-ticket.t-1"]);
    expect(tickets.stored.has(machine.fingerprint)).toBe(false);
  });

  it("keeps the ticket a channel issues, under its issuer's fingerprint", async () => {
    const machine = meshMachine();
    const { network, tickets, transport } = setup({
      machine,
      tickets: { [machine.fingerprint]: "t-1" },
    });
    await transport.fetch(`${machine.origin}/`);
    network.served[0]?.notice("ticket t-2");
    await settle();
    expect(tickets.stored.get(machine.fingerprint)?.ticket).toBe("t-2");
    expect([...tickets.stored.keys()]).toEqual([machine.fingerprint]);
  });

  it("keeps no ticket that cannot travel as a subprotocol token", async () => {
    const { machine, network, tickets, transport } = setup();
    await transport.fetch(`${machine.origin}/`);
    network.served[0]?.notice("ticket bad ticket");
    await settle();
    expect(tickets.stored.size).toBe(0);
  });

  // A ticket rides the outer upgrade before the route's identity is checked, so it goes only to the route whose channel verified the identity and issued it: a hint address that never did gets none.
  it("offers a ticket only on the route that earned it", async () => {
    const machine = meshMachine();
    const earned = "ws://192.0.2.11/c";
    const { network, transport } = setup({
      machine,
      routes: [ROUTE, earned],
      tickets: { [machine.fingerprint]: { ticket: "t-1", route: earned } },
      behaviour: (url, served) =>
        url === ROUTE ? { kind: "refuse" } : { kind: "serve", machine: served },
    });
    await transport.fetch(`${machine.origin}/`);
    expect(network.sockets.map((socket) => [socket.url, socket.protocols])).toEqual([
      [ROUTE, ["t3-mesh"]],
      [earned, ["t3-mesh", "t3-mesh-ticket.t-1"]],
    ]);
  });

  it("offers no ticket to another machine at a hint address", async () => {
    const machine = meshMachine();
    const impostor = meshMachine();
    const hint = "ws://192.0.2.12/c";
    const { network, transport } = setup({
      machine,
      routes: [hint],
      tickets: { [machine.fingerprint]: "t-1" },
      behaviour: () => ({ kind: "serve", machine: impostor }),
    });
    expect(await failureOf(transport.fetch(`${machine.origin}/`))).toBe("identity_refused");
    expect(network.sockets.map((socket) => socket.protocols)).toEqual([["t3-mesh"]]);
  });

  it("keeps a ticket with the route whose channel verified the identity and issued it", async () => {
    const machine = meshMachine();
    const second = "ws://192.0.2.11/c";
    const { network, tickets, transport } = setup({
      machine,
      routes: [ROUTE, second],
      behaviour: (url, served) =>
        url === ROUTE ? { kind: "refuse" } : { kind: "serve", machine: served },
    });
    await transport.fetch(`${machine.origin}/`);
    network.served[0]?.notice("ticket t-2");
    await settle();
    expect(tickets.stored.get(machine.fingerprint)).toEqual({ ticket: "t-2", route: second });
  });

  it("keeps a stored ticket that this opening did not spend", async () => {
    const machine = meshMachine();
    const { tickets, transport } = setup({
      machine,
      tickets: { [machine.fingerprint]: { ticket: "t-1", route: "ws://192.0.2.99/c" } },
    });
    await transport.fetch(`${machine.origin}/`);
    await settle();
    expect(tickets.stored.get(machine.fingerprint)?.ticket).toBe("t-1");
  });

  it("never puts a ticket in a failure's detail", async () => {
    const impostor = meshMachine();
    const machine = meshMachine({ signer: impostor.identity.privateKey });
    const { transport } = setup({ machine, tickets: { [machine.fingerprint]: "secret-ticket" } });
    const error = await transport.fetch(`${machine.origin}/`).catch((caught: unknown) => caught);
    expect(String(isMeshTransportError(error) ? error.detail : error)).not.toContain(
      "secret-ticket",
    );
  });
});

describe("mesh initiator outcomes", () => {
  it("treats a reply without a feature list as the pinned machine being incompatible, and stops", async () => {
    const second = "ws://192.0.2.11/c";
    const { machine, network, transport } = setup({
      routes: [ROUTE, second],
      behaviour: (url, served) =>
        url === ROUTE
          ? { kind: "serve", machine: served, reply: "featureless" }
          : { kind: "refuse" },
    });
    expect(await failureOf(transport.fetch(`${machine.origin}/`))).toBe("incompatible");
    expect(network.sockets).toHaveLength(1);
  });

  it("treats a fault on this side during the handshake as transient", async () => {
    const { machine, transport, network } = setup({
      routes: [ROUTE, "ws://192.0.2.11/c"],
      crypto: (crypto) => ({
        ...crypto,
        x25519SharedSecret: () => {
          throw new Error("primitive failed");
        },
      }),
    });
    expect(await failureOf(transport.fetch(`${machine.origin}/`))).toBe("unreachable");
    expect(network.sockets).toHaveLength(2);
  });
});

describe("mesh device faults", () => {
  // A clock reading that is not whole seconds is this device's own input, the same on every route: blocking, and the opening stops at its first dial.
  it("stops at its first dial on a clock reading that is not whole seconds", async () => {
    const { machine, network, transport } = setup({
      routes: [ROUTE, "ws://192.0.2.11/c"],
      nowSeconds: () => NOW + 0.5,
    });
    const failure = await failureOf(transport.fetch(`${machine.origin}/`));
    expect(failure).toBe("invalid_request");
    expect(meshFailureIsBlocking(failure)).toBe(true);
    expect(network.sockets).toHaveLength(1);
  });

  it("refuses a pinned key that is not an Ed25519 public key before dialling", async () => {
    const { machine, network, transport } = setup({ pinnedKey: new Uint8Array(31) });
    expect(await failureOf(transport.fetch(`${machine.origin}/`))).toBe("invalid_request");
    expect(network.sockets).toHaveLength(0);
  });
});

describe("mesh aborts", () => {
  const DARK = "ws://192.0.2.60/c";

  it("rejects a request aborted while its channel opens with the signal's reason, at once", async () => {
    const { machine, transport } = setup({ routes: [DARK], behaviour: () => ({ kind: "dark" }) });
    const controller = new AbortController();
    const outcome = transport.fetch(`${machine.origin}/`, { signal: controller.signal });
    await settle();
    controller.abort(new Error("left while opening"));
    await expect(outcome).rejects.toThrow("left while opening");
  });

  it("rejects a socket aborted while its channel opens with the signal's reason, at once", async () => {
    const { machine, transport } = setup({ routes: [DARK], behaviour: () => ({ kind: "dark" }) });
    const counted = countingSignal();
    const outcome = transport.connectWebSocket(`${machine.origin.replace("http:", "ws:")}/ws`, {
      protocols: [],
      signal: counted.signal,
    });
    await settle();
    counted.abort();
    await expect(outcome).rejects.toBe(counted.signal.reason);
    expect(counted.live()).toBe(0);
  });

  it("rejects a socket whose signal is already aborted and dials nothing", async () => {
    const { machine, network, transport } = setup();
    const counted = countingSignal();
    counted.abort();
    await expect(
      transport.connectWebSocket(`${machine.origin.replace("http:", "ws:")}/ws`, {
        protocols: [],
        signal: counted.signal,
      }),
    ).rejects.toBe(counted.signal.reason);
    expect(network.sockets).toHaveLength(0);
  });

  it("keeps the channel an aborted request was opening for the next request", async () => {
    const { machine, network, transport } = setup();
    const controller = new AbortController();
    const aborted = transport.fetch(`${machine.origin}/`, { signal: controller.signal });
    controller.abort(new Error("left"));
    await expect(aborted).rejects.toThrow("left");
    expect((await transport.fetch(`${machine.origin}/`)).status).toBe(200);
    expect(network.sockets).toHaveLength(1);
  });

  it("leaves no abort listener on a signal once its request is woken and done", async () => {
    let release: () => void = () => {};
    const held = new Promise<void>((resolve) => {
      release = resolve;
    });
    const { machine, network, transport } = setup({
      answer: async () => {
        await held;
        return { status: 200 };
      },
    });
    const busy = Array.from({ length: 32 }, (_, index) =>
      transport.fetch(`${machine.origin}/${index}`),
    );
    while (network.heard.length < 32) await settle(1);
    const counted = countingSignal();
    const queued = transport.connectWebSocket(`${machine.origin.replace("http:", "ws:")}/ws`, {
      protocols: [],
      signal: counted.signal,
    });
    await settle();
    release();
    await Promise.all(busy);
    const socket = await queued;
    expect(counted.live()).toBe(0);
    await socket.close();
  });

  it("wakes one queued request per freed slot", async () => {
    const releases = new Map<string, () => void>();
    const { machine, network, transport } = setup({
      answer: ({ head }) =>
        new Promise((resolve) => releases.set(head.target, () => resolve({ status: 200 }))),
    });
    const busy = Array.from({ length: 32 }, (_, index) =>
      transport.fetch(`${machine.origin}/${index}`),
    );
    while (network.heard.length < 32) await settle(1);
    const signals = Array.from({ length: 50 }, () => countingSignal());
    const queued = signals.map((counted, index) =>
      transport
        .connectWebSocket(`${machine.origin.replace("http:", "ws:")}/q${index}`, {
          protocols: [],
          signal: counted.signal,
        })
        .catch(() => undefined),
    );
    await settle();
    const before = signals.map((counted) => counted.counts.added);
    releases.get("/0")?.();
    await busy[0];
    await settle(200);
    // One woken request takes the slot and starts its handshake; no other waiter queues again.
    const changed = signals.filter((counted, index) => counted.counts.added !== before[index]);
    expect(changed).toHaveLength(1);
    expect(network.heard.filter((exchange) => exchange.head.target.startsWith("/q"))).toHaveLength(
      1,
    );
    transport.close();
    await Promise.allSettled([...busy, ...queued]);
  });
});

describe("mesh socket failures", () => {
  it("gives a socket whose every stream is refused the transient kind a fetch gets", async () => {
    const { machine, transport } = setup({ served: { refuseStreams: true } });
    expect(await failureOf(transport.fetch(`${machine.origin}/`))).toBe("closed");
    const socket = transport.connectWebSocket(`${machine.origin.replace("http:", "ws:")}/ws`, {
      protocols: [],
      signal: new AbortController().signal,
    });
    expect(await failureOf(socket)).toBe("closed");
  });

  // A status answer to the upgrade is the server's own word on the request, mapped as the server means it: only a route that cannot serve the socket at all is the machine being incompatible.
  it.each<[string, MeshTransportFailure]>([
    ["/status/401", "credential_refused"],
    ["/status/403", "permission_refused"],
    ["/status/408", "server_error"],
    ["/status/429", "busy"],
    ["/status/503", "busy"],
    ["/status/500", "server_error"],
    ["/status/502", "server_error"],
    ["/status/504", "server_error"],
    ["/status/400", "incompatible"],
    ["/status/404", "incompatible"],
    ["/status/426", "incompatible"],
    ["/bad-accept", "incompatible"],
  ])("maps a socket upgrade answered at %s to %s", async (path, expected) => {
    const { machine, transport } = setup();
    const socket = transport.connectWebSocket(`${machine.origin.replace("http:", "ws:")}${path}`, {
      protocols: [],
      signal: new AbortController().signal,
    });
    expect(await failureOf(socket)).toBe(expected);
  });

  it.each<[string, number | undefined]>([
    ["30", 30],
    ["0", 0],
    ["soon", undefined],
    ["-5", undefined],
    ["Wed, 21 Oct 2015 07:28:00 GMT", undefined],
    ["99999999999999999999", undefined],
    ["9".repeat(400), undefined],
  ])("reads a busy answer's retry-after of %j as %j seconds", async (value, seconds) => {
    const { machine, transport } = setup();
    const error = await transport
      .connectWebSocket(
        `${machine.origin.replace("http:", "ws:")}/status/503?retry-after=${encodeURIComponent(value)}`,
        { protocols: [], signal: new AbortController().signal },
      )
      .catch((caught: unknown) => caught);
    expect(isMeshTransportError(error) && error.failure).toBe("busy");
    expect(isMeshTransportError(error) ? error.retryAfterSeconds : "not a mesh error").toBe(
      seconds,
    );
  });

  it("gives a busy answer without retry-after no delay of its own", async () => {
    const { machine, transport } = setup();
    const error = await transport
      .connectWebSocket(`${machine.origin.replace("http:", "ws:")}/status/503`, {
        protocols: [],
        signal: new AbortController().signal,
      })
      .catch((caught: unknown) => caught);
    expect(
      isMeshTransportError(error) ? error.retryAfterSeconds : "not a mesh error",
    ).toBeUndefined();
  });

  it("refuses a socket offering a subprotocol that is not a token, as a request the caller got wrong", async () => {
    const { machine, transport } = setup();
    const socket = transport.connectWebSocket(`${machine.origin.replace("http:", "ws:")}/ws`, {
      protocols: ["not a token"],
      signal: new AbortController().signal,
    });
    expect(await failureOf(socket)).toBe("invalid_request");
  });

  it("fails a socket whose random source fails once its channel is open, as random_failed", async () => {
    const random = seededRandom(9);
    let failing = false;
    const { machine, transport } = setup({
      randomBytes: (length) => {
        if (failing) throw new Error("no entropy");
        return random.randomBytes(length);
      },
    });
    await transport.fetch(`${machine.origin}/`);
    failing = true;
    const socket = transport.connectWebSocket(`${machine.origin.replace("http:", "ws:")}/ws`, {
      protocols: [],
      signal: new AbortController().signal,
    });
    expect(await failureOf(socket)).toBe("random_failed");
  });

  it("rejects a socket aborted during its upgrade with the signal's reason", async () => {
    const { machine, network, transport } = setup();
    const counted = countingSignal();
    const socket = transport.connectWebSocket(`${machine.origin.replace("http:", "ws:")}/held`, {
      protocols: [],
      signal: counted.signal,
    });
    while (network.heard.length < 1) await settle(1);
    counted.abort();
    await expect(socket).rejects.toBe(counted.signal.reason);
  });

  it("gives a socket whose channel closes during the upgrade a transient kind", async () => {
    const { machine, network, transport } = setup();
    const socket = transport.connectWebSocket(`${machine.origin.replace("http:", "ws:")}/held`, {
      protocols: [],
      signal: new AbortController().signal,
    });
    while (network.heard.length < 1) await settle(1);
    network.served[0]?.channel.close();
    expect(await failureOf(socket)).toBe("closed");
  });
});

describe("mesh sockets", () => {
  it("opens an RPC socket over a stream and echoes messages", async () => {
    const { machine, network, transport } = setup();
    const socket = await transport.connectWebSocket(
      `${machine.origin.replace("http:", "ws:")}/ws`,
      {
        protocols: ["t3"],
        signal: new AbortController().signal,
      },
    );
    expect(socket.protocol).toBe("t3");
    await socket.send("hello");
    expect(await socket.receive()).toEqual({ type: "text", data: "hello" });
    const close = await socket.close(1000);
    expect(close.code).toBe(1000);
    expect(network.heard[0]?.head.target).toBe("/ws");
  });

  it("gives up a close the server never answers at the close bound", async () => {
    const { machine, clock, transport } = setup();
    const socket = await transport.connectWebSocket(
      `${machine.origin.replace("http:", "ws:")}/ws`,
      {
        protocols: [],
        signal: new AbortController().signal,
      },
    );
    await socket.send("mute");
    const closing = socket.close(1000);
    await settle();
    clock.fire(MESH_SOCKET_CLOSE_TIMEOUT_MS);
    expect(await closing).toMatchObject({ code: 1006, clean: false });
  });

  it("bounds messages at one frame part when frame parts are on", async () => {
    const { machine, transport } = setup();
    const url = `${machine.origin.replace("http:", "ws:")}/ws?frameParts=1`;
    const socket = await transport.connectWebSocket(url, {
      protocols: [],
      signal: new AbortController().signal,
    });
    await socket.send(`big:${SOCKET_FRAME_PART_BYTES}`);
    expect((await socket.receive()).type).toBe("text");
    await socket.send(`big:${SOCKET_FRAME_PART_BYTES + 1}`);
    await expect(socket.receive()).rejects.toMatchObject({ reason: "message_too_big" });
  });

  it("carries messages over one frame part without frame parts", async () => {
    const { machine, transport } = setup();
    const socket = await transport.connectWebSocket(
      `${machine.origin.replace("http:", "ws:")}/ws`,
      {
        protocols: [],
        signal: new AbortController().signal,
      },
    );
    await socket.send(`big:${SOCKET_FRAME_PART_BYTES * 2}`);
    expect((await socket.receive()).type).toBe("text");
  });

  it.each([
    ["an http URL", (origin: string) => `${origin}/ws`],
    ["a port", (origin: string) => `${origin.replace("http:", "ws:")}:80/ws`],
  ])("refuses a socket URL with %s", async (_name, make) => {
    const { machine, network, transport } = setup();
    const outcome = transport.connectWebSocket(make(machine.origin), {
      protocols: [],
      signal: new AbortController().signal,
    });
    expect(await failureOf(outcome)).toBe("invalid_request");
    expect(network.sockets).toHaveLength(0);
  });

  it("shares the channel requests use", async () => {
    const { machine, network, transport } = setup();
    await transport.fetch(`${machine.origin}/`);
    await transport.connectWebSocket(`${machine.origin.replace("http:", "ws:")}/ws`, {
      protocols: [],
      signal: new AbortController().signal,
    });
    expect(network.sockets).toHaveLength(1);
  });
});
