import type { MeshAbortSignal } from "@t3tools/shared/mesh/httpClient";
import { meshHostFingerprint } from "@t3tools/shared/mesh/origin";
import type { MeshWebSocket } from "@t3tools/shared/mesh/webSocketClient";
import type * as Socket from "effect/socket/Socket";

import { MeshTransportError } from "./failure.ts";

const MESH_DOMAIN = "t3-mesh.invalid";
// The authority as written, before the URL parser drops a default port from it.
const AUTHORITY = /^[A-Za-z][A-Za-z0-9+.-]*:\/\/([^/?#\\]*)/u;

/** A platform's WebSocket constructor, the shape `Socket.WebSocketConstructor` provides. */
export type WebSocketConstructor = (
  url: string,
  options?: Socket.WebSocketConstructorOptions,
) => Socket.WebSocketLike;

/** The shape of the platform's `fetch`, which `FetchHttpClient.Fetch` takes. */
export type MeshFetch = (input: RequestInfo | URL, init?: RequestInit) => Promise<Response>;

/** What `routeMeshWebSockets` asks of the mesh transport, so this module needs none of its code. */
export interface MeshSocketOpener {
  connectWebSocket(
    url: string,
    options: { readonly protocols: ReadonlyArray<string>; readonly signal: MeshAbortSignal },
  ): Promise<MeshWebSocket>;
}

/**
 * Whether `url` names a host in the mesh domain, well formed or not, a trailing dot included. Such a URL never resolves, so it may go only through a channel: never to the platform's `fetch` or WebSocket, where even a refused lookup would leak the name.
 */
export function isMeshUrl(url: string): boolean {
  const parsed = URL.parse(url);
  if (parsed === null) return false;
  const host = parsed.hostname.endsWith(".") ? parsed.hostname.slice(0, -1) : parsed.hostname;
  return host === MESH_DOMAIN || host.endsWith(`.${MESH_DOMAIN}`);
}

/** A request URL for one mesh origin, as the channel carries it. */
export interface MeshTarget {
  /** The origin's fingerprint, as its host name spells it. */
  readonly fingerprint: string;
  readonly url: URL;
}

/**
 * The mesh origin `url` addresses with `scheme` (`http:` for requests, `ws:` for sockets), or why it can never go through a channel. A mesh origin carries no port at all, so an explicit default port is refused before the URL parser drops it: React Native keeps it in the `Origin` it derives while `Host` drops it, and a DPoP proof signed for it would not match the URL the server rebuilds.
 */
export function meshTarget(url: string, scheme: "http:" | "ws:"): MeshTarget | MeshTransportError {
  const invalid = (detail: string) =>
    new MeshTransportError({ failure: "invalid_request", detail });
  const parsed = URL.parse(url);
  if (parsed === null) return invalid("The URL does not parse.");
  if (parsed.protocol !== scheme) return invalid(`A mesh origin is reached with ${scheme} only.`);
  if (parsed.username !== "" || parsed.password !== "") {
    return invalid("A mesh URL carries no credentials.");
  }
  const fingerprint = meshHostFingerprint(parsed.hostname);
  if (fingerprint === undefined) return invalid("The host is not a mesh origin.");
  if (AUTHORITY.exec(url)?.[1]?.toLowerCase() !== parsed.hostname) {
    return invalid("A mesh URL carries no port.");
  }
  parsed.hash = "";
  return { fingerprint, url: parsed };
}

/** The URL a `fetch` call names, from a string, a `URL` or a `Request`. */
export function requestUrl(input: RequestInfo | URL): string {
  return typeof input === "string" ? input : "url" in input ? input.url : input.href;
}

/**
 * The platform's `fetch` with mesh origins carried by the mesh transport, which `load` brings in on the first mesh request, so a client that never names a mesh origin never loads its code. Every other request goes to `platformFetch` untouched.
 */
export function routeMeshFetch(
  platformFetch: MeshFetch,
  load: () => Promise<{ readonly fetch: MeshFetch }>,
): MeshFetch {
  return (input, init) => {
    if (!isMeshUrl(requestUrl(input))) return platformFetch(input, init);
    return load().then((mesh) => mesh.fetch(input, init));
  };
}

/**
 * The platform's WebSocket constructor with mesh origins opened as `MeshSocket`s over the mesh transport, which `load` brings in on the first mesh socket. Every other URL goes to `platform` untouched.
 */
export function routeMeshWebSockets(
  platform: WebSocketConstructor,
  load: () => Promise<MeshSocketOpener>,
): WebSocketConstructor {
  return (url, options) => {
    if (!isMeshUrl(url)) return platform(url, options);
    if (options !== undefined && typeof options !== "string" && !Array.isArray(options)) {
      throw new TypeError("A mesh socket takes subprotocols only; its headers travel inside.");
    }
    const protocols =
      options === undefined ? [] : typeof options === "string" ? [options] : options;
    return new MeshSocket(url, (signal) =>
      load().then((mesh) => mesh.connectWebSocket(url, { protocols, signal })),
    );
  };
}

type SocketEventType = "open" | "message" | "error" | "close";

interface Listener {
  readonly listener: (event: Socket.WebSocketEvent) => void;
  readonly once: boolean;
}

/** An abort signal the socket owns, so the adapter needs no platform `AbortController`. */
function abortSignal() {
  const listeners = new Set<() => void>();
  const signal = {
    aborted: false,
    addEventListener: (_type: "abort", listener: () => void) => void listeners.add(listener),
    removeEventListener: (_type: "abort", listener: () => void) => void listeners.delete(listener),
  };
  const abort = () => {
    if (signal.aborted) return;
    signal.aborted = true;
    for (const listener of listeners) listener();
  };
  return { signal, abort };
}

/**
 * A WebSocket over a mesh stream with the subset of the WHATWG API Effect's socket layer reads, so `RpcSession` and every other socket user runs over a channel unchanged. Messages are pulled from the stream only while the socket is not paused, so Effect's buffer bound reaches the server as stream credit. A failure to connect dispatches `error` carrying the `MeshTransportError` (or the WebSocket client's error) as `error`, then `close` with 1006.
 */
export class MeshSocket implements Socket.WebSocketLike {
  static readonly CONNECTING = 0;
  static readonly OPEN = 1;
  static readonly CLOSING = 2;
  static readonly CLOSED = 3;

  readonly url: string;
  readyState: number = MeshSocket.CONNECTING;
  protocol = "";
  binaryType = "arraybuffer";
  isPaused = false;

  readonly #listeners = new Map<SocketEventType, Array<Listener>>();
  readonly #abort: () => void;
  #socket: MeshWebSocket | undefined;
  #pulling = false;

  constructor(url: string, connect: (signal: MeshAbortSignal) => Promise<MeshWebSocket>) {
    this.url = url;
    const { signal, abort } = abortSignal();
    this.#abort = abort;
    connect(signal).then(
      (socket) => {
        if (this.readyState !== MeshSocket.CONNECTING) {
          void socket.close().catch(() => {});
          return;
        }
        this.#socket = socket;
        this.protocol = socket.protocol ?? "";
        this.readyState = MeshSocket.OPEN;
        this.#dispatch("open", { type: "open" });
        this.#pull();
      },
      (error: unknown) => this.#fail(error),
    );
  }

  addEventListener(
    type: SocketEventType,
    listener: (event: Socket.WebSocketEvent) => void,
    options?: { readonly once?: boolean },
  ): void {
    const entries = this.#listeners.get(type) ?? [];
    if (entries.some((entry) => entry.listener === listener)) return;
    entries.push({ listener, once: options?.once === true });
    this.#listeners.set(type, entries);
  }

  removeEventListener(type: SocketEventType, listener: (event: Socket.WebSocketEvent) => void) {
    const entries = this.#listeners.get(type);
    if (entries === undefined) return;
    this.#listeners.set(
      type,
      entries.filter((entry) => entry.listener !== listener),
    );
  }

  send(data: string | Uint8Array<ArrayBuffer>): void {
    if (this.readyState === MeshSocket.CONNECTING) {
      throw new Error("InvalidStateError: WebSocket is still connecting");
    }
    // Browsers drop writes after close instead of throwing.
    if (this.readyState !== MeshSocket.OPEN || this.#socket === undefined) return;
    this.#socket.send(data).catch((error: unknown) => this.#fail(error));
  }

  close(code = 1000, reason = ""): void {
    if (this.readyState >= MeshSocket.CLOSING) return;
    const socket = this.#socket;
    this.readyState = MeshSocket.CLOSING;
    if (socket === undefined) {
      this.#abort();
      return this.#closed({ code: 1006, reason: "", wasClean: false });
    }
    socket.close(code, reason).then(
      (close) => this.#closed({ code: close.code, reason: close.reason, wasClean: close.clean }),
      (error: unknown) => this.#fail(error),
    );
  }

  pause(): void {
    this.isPaused = true;
  }

  resume(): void {
    this.isPaused = false;
    this.#pull();
  }

  #pull(): void {
    const socket = this.#socket;
    if (this.#pulling || this.isPaused || socket === undefined) return;
    if (this.readyState !== MeshSocket.OPEN) return;
    this.#pulling = true;
    socket.receive().then(
      (event) => {
        this.#pulling = false;
        switch (event.type) {
          case "text":
          case "binary":
            if (this.readyState === MeshSocket.OPEN) {
              this.#dispatch("message", { type: "message", data: event.data });
            }
            return this.#pull();
          case "pong":
            return this.#pull();
          case "close":
            return this.#closed({ code: event.code, reason: event.reason, wasClean: event.clean });
        }
      },
      (error: unknown) => {
        this.#pulling = false;
        this.#fail(error);
      },
    );
  }

  #fail(error: unknown): void {
    if (this.readyState === MeshSocket.CLOSED) return;
    this.#dispatch("error", {
      type: "error",
      error,
      message: error instanceof Error ? error.message : String(error),
    });
    const code =
      typeof error === "object" && error !== null && "closeCode" in error
        ? error.closeCode
        : undefined;
    this.#closed({ code: typeof code === "number" ? code : 1006, reason: "", wasClean: false });
  }

  #closed(event: { readonly code: number; readonly reason: string; readonly wasClean: boolean }) {
    if (this.readyState === MeshSocket.CLOSED) return;
    this.readyState = MeshSocket.CLOSED;
    this.#dispatch("close", { type: "close", ...event });
  }

  #dispatch(type: SocketEventType, event: Socket.WebSocketEvent & Record<string, unknown>): void {
    const entries = this.#listeners.get(type);
    if (entries === undefined || entries.length === 0) return;
    this.#listeners.set(
      type,
      entries.filter((entry) => !entry.once),
    );
    for (const entry of entries) entry.listener(event);
  }
}
