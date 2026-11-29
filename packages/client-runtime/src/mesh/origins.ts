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

/** An abort signal with the reason an aborted request rejects with: the DOM's, or the one a `MeshSocket` makes. */
export interface MeshQueueSignal extends MeshAbortSignal {
  readonly reason: unknown;
}

/** What `routeMeshWebSockets` asks of the mesh transport, so this module needs none of its code. */
export interface MeshSocketOpener {
  connectWebSocket(
    url: string,
    options: { readonly protocols: ReadonlyArray<string>; readonly signal: MeshQueueSignal },
  ): Promise<MeshWebSocket>;
}

// Dots IDNA maps to a full stop: ideographic, fullwidth and halfwidth ideographic.
const IDNA_DOTS = /[\u3002\uFF0E\uFF61]/gu;

function inMeshDomain(host: string): boolean {
  const bare = host.replace(/\.+$/u, "");
  return bare === MESH_DOMAIN || bare.endsWith(`.${MESH_DOMAIN}`);
}

// Characters IDNA maps to nothing, and controls: invisible in a host, so read as absent.
const INVISIBLE = /[\u0000-\u001F\u007F\u00AD\u200B-\u200D\u2060\uFEFF]|\p{Variation_Selector}/gu;

/** Each run of valid escapes decoded as UTF-8, a run that is not UTF-8 left as written. */
function decodedEscapes(text: string): string {
  return text.replace(/(?:%[0-9A-Fa-f]{2})+/gu, (run) => {
    try {
      return decodeURIComponent(run);
    } catch {
      return run;
    }
  });
}

/**
 * The end of an authority as written, in a canonical form that reads it the most permissive way a parser might: escapes decoded, malformed escapes and invisible characters dropped, IDNA dots as full stops, lower case, without brackets or port. Reading too much as mesh only keeps a URL inside, where it fails as invalid; only the suffix is compared, which userinfo never reaches.
 */
function writtenHost(authority: string): string {
  const host = decodedEscapes(authority)
    .replace(/%[^%]{0,2}/gu, "")
    .replace(INVISIBLE, "")
    .replace(IDNA_DOTS, ".")
    .toLowerCase();
  // A port may be followed by trailing dots; those before it are the host's, which `inMeshDomain` strips.
  return host.replace(/[[\]]/gu, "").replace(/:[0-9]*\.*$/u, "");
}

// The URL standard drops leading and trailing C0 controls and spaces before it parses; inner tabs and newlines are dropped from a written host with the other invisible characters.
const cleaned = (url: string) => url.replace(/^[\u0000-\u0020]+|[\u0000-\u0020]+$/gu, "");
// An authority as written: after a scheme and any run of slashes or backslashes, or with no scheme after two or more of them, which a page resolves against itself keeping the host.
const WRITTEN_AUTHORITY = /^(?:[A-Za-z][A-Za-z0-9+.-]*:[\\/]*|[\\/]{2,})([^/?#\\]*)/u;
// A base no request reaches, so a string without a scheme resolves as a page would resolve it.
const RELATIVE_BASE = "http://relative.invalid/";

/**
 * Whether `url` names a host in the mesh domain, well formed or not: after the URL parser's canonical form (decoded, lower case, IDN as punycode) with every trailing dot stripped, or in the authority as written, for a platform whose parser reads it differently or a URL the parser refuses. A string with no scheme counts by the host it would have resolved against a page (`//host/`, or any run of slashes and backslashes), since the platform resolves it against the page and keeps that host. Such a URL never resolves, so it may go only through a channel: never to the platform's `fetch` or WebSocket, where a lookup would send the fingerprint to a resolver and a resolver that answered would get the request in clear.
 */
export function isMeshUrl(url: string): boolean {
  const text = cleaned(url);
  const parsed = URL.parse(text) ?? URL.parse(text, RELATIVE_BASE);
  if (parsed !== null && inMeshDomain(parsed.hostname)) return true;
  const written = WRITTEN_AUTHORITY.exec(text)?.[1];
  return written !== undefined && inMeshDomain(writtenHost(written));
}

/** A request URL for one mesh origin, as the channel carries it. */
export interface MeshTarget {
  /** The origin's fingerprint, as its host name spells it. */
  readonly fingerprint: string;
  readonly url: URL;
}

/**
 * The mesh origin `url` addresses with `scheme` (`http:` for requests, `ws:` for sockets), or why it can never go through a channel. A mesh origin carries no port at all, so a port written in the string, a default one included, is refused before the URL parser drops it: a proof signed for the string as written would not match the URL the server rebuilds. A `URL` or `Request` has already dropped a default port, so it names the bare origin and its proof was signed for that; mesh URLs are built from `meshOriginFor`, which never writes a port.
 */
export function meshTarget(url: string, scheme: "http:" | "ws:"): MeshTarget | MeshTransportError {
  const invalid = (detail: string) =>
    new MeshTransportError({ failure: "invalid_request", detail });
  const parsed = URL.parse(url);
  if (parsed === null) return invalid("The URL does not parse.");
  if (parsed.protocol !== scheme) return invalid(`A mesh origin is reached with ${scheme} only.`);
  const fingerprint = meshHostFingerprint(parsed.hostname);
  if (fingerprint === undefined) return invalid("The host is not a mesh origin.");
  // The authority as written is the host alone, which also refuses credentials.
  if (AUTHORITY.exec(url)?.[1]?.toLowerCase() !== parsed.hostname) {
    return invalid("A mesh URL carries no port and no credentials.");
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
    reason: new MeshTransportError({
      failure: "closed",
      detail: "The socket closed while connecting.",
    }),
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

  constructor(url: string, connect: (signal: MeshQueueSignal) => Promise<MeshWebSocket>) {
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
