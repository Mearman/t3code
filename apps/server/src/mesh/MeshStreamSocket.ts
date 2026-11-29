// @effect-diagnostics nodeBuiltinImport:off - Node reads a channel stream as a socket.
import * as NodeStream from "node:stream";
import * as NodeTimers from "node:timers";

import type { MeshChannel, MeshChannelStreamHandlers } from "@t3tools/shared/mesh/channel";
import { MESH_MAX_STREAMS } from "@t3tools/shared/mesh/mux";
import * as Schema from "effect/Schema";

/**
 * Why a stream ended early. `refused` means the peer declined the stream before anything on it
 * reached its listener, so the request on it was never processed and may be sent again.
 */
export class MeshStreamReset extends Schema.TaggedError<MeshStreamReset>()("MeshStreamReset", {
  code: Schema.Literals(["cancel", "refused", "internal"]),
}) {
  override get message() {
    return `The mesh stream was reset (${this.code}).`;
  }
}

/** The addresses a stream reports, which the server reads as the connection's own. */
export interface MeshStreamAddresses {
  readonly remoteAddress?: string | undefined;
  readonly remotePort?: number | undefined;
  readonly localAddress?: string | undefined;
  readonly localPort?: number | undefined;
}

// Whatever waits for a stream of a full channel, woken each time one of its sockets goes.
const roomWaiters = new WeakMap<MeshChannel, Array<() => void>>();

/**
 * Wakes whatever waits for room on `channel`: each socket does as it goes, and a caller does when
 * the channel stops taking streams, so its waiters move on instead of waiting there.
 */
export const wakeMeshStreamWaiters = (channel: MeshChannel) => {
  const waiters = roomWaiters.get(channel) ?? [];
  roomWaiters.delete(channel);
  for (const resume of waiters) resume();
};

/** Whether `channel` is open with as many streams as the cap both ends share. */
export const meshChannelFull = (channel: MeshChannel) =>
  !channel.closed && channel.streams >= MESH_MAX_STREAMS;

/**
 * Resolves when a socket on `channel` next goes, freeing its stream (as all of them do when the
 * channel closes), when `wakeMeshStreamWaiters` runs for it, or when `signal` aborts. A caller
 * checks again and opens in the same turn, since others woken with it may take the room first.
 */
export const meshStreamFreed = (channel: MeshChannel, signal: AbortSignal | undefined) =>
  new Promise<void>((resume) => {
    roomWaiters.set(channel, [...(roomWaiters.get(channel) ?? []), resume]);
    signal?.addEventListener("abort", () => resume(), { once: true });
  });

/**
 * One channel stream as a Node socket. Writes wait for the stream's credit, and bytes are reported
 * consumed only once Node has taken them, so a slow reader slows the peer down.
 */
export class MeshStreamSocket extends NodeStream.Duplex {
  /** Read by `auth/utils`, which trusts no forwarding header on a stream the initiator wrote. */
  readonly meshStream = true;
  /** Called by `auth/utils` when a request on this stream presents a credential this machine issued. */
  onAuthenticated: (() => void) | undefined;
  readonly remoteAddress: string | undefined;
  readonly remotePort: number | undefined;
  readonly localAddress: string | undefined;
  readonly localPort: number | undefined;
  readonly #channel: MeshChannel;
  #streamId = 0;
  #pending:
    | { readonly chunk: Uint8Array; offset: number; readonly done: (error?: Error) => void }
    | undefined;
  #unconsumed = 0;
  #idleMillis = 0;
  #idleTimer: ReturnType<typeof NodeTimers.setTimeout> | undefined;

  constructor(channel: MeshChannel, addresses: MeshStreamAddresses = {}) {
    super();
    this.#channel = channel;
    this.remoteAddress = addresses.remoteAddress;
    this.remotePort = addresses.remotePort;
    this.localAddress = addresses.localAddress;
    this.localPort = addresses.localPort;
  }

  /** Binds the socket to its stream once the channel has given it an id. */
  attach(streamId: number) {
    this.#streamId = streamId;
    this.#flush();
  }

  readonly handlers: MeshChannelStreamHandlers = {
    data: (data) => {
      this.#touch();
      this.#unconsumed += data.length;
      if (this.push(data)) this.#consume();
    },
    end: () => {
      this.push(null);
    },
    reset: (code) => {
      this.destroy(new MeshStreamReset({ code }));
    },
    credit: () => this.#flush(),
  };

  #consume() {
    if (this.#unconsumed === 0) return;
    const bytes = this.#unconsumed;
    this.#unconsumed = 0;
    this.#channel.consume(this.#streamId, bytes);
  }

  #flush() {
    const pending = this.#pending;
    if (pending === undefined || this.#streamId === 0) return;
    if (this.#channel.closed) {
      this.#pending = undefined;
      return pending.done(new Error("The mesh channel closed."));
    }
    const bytes = Math.min(
      this.#channel.credit(this.#streamId),
      pending.chunk.length - pending.offset,
    );
    try {
      if (bytes > 0) {
        this.#channel.send(
          this.#streamId,
          pending.chunk.subarray(pending.offset, pending.offset + bytes),
        );
        pending.offset += bytes;
      }
    } catch (error) {
      this.#pending = undefined;
      return pending.done(error instanceof Error ? error : new Error(String(error)));
    }
    if (pending.offset === pending.chunk.length) {
      this.#pending = undefined;
      pending.done();
    }
  }

  override _write(chunk: Uint8Array, _encoding: BufferEncoding, done: (error?: Error) => void) {
    this.#touch();
    this.#pending = { chunk, offset: 0, done };
    this.#flush();
  }

  override _final(done: (error?: Error) => void) {
    try {
      this.#channel.end(this.#streamId);
      done();
    } catch (error) {
      done(error instanceof Error ? error : new Error(String(error)));
    }
  }

  override _read() {
    this.#consume();
  }

  override _destroy(error: Error | null, done: (error?: Error | null) => void) {
    if (this.#idleTimer !== undefined) NodeTimers.clearTimeout(this.#idleTimer);
    // A stream both sides ended is already gone, and resetting it sends nothing.
    this.#channel.reset(this.#streamId, "cancel");
    // The stream is gone by now, so whatever waits for room sees it free.
    wakeMeshStreamWaiters(this.#channel);
    done(error);
  }

  /**
   * Emits `timeout` after `ms` with nothing read or written, as a TCP socket does, so Node's HTTP
   * server closes an idle keep-alive connection inside a channel as it would outside. `0` clears.
   */
  setTimeout(ms: number, onTimeout?: () => void) {
    if (onTimeout !== undefined) this.once("timeout", onTimeout);
    this.#idleMillis = ms;
    this.#touch();
    return this;
  }

  #touch() {
    if (this.#idleTimer !== undefined) NodeTimers.clearTimeout(this.#idleTimer);
    this.#idleTimer =
      this.#idleMillis > 0 && !this.destroyed
        ? // @effect-diagnostics-next-line globalTimers:off - a Node socket's own idle timer.
          NodeTimers.setTimeout(() => this.emit("timeout"), this.#idleMillis).unref()
        : undefined;
  }

  // Node's HTTP server and client tune a TCP socket with these; a channel stream has no knobs.
  setNoDelay() {
    return this;
  }
  setKeepAlive() {
    return this;
  }
}
