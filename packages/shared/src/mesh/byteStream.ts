import * as Schema from "effect/Schema";

const MeshByteStreamErrorReason = Schema.Literals([
  /** The peer reset the stream, or the channel under it closed. */
  "reset_by_peer",
  /** This side reset the stream; nothing more is read or written. */
  "reset",
  /** A write after `end`, or a second read while one is pending. */
  "invalid_use",
]);

/** A byte stream refused a read or write. */
export class MeshByteStreamError extends Schema.TaggedError<MeshByteStreamError>()(
  "MeshByteStreamError",
  {
    reason: MeshByteStreamErrorReason,
    detail: Schema.String,
  },
) {
  override get message(): string {
    return `${this.detail} (${this.reason})`;
  }
}

/**
 * One ordered, reliable duplex byte stream with its own flow control: a mesh stream today, any transport later. The HTTP and WebSocket clients depend on this alone.
 */
export interface ByteStream {
  /**
   * The next bytes the peer sent, or `undefined` once it has ended its direction. Taking bytes is what lets the peer send more, so a reader that stops reading slows the peer down. One read at a time; rejects with `MeshByteStreamError` once the stream is reset. The bytes are the reader's from then on: the stream never changes them again, so a reader may keep views of them.
   */
  read(): Promise<Uint8Array | undefined>;
  /** Resolves once every byte has been handed to the transport, waiting for credit as needed; the caller leaves `data` unchanged until then. */
  write(data: Uint8Array): Promise<void>;
  /** Ends this side's direction once earlier writes are out; the peer may still send. */
  end(): Promise<void>;
  /** Abandons both directions at once; pending and later reads and writes reject. */
  reset(): void;
}

/** What `meshByteStream` needs of a mesh channel: the per-stream calls `MeshChannel` has. */
export interface MeshStreamPort {
  send(streamId: number, data: Uint8Array): void;
  end(streamId: number): void;
  reset(streamId: number, code: "cancel"): void;
  consume(streamId: number, bytes: number): void;
  credit(streamId: number): number;
}

/** What the channel tells the stream's owner, the shape of `MeshChannelStreamHandlers`. */
export interface MeshStreamEvents {
  data(data: Uint8Array): void;
  end(): void;
  reset(code: string): void;
  credit(): void;
}

interface PendingWrite {
  readonly data: Uint8Array;
  offset: number;
  readonly settle: (error?: MeshByteStreamError) => void;
}

/**
 * A mesh channel stream as a `ByteStream`. Open the stream with `handlers`, then `attach` its id: writes wait for the stream's credit and never send past it, and bytes are reported consumed only when `read` hands them over, so the peer's credit follows what the reader has taken.
 */
export function meshByteStream(port: MeshStreamPort): {
  readonly handlers: MeshStreamEvents;
  readonly attach: (streamId: number) => void;
  readonly stream: ByteStream;
} {
  let streamId = 0;
  let attached = false;
  // A reset before the id is known goes out once it is.
  let resetOnAttach = false;
  const received: Array<Uint8Array> = [];
  let remoteEnded = false;
  let failure: MeshByteStreamError | undefined;
  let reader:
    | {
        readonly resolve: (bytes: Uint8Array | undefined) => void;
        readonly reject: (error: MeshByteStreamError) => void;
      }
    | undefined;
  const writes: Array<PendingWrite> = [];
  let ending: (() => void) | undefined;
  let localEnded = false;

  const fail = (error: MeshByteStreamError) => {
    if (failure !== undefined) return;
    failure = error;
    received.length = 0;
    reader?.reject(error);
    reader = undefined;
    for (const write of writes.splice(0)) write.settle(error);
    ending?.();
    ending = undefined;
  };

  const deliver = () => {
    if (reader === undefined) return;
    const chunk = received.shift();
    if (chunk !== undefined) {
      const { resolve } = reader;
      reader = undefined;
      port.consume(streamId, chunk.length);
      resolve(chunk);
    } else if (remoteEnded) {
      const { resolve } = reader;
      reader = undefined;
      resolve(undefined);
    }
  };

  const flush = () => {
    if (!attached || failure !== undefined) return;
    while (writes.length > 0) {
      const write = writes[0];
      if (write === undefined) return;
      const take = Math.min(port.credit(streamId), write.data.length - write.offset);
      if (take <= 0) return;
      try {
        port.send(streamId, write.data.subarray(write.offset, write.offset + take));
      } catch (error) {
        return fail(new MeshByteStreamError({ reason: "reset_by_peer", detail: describe(error) }));
      }
      write.offset += take;
      if (write.offset < write.data.length) return;
      writes.shift();
      write.settle();
    }
    ending?.();
    ending = undefined;
  };

  const handlers: MeshStreamEvents = {
    data(data) {
      if (failure !== undefined) return;
      received.push(data);
      deliver();
    },
    end() {
      remoteEnded = true;
      deliver();
    },
    reset(code) {
      fail(
        new MeshByteStreamError({
          reason: "reset_by_peer",
          detail: `The stream was reset (${code}).`,
        }),
      );
    },
    credit: flush,
  };

  const stream: ByteStream = {
    read() {
      if (failure !== undefined) return Promise.reject(failure);
      if (reader !== undefined) {
        return Promise.reject(
          new MeshByteStreamError({ reason: "invalid_use", detail: "A read is already pending." }),
        );
      }
      return new Promise((resolve, reject) => {
        reader = { resolve, reject };
        deliver();
      });
    },
    write(data) {
      if (failure !== undefined) return Promise.reject(failure);
      if (localEnded) {
        return Promise.reject(
          new MeshByteStreamError({ reason: "invalid_use", detail: "The stream has ended." }),
        );
      }
      if (data.length === 0) return Promise.resolve();
      return new Promise((resolve, reject) => {
        writes.push({
          data,
          offset: 0,
          settle: (error) => (error === undefined ? resolve() : reject(error)),
        });
        flush();
      });
    },
    end() {
      if (failure !== undefined) return Promise.reject(failure);
      if (localEnded) return Promise.resolve();
      localEnded = true;
      return new Promise((resolve, reject) => {
        const finish = () => {
          if (failure !== undefined) return reject(failure);
          try {
            port.end(streamId);
            resolve();
          } catch (error) {
            reject(new MeshByteStreamError({ reason: "reset_by_peer", detail: describe(error) }));
          }
        };
        if (attached && writes.length === 0) return finish();
        ending = finish;
      });
    },
    reset() {
      if (failure !== undefined) return;
      fail(new MeshByteStreamError({ reason: "reset", detail: "The stream was reset here." }));
      if (attached) port.reset(streamId, "cancel");
      else resetOnAttach = true;
    },
  };

  return {
    handlers,
    attach(id) {
      streamId = id;
      attached = true;
      if (resetOnAttach) return port.reset(streamId, "cancel");
      flush();
    },
    stream,
  };
}

/** `stream` with `first` read before anything else, as the bytes that came with an upgrade. */
export function prependByteStream(first: Uint8Array, stream: ByteStream): ByteStream {
  let pending: Uint8Array | undefined = first.length > 0 ? first : undefined;
  return {
    read() {
      const bytes = pending;
      if (bytes === undefined) return stream.read();
      pending = undefined;
      return Promise.resolve(bytes);
    },
    write: (data) => stream.write(data),
    end: () => stream.end(),
    reset: () => stream.reset(),
  };
}

function describe(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}
