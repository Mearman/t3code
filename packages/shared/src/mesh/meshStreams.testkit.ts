import { type ByteStream, meshByteStream } from "./byteStream.ts";
import {
  createMeshChannel,
  MESH_SUPPORTED_FEATURES,
  createMeshRecordReader,
  type MeshChannel,
  type MeshChannelStreamHandlers,
} from "./channel.ts";
import { meshHandshakePair } from "./initiator.testkit.ts";

const EMPTY = new Uint8Array(0);
const DRAIN_MARKER = new TextEncoder().encode("test:drain");
const isDrainMarker = (head: Uint8Array) =>
  head.length === DRAIN_MARKER.length &&
  head.every((byte, index) => byte === DRAIN_MARKER.at(index));

const unframe = (framed: Uint8Array) => {
  const [record] = createMeshRecordReader().push(framed);
  if (record === undefined) throw new Error("expected one record");
  return record;
};

/**
 * Two ends of a real mesh channel (NK handshake, encrypted records, the mux) in one process. Each record reaches the other end in a later microtask, in order, so neither end re-enters the other. Streams the initiator opens arrive at the responder as `ByteStream`s, or go to `accept`.
 */
export function meshChannelPair(
  options: {
    /** Decides each stream the initiator opens; `undefined` refuses it, as a draining responder does. */
    readonly accept?: (streamId: number) => MeshChannelStreamHandlers | undefined;
  } = {},
) {
  // Every feature both ends support, as two current peers agree; nothing calls `keepaliveTick`, so no keepalive is ever sent.
  const handshake = meshHandshakePair(MESH_SUPPORTED_FEATURES);

  const arrivals: Array<ByteStream> = [];
  const waiting: Array<(stream: ByteStream) => void> = [];
  const closes: Array<unknown> = [];

  let initiator: MeshChannel | undefined;
  let responder: MeshChannel | undefined;
  const deliver = (to: () => MeshChannel | undefined) => (framed: Uint8Array) => {
    const record = unframe(framed);
    queueMicrotask(() => to()?.receive(record));
  };

  responder = createMeshChannel({
    transport: handshake.responder.transport,
    features: handshake.responder.features,
    role: "responder",
    write: deliver(() => initiator),
    accept: (streamId, _kind, head) => {
      // A drain marker answers its own end, so the initiator knows every earlier record arrived.
      if (isDrainMarker(head)) {
        return {
          data: () => {},
          end: () => responder?.end(streamId),
          reset: () => {},
          credit: () => {},
        };
      }
      if (options.accept !== undefined) return options.accept(streamId);
      const port = responder;
      if (port === undefined) return undefined;
      const accepted = meshByteStream(port);
      accepted.attach(streamId);
      const next = waiting.shift();
      if (next === undefined) arrivals.push(accepted.stream);
      else next(accepted.stream);
      return accepted.handlers;
    },
    onClose: (violation) => closes.push(violation),
  });
  initiator = createMeshChannel({
    transport: handshake.initiator.transport,
    features: handshake.initiator.features,
    role: "initiator",
    write: deliver(() => responder),
    onClose: (violation) => closes.push(violation),
  });
  const initiatorChannel = initiator;
  const responderChannel = responder;

  return {
    initiator: initiatorChannel,
    responder: responderChannel,
    /** Violations (or `undefined` for `close`) either end closed with. */
    closes,
    /** Opens an HTTP stream from the initiator; returns it and its id. */
    open() {
      const opened = meshByteStream(initiatorChannel);
      const streamId = initiatorChannel.open("http", EMPTY, opened.handlers);
      opened.attach(streamId);
      return { stream: opened.stream, streamId };
    },
    /**
     * Resolves once a marker has gone to the responder and its answer has come back. The channel keeps records in order both ways, so every record either end wrote before has been delivered by then: a test waits on this event, never on time or turns.
     */
    drain(): Promise<void> {
      return new Promise((resolve) => {
        const streamId = initiatorChannel.open("http", DRAIN_MARKER, {
          data: () => {},
          end: () => resolve(),
          reset: () => resolve(),
          credit: () => {},
        });
        initiatorChannel.end(streamId);
      });
    },
    /** The next stream the initiator opened, at the responder. */
    accepted(): Promise<ByteStream> {
      const ready = arrivals.shift();
      if (ready !== undefined) return Promise.resolve(ready);
      return new Promise((resolve) => waiting.push(resolve));
    },
  };
}

/** Every byte `stream` delivers until its peer ends it. */
export async function readAll(stream: ByteStream): Promise<Uint8Array> {
  const parts: Array<number> = [];
  while (true) {
    const chunk = await stream.read();
    if (chunk === undefined) return Uint8Array.from(parts);
    parts.push(...chunk);
  }
}
