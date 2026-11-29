/**
 * An ordered, reliable duplex byte stream carrying the channel's records: a socket after the channel's own upgrade, the binary messages of a WebSocket, or an in-memory pair. How the bytes are cut means nothing; the record reader reassembles them. It has the shape of the mesh `ByteStream` the HTTP and WebSocket clients run over, so any `ByteStream` is a transport.
 */
export interface MeshRecordTransport {
  /** The next bytes, or `undefined` once the peer has ended. One read at a time; rejects once the transport has failed or been reset. */
  read(): Promise<Uint8Array | undefined>;
  /** Bytes go out in call order, so a write may start before an earlier one resolves. Resolves once the transport has taken them; rejects once it has failed. */
  write(data: Uint8Array<ArrayBuffer>): Promise<void>;
  /** Abandons both directions. `"violation"` says the peer broke the channel's protocol (a WebSocket closes with 4008); without it the close is this side's own choice. */
  reset(reason?: "violation"): void;
}
