/** One whole record: its two-byte length and the largest Noise message. */
export const MESH_MAX_MESSAGE_BYTES = 2 + 65_535;

/**
 * Cuts one turn's records into messages: odd-indexed records (and a lone record) have their length
 * header split across two messages, the rest go whole, starting a new message when one would pass a
 * whole record, so large and small headers are read both split and whole.
 */
export function meshMessageCuts(
  records: ReadonlyArray<Uint8Array>,
): Array<Uint8Array<ArrayBuffer>> {
  const messages: Array<Uint8Array<ArrayBuffer>> = [];
  let current: Array<Uint8Array> = [];
  let currentBytes = 0;
  const flush = () => {
    if (currentBytes === 0) return;
    const message = new Uint8Array(currentBytes);
    let offset = 0;
    for (const part of current) {
      message.set(part, offset);
      offset += part.length;
    }
    messages.push(message);
    current = [];
    currentBytes = 0;
  };
  const append = (part: Uint8Array) => {
    if (currentBytes + part.length > MESH_MAX_MESSAGE_BYTES) flush();
    current.push(part);
    currentBytes += part.length;
  };
  records.forEach((record, index) => {
    if ((index % 2 === 1 || records.length === 1) && record.length > 1) {
      append(record.subarray(0, 1));
      flush();
      append(record.subarray(1));
    } else {
      append(record);
    }
  });
  flush();
  return messages;
}
