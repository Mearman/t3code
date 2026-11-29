import { meshRecord } from "@t3tools/shared/mesh/channel";
import { describe, expect, it } from "vite-plus/test";

import { MESH_MAX_MESSAGE_BYTES, meshMessageCuts } from "../../test/meshMessageCuts";

const record = (length: number, fill: number) => meshRecord(new Uint8Array(length).fill(fill));

// One turn as the browser proof writes it: small and full-size records in one queue.
const records = [
  record(20, 1),
  record(65_535, 2),
  record(30, 3),
  record(40_000, 4),
  record(65_535, 5),
  record(25, 6),
];

const boundaries = (parts: ReadonlyArray<Uint8Array>) => {
  const starts: Array<number> = [];
  let offset = 0;
  for (const part of parts) {
    starts.push(offset);
    offset += part.length;
  }
  return { starts, total: offset };
};

describe("meshMessageCuts", () => {
  const messages = meshMessageCuts(records);
  const recordStarts = boundaries(records).starts;
  const { starts: cuts, total } = boundaries(messages);
  const cutAt = (offset: number) => cuts.includes(offset);

  it("carries every byte in order and keeps every message within one whole record", () => {
    const joined = new Uint8Array(total);
    messages.forEach((message, index) => joined.set(message, cuts[index]));
    expect(joined).toEqual(new Uint8Array(records.flatMap((part) => [...part])));
    expect(Math.max(...messages.map((message) => message.length))).toBeLessThanOrEqual(
      MESH_MAX_MESSAGE_BYTES,
    );
  });

  it("splits the length header of a full-size record, whose high byte is not zero", () => {
    const start = recordStarts[1] ?? -1;
    expect(records[1]?.[0]).not.toBe(0);
    expect(cutAt(start + 1)).toBe(true);
  });

  it("splits a record's body inside it, away from its header", () => {
    const start = recordStarts[3] ?? -1;
    const length = records[3]?.length ?? 0;
    expect(cuts.some((cut) => cut > start + 2 && cut < start + length)).toBe(true);
  });

  it("puts a whole record and part of the next in one message", () => {
    const wholeBeside = records.some((part, index) => {
      const start = recordStarts[index] ?? -1;
      const end = start + part.length;
      return index + 1 < records.length && !cuts.some((cut) => cut > start && cut <= end);
    });
    expect(wholeBeside).toBe(true);
  });
});
