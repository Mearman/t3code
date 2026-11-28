import { EnvironmentId } from "@t3tools/contracts";
import { describe, expect, it } from "@effect/vitest";
import * as DateTime from "effect/DateTime";

import {
  admitEntry,
  type DiscoveredEntry,
  formatDiscovered,
  MESH_DISCOVERED_MAX_ENTRIES,
  printable,
} from "./discoveredEnvironments.ts";

const entry = (index: number, seconds: number): DiscoveredEntry => ({
  environmentId: EnvironmentId.make(`environment-${index}`),
  label: `Machine ${index}`,
  fingerprint: `FP${index}`,
  urls: [],
  firstSeenAt: DateTime.makeUnsafe(seconds * 1000),
  lastSeenAt: DateTime.makeUnsafe(seconds * 1000),
  identityKey: "key",
});

describe("discovered environments", () => {
  it("evicts the entry heard longest ago once the cap is reached", () => {
    let entries: ReadonlyMap<string, DiscoveredEntry> = new Map();
    for (let index = 0; index <= MESH_DISCOVERED_MAX_ENTRIES; index++) {
      // Entry 3 was heard first of all.
      entries = admitEntry(entries, `${index}`, entry(index, index === 3 ? 0 : 10 + index));
    }
    expect(entries.size).toBe(MESH_DISCOVERED_MAX_ENTRIES);
    expect(entries.has("3")).toBe(false);
    expect(entries.has(`${MESH_DISCOVERED_MAX_ENTRIES}`)).toBe(true);
  });

  it("prints network-supplied text with no control characters", () => {
    const hostile = "Box\u001b]52;c;eA==\u0007\nfake entry\u009b2J";
    const output = formatDiscovered([
      { ...entry(1, 0), label: hostile, urls: [`http://a.test/${hostile}`] },
    ]);
    expect(output).not.toMatch(/[\u0000-\u0009\u000b-\u001f\u007f-\u009f]/u);
    // Only the lines the format itself writes.
    expect(output.split("\n")).toHaveLength(4);
    expect(printable("a\u0000b")).toBe("a�b");
  });
});
