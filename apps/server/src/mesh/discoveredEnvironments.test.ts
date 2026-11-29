import { EnvironmentId } from "@t3tools/contracts";
import { describe, expect, it } from "@effect/vitest";
import * as DateTime from "effect/DateTime";

import {
  admitEntry,
  type DiscoveredEntry,
  formatDiscovered,
  MESH_DISCOVERED_MAX_ENTRIES,
  MESH_DISCOVERED_MAX_PER_SOURCE,
  MESH_DISCOVERED_TTL,
  printable,
} from "./discoveredEnvironments.ts";

const entry = (index: number, seconds: number, source = `192.168.1.${index}`): DiscoveredEntry => ({
  environmentId: EnvironmentId.make(`environment-${index}`),
  label: `Machine ${index}`,
  fingerprint: `FP${index}`,
  urls: [],
  firstSeenAt: DateTime.makeUnsafe(seconds * 1000),
  lastSeenAt: DateTime.makeUnsafe(seconds * 1000),
  identityKey: "key",
  source,
});

describe("discovered environments", () => {
  const now = DateTime.makeUnsafe(100_000);

  it("never evicts a live entry: a full list refuses newcomers until one lapses", () => {
    let entries: ReadonlyMap<string, DiscoveredEntry> = new Map();
    for (let index = 0; index < MESH_DISCOVERED_MAX_ENTRIES; index++) {
      entries = admitEntry(entries, `${index}`, entry(index, 90 + (index % 5)), now);
    }
    expect(entries.size).toBe(MESH_DISCOVERED_MAX_ENTRIES);
    const full = entries;
    expect(admitEntry(full, "new", entry(999, 99), now)).toBe(full);
    // A known entry is still refreshed when full.
    expect(admitEntry(full, "0", entry(0, 99), now).get("0")?.lastSeenAt).toEqual(
      DateTime.makeUnsafe(99_000),
    );
    // Once an entry is older than the time-to-live, a newcomer takes its place.
    const later = DateTime.addDuration(now, MESH_DISCOVERED_TTL);
    expect(admitEntry(full, "new", entry(999, 190), later).has("new")).toBe(true);
  });

  it("lets no source hold more than its share, so a flood cannot crowd out others", () => {
    let entries: ReadonlyMap<string, DiscoveredEntry> = new Map();
    entries = admitEntry(entries, "genuine", entry(0, 90, "192.168.1.20"), now);
    for (let index = 1; index <= MESH_DISCOVERED_MAX_ENTRIES; index++) {
      entries = admitEntry(entries, `flood-${index}`, entry(index, 95, "192.168.1.66"), now);
    }
    expect(entries.has("genuine")).toBe(true);
    expect([...entries.values()].filter((one) => one.source === "192.168.1.66")).toHaveLength(
      MESH_DISCOVERED_MAX_PER_SOURCE,
    );
    expect(admitEntry(entries, "other", entry(500, 96, "192.168.1.30"), now).has("other")).toBe(
      true,
    );
  });

  it("prints network-supplied text with no control characters", () => {
    const hostile = "Box\u001b]52;c;eA==\u0007\nfake entry\u009b2J";
    const output = formatDiscovered([
      { ...entry(1, 0), label: hostile, urls: [`http://a.test/${hostile}`] },
    ]);
    expect(output).not.toMatch(/[\u0000-\u0009\u000b-\u001f\u007f-\u009f]/u);
    // Only the lines the format itself writes, and no command built from what the network said.
    expect(output).toContain("trust it with `t3 environment trust`.");
    expect(output).not.toContain("t3 environment trust environment-1");
    expect(output.split("\n")).toHaveLength(4);
    expect(printable("a\u0000b")).toBe("a�b");
  });
});
