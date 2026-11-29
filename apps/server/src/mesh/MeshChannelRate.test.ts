import * as Duration from "effect/Duration";
import { describe, expect, it } from "vite-plus/test";

import { makeAdmissionRate, MAX_RATED_SOURCES } from "./MeshChannelRoute.ts";

const limits = { admissionBurst: 3, admissionRefill: Duration.seconds(2) };

const rated = () => {
  let t = 0;
  const rate = makeAdmissionRate(limits, () => t);
  return {
    rate,
    advance: (ms: number) => {
      t += ms;
    },
  };
};

const takes = (take: () => boolean, attempts: number) =>
  Array.from({ length: attempts }, take).filter(Boolean).length;

describe("makeAdmissionRate", () => {
  it("admits a burst from one source, then one per refill", () => {
    const { rate, advance } = rated();
    expect(takes(() => rate.take("192.168.1.5"), 10)).toBe(limits.admissionBurst);
    advance(Duration.toMillis(limits.admissionRefill));
    expect(takes(() => rate.take("192.168.1.5"), 10)).toBe(1);
    // Half a refill earns nothing yet; the other half completes it.
    advance(Duration.toMillis(limits.admissionRefill) / 2);
    expect(rate.take("192.168.1.5")).toBe(false);
    advance(Duration.toMillis(limits.admissionRefill) / 2);
    expect(rate.take("192.168.1.5")).toBe(true);
  });

  it("refills no higher than the burst, however long a source was quiet", () => {
    const { rate, advance } = rated();
    rate.take("192.168.1.5");
    advance(Duration.toMillis(Duration.hours(1)));
    expect(takes(() => rate.take("192.168.1.5"), 10)).toBe(limits.admissionBurst);
  });

  it("rates each source apart, counting an IPv6 /64 as one", () => {
    const { rate } = rated();
    expect(takes(() => rate.take("192.168.1.5"), 10)).toBe(limits.admissionBurst);
    expect(takes(() => rate.take("192.168.1.6"), 10)).toBe(limits.admissionBurst);
    const hosts = Array.from({ length: 10 }, (_, index) => `2001:db8:1:2::${index + 1}`);
    expect(hosts.filter((host) => rate.take(host)).length).toBe(limits.admissionBurst);
    expect(rate.take("2001:db8:1:3::1")).toBe(true);
  });
});

describe("a full table of sources", () => {
  const drainedTable = () => {
    let t = 0;
    const rate = makeAdmissionRate(
      { admissionBurst: 1, admissionRefill: Duration.seconds(2) },
      () => t,
    );
    const sources = Array.from(
      { length: MAX_RATED_SOURCES },
      (_, index) => `10.${index >> 16}.${(index >> 8) & 255}.${index & 255}`,
    );
    for (const source of sources) {
      expect(rate.take(source)).toBe(true);
      t += 0.1;
    }
    return { rate, sources };
  };

  it("still admits a newcomer, forgetting the source used least recently", () => {
    const { rate, sources } = drainedTable();
    expect(rate.take("192.0.2.1")).toBe(true);
    // The first source was forgotten, so it starts again with a burst; the rest are still drained.
    expect(rate.take(sources[0] ?? "")).toBe(true);
    expect(rate.take(sources[2] ?? "")).toBe(false);
  });

  it("keeps a source that was just refused, since refusing it used it", () => {
    const { rate, sources } = drainedTable();
    expect(rate.take(sources[0] ?? "")).toBe(false);
    expect(rate.take("192.0.2.1")).toBe(true);
    expect(rate.take(sources[0] ?? "")).toBe(false);
    // The source used least recently went in its place.
    expect(rate.take(sources[1] ?? "")).toBe(true);
  });
});
