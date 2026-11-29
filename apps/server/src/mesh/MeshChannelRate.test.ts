import * as Duration from "effect/Duration";
import { describe, expect, it } from "vite-plus/test";

import { makeAdmissionRate } from "./MeshChannelRoute.ts";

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
