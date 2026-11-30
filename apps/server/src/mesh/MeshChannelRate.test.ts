import * as Duration from "effect/Duration";
import { describe, expect, it } from "vite-plus/test";

import { makeAdmissionRate, MAX_RATED_SOURCES } from "./MeshChannelRoute.ts";

const limits = { admissionBurst: 3, admissionRefill: Duration.seconds(2) };

const rated = () => {
  let t = 0;
  const rate = makeAdmissionRate(limits, () => t, "shared");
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

  it("refills nothing until a whole refill has passed", () => {
    const { rate, advance } = rated();
    for (let index = 0; index < limits.admissionBurst; index += 1) rate.take("192.168.1.5");
    advance(Duration.toMillis(limits.admissionRefill) - 1);
    expect(rate.take("192.168.1.5")).toBe(false);
  });

  it("a source gains nothing from a clock that steps backwards, and refills a refill later", () => {
    let t = Duration.toMillis(Duration.hours(2));
    const rate = makeAdmissionRate(limits, () => t, "shared");
    expect(takes(() => rate.take("192.168.1.5"), 10)).toBe(limits.admissionBurst);
    // An NTP correction or a resumed machine: the clock goes back an hour.
    t -= Duration.toMillis(Duration.hours(1));
    expect(rate.take("192.168.1.5")).toBe(false);
    // One refill after the step, measured from the stepped-back time, refills one token.
    t += Duration.toMillis(limits.admissionRefill);
    expect(rate.take("192.168.1.5")).toBe(true);
    expect(rate.take("192.168.1.5")).toBe(false);
    // A newcomer after the step has its whole burst.
    expect(takes(() => rate.take("192.168.1.9"), 10)).toBe(limits.admissionBurst);
  });

  it("rates IPv4-mapped addresses as the IPv4 sources they are", () => {
    const { rate } = rated();
    expect(takes(() => rate.take("::ffff:10.0.0.1"), 10)).toBe(limits.admissionBurst);
    expect(takes(() => rate.take("::ffff:10.0.0.2"), 10)).toBe(limits.admissionBurst);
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
  const BURST = 2;
  const sources = (count: number) =>
    Array.from(
      { length: count },
      (_, index) => `10.${index >> 16}.${(index >> 8) & 255}.${index & 255}`,
    );

  it("holds a sender cycling more sources than it tracks to one burst each and one shared burst", () => {
    const t = 0;
    const rate = makeAdmissionRate(
      { admissionBurst: BURST, admissionRefill: Duration.seconds(2) },
      () => t,
      "shared",
    );
    const cycled = sources(MAX_RATED_SOURCES + 1);
    let admitted = 0;
    for (let round = 0; round < 4; round += 1) {
      for (const source of cycled) if (rate.take(source)) admitted += 1;
    }
    // No time passes: each tracked source has its burst, every untracked one shares one more.
    expect(admitted).toBeLessThanOrEqual(MAX_RATED_SOURCES * BURST + BURST);
  });

  it("forgets a source only once its bucket has refilled, which loses nothing", () => {
    let t = 0;
    const rate = makeAdmissionRate(
      { admissionBurst: BURST, admissionRefill: Duration.seconds(2) },
      () => t,
      "shared",
    );
    const tracked = sources(MAX_RATED_SOURCES);
    for (const source of tracked) expect(rate.take(source)).toBe(true);
    // Every bucket is below full: a newcomer is admitted from the shared burst, then held to it.
    expect(rate.take("192.0.2.1")).toBe(true);
    expect(rate.take("192.0.2.2")).toBe(true);
    expect(rate.take("192.0.2.3")).toBe(false);
    // Once the source used least recently has refilled, a newcomer takes its place with a burst.
    t += Duration.toMillis(Duration.seconds(2));
    expect(rate.take("192.0.2.4")).toBe(true);
    expect(rate.take("192.0.2.4")).toBe(true);
    expect(rate.take("192.0.2.4")).toBe(false);
  });

  it("never tracks a newcomer admitted from the shared bucket, so the table stays bounded", () => {
    const t = 0;
    const rate = makeAdmissionRate(
      { admissionBurst: BURST, admissionRefill: Duration.seconds(2) },
      () => t,
      "shared",
    );
    for (const source of sources(MAX_RATED_SOURCES)) expect(rate.take(source)).toBe(true);
    // The newcomer is admitted from the shared bucket; tracked, it would hold a burst of its own.
    expect(rate.take("192.0.2.1")).toBe(true);
    expect(rate.take("192.0.2.2")).toBe(true);
    expect(rate.take("192.0.2.1")).toBe(false);
  });

  it("the shared bucket gains nothing from a clock that steps backwards, and refills a refill later", () => {
    let t = Duration.toMillis(Duration.hours(2));
    const rate = makeAdmissionRate(
      { admissionBurst: BURST, admissionRefill: Duration.seconds(2) },
      () => t,
      "shared",
    );
    // Every tracked source spends its whole burst, so none refills before the shared bucket does.
    for (const source of sources(MAX_RATED_SOURCES)) {
      for (let index = 0; index < BURST; index += 1) expect(rate.take(source)).toBe(true);
    }
    for (let index = 0; index < BURST; index += 1) expect(rate.take(`192.0.2.${index}`)).toBe(true);
    t -= Duration.toMillis(Duration.hours(1));
    expect(rate.take("192.0.2.98")).toBe(false);
    t += Duration.toMillis(Duration.seconds(2));
    expect(rate.take("192.0.2.99")).toBe(true);
    expect(rate.take("192.0.2.100")).toBe(false);
  });

  it("refills the shared bucket while the tracked sources still refill", () => {
    let t = 0;
    const rate = makeAdmissionRate(
      { admissionBurst: BURST, admissionRefill: Duration.seconds(2) },
      () => t,
      "shared",
    );
    // Every tracked source spends its whole burst, so it needs two refills to be forgotten.
    for (const source of sources(MAX_RATED_SOURCES)) {
      for (let index = 0; index < BURST; index += 1) expect(rate.take(source)).toBe(true);
    }
    for (let index = 0; index < BURST; index += 1) expect(rate.take(`192.0.2.${index}`)).toBe(true);
    expect(rate.take("192.0.2.99")).toBe(false);
    t += Duration.toMillis(Duration.seconds(2));
    expect(rate.take("192.0.2.100")).toBe(true);
    expect(rate.take("192.0.2.101")).toBe(false);
  });

  it("orders sources by their last use", () => {
    let t = 0;
    const rate = makeAdmissionRate(
      { admissionBurst: 1, admissionRefill: Duration.seconds(2) },
      () => t,
      "shared",
    );
    const tracked = sources(MAX_RATED_SOURCES);
    for (const source of tracked) {
      expect(rate.take(source)).toBe(true);
      t += 1;
    }
    t += Duration.toMillis(Duration.seconds(2));
    // Using the least recent source moves it to the end, drained; newcomers forget the refilled ones after it.
    expect(rate.take(tracked[0] ?? "")).toBe(true);
    for (const newcomer of ["192.0.2.1", "192.0.2.2", "192.0.2.3"]) {
      expect(rate.take(newcomer), newcomer).toBe(true);
    }
    expect(rate.take(tracked[0] ?? "")).toBe(false);
  });

  it("with eviction, holds one source to its own burst and never refuses one for another's takes", () => {
    let t = 0;
    const rate = makeAdmissionRate(
      { admissionBurst: BURST, admissionRefill: Duration.seconds(2) },
      () => t,
      "evict",
    );
    const linked = "192.0.2.1";
    expect(rate.take(linked)).toBe(true);
    // Far more sources than the table holds, each spending its whole burst, and no time passing.
    for (const source of sources(MAX_RATED_SOURCES * 16)) {
      expect(takes(() => rate.take(source), BURST + 1)).toBe(BURST);
    }
    // Forgotten long since, the linked source starts again with a whole burst.
    expect(takes(() => rate.take(linked), BURST + 1)).toBe(BURST);
    // One source is still held to its own: no burst back until it refills.
    expect(rate.take(linked)).toBe(false);
    t += Duration.toMillis(Duration.seconds(2));
    expect(rate.take(linked)).toBe(true);
  });
});
