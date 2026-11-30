import { describe, expect, it } from "@effect/vitest";

import { makeMeshTickets } from "./MeshTickets.ts";

const resumption = (byte: number) => ({
  ticket: new Uint8Array([byte]),
  staticPublicKey: new Uint8Array(32),
  notAfter: 0,
});

describe("mesh tickets", () => {
  it("hands a ticket only to a dial at the address that earned it, once", () => {
    const tickets = makeMeshTickets();
    tickets.earned("box", resumption(1), "http://a/");
    expect(tickets.take("box", "http://b/")).toBeUndefined();
    expect(tickets.take("box", "http://a/")?.resumption.ticket).toEqual(new Uint8Array([1]));
    expect(tickets.take("box", "http://a/")).toBeUndefined();
  });

  it("takes a ticket given back on the next dial", () => {
    const tickets = makeMeshTickets();
    tickets.earned("box", resumption(1), "http://a/");
    const taken = tickets.take("box", "http://a/");
    if (taken === undefined) throw new Error("no ticket");
    tickets.giveBack("box", taken);
    expect(tickets.take("box", "http://a/")?.resumption.ticket).toEqual(new Uint8Array([1]));
  });

  it("keeps a ticket earned while a dial was out over the one that dial gives back", () => {
    const tickets = makeMeshTickets();
    tickets.earned("box", resumption(1), "http://a/");
    const taken = tickets.take("box", "http://a/");
    if (taken === undefined) throw new Error("no ticket");
    // The open channel at another address is handed a newer ticket before the dial is answered 503.
    tickets.earned("box", resumption(2), "http://b/");
    tickets.giveBack("box", taken);
    expect(tickets.take("box", "http://a/")).toBeUndefined();
    expect(tickets.take("box", "http://b/")?.resumption.ticket).toEqual(new Uint8Array([2]));
  });
});
