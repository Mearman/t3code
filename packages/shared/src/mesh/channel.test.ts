import { EnvironmentId } from "@t3tools/contracts";
import { describe, expect, it } from "@effect/vitest";
import { x25519 } from "@noble/curves/ed25519";
import { vi } from "vite-plus/test";

import {
  acceptMeshInitiator,
  createMeshChannel,
  createMeshRecordReader,
  MESH_FEATURE_KEEPALIVE,
  MESH_MAX_REFUSED_STREAMS,
  MESH_SUPPORTED_FEATURES,
  type MeshRecordKind,
  MESH_CERTIFICATE_MAX_BYTES,
  type MeshChannelStreamHandlers,
  meshRecord,
  startMeshInitiator,
} from "./channel.ts";
import { reasonOf } from "./errors.testkit.ts";
import { MESH_KEEPALIVE_MAX_MISSES } from "./keepalive.ts";
import { encodeMeshFrame } from "./mux.ts";
import { generateMeshIdentityKeyPair, signMeshStaticKeyCertificate } from "./identity.ts";
import { createNkResponder, generateNoiseKeyPair } from "./noise.ts";
import { meshHostFingerprint, meshOriginFingerprint, meshOriginFor } from "./origin.ts";

const environmentId = EnvironmentId.make("environment-box");
const NOW = 1_800_000_000;
const encoder = new TextEncoder();

function certificateRecord(
  identity = generateMeshIdentityKeyPair(),
  staticKey = generateNoiseKeyPair(),
  notAfter = NOW + 60,
) {
  const certificate = signMeshStaticKeyCertificate({
    identityPrivateKey: identity.privateKey,
    environmentId,
    staticPublicKey: staticKey.publicKey,
    notAfter,
  });
  return { identity, staticKey, record: encoder.encode(JSON.stringify(certificate)) };
}

const lengthOf = (value: unknown) =>
  value instanceof Uint8Array || Array.isArray(value) ? value.length : 0;

const unpacked = (framed: Uint8Array) => {
  const records = createMeshRecordReader().push(framed);
  const [record, ...rest] = records;
  if (record === undefined || rest.length > 0) throw new Error("expected one record");
  return record;
};

describe("records", () => {
  it("splits a stream at any chunk boundary", () => {
    const stream = new Uint8Array([
      ...meshRecord(Uint8Array.of(1, 2, 3)),
      ...meshRecord(new Uint8Array(0)),
      ...meshRecord(Uint8Array.of(4)),
    ]);
    const reader = createMeshRecordReader();
    const out = [...stream].flatMap((byte) => reader.push(Uint8Array.of(byte)));
    expect(out.map((record) => [...record])).toEqual([[1, 2, 3], [], [4]]);
  });

  it("copies each byte at most a fixed number of times, however the stream is split", () => {
    const record = meshRecord(new Uint8Array(65_535).fill(7));
    const set = vi.spyOn(Uint8Array.prototype, "set");
    const slice = vi.spyOn(Uint8Array.prototype, "slice");
    try {
      const reader = createMeshRecordReader();
      const out: Array<Uint8Array> = [];
      for (let index = 0; index < record.length; index += 1) {
        out.push(...reader.push(record.subarray(index, index + 1)));
      }
      expect(out.map((one) => one.length)).toEqual([65_535]);
      const copied =
        set.mock.calls.reduce((total, [source]) => total + lengthOf(source), 0) +
        slice.mock.results.reduce((total, result) => total + lengthOf(result.value), 0);
      // Once into the partial record, plus the header bytes; the old reader copied ~2^31.
      expect(copied).toBeLessThanOrEqual(record.length);
    } finally {
      set.mockRestore();
      slice.mockRestore();
    }
  });

  // Inspection round 2 reported this as held back; it is not, and this keeps it so.
  it("returns an empty record from the push that completes its header", () => {
    const reader = createMeshRecordReader();
    expect(reader.push(Uint8Array.of(0))).toEqual([]);
    expect(reader.push(Uint8Array.of(0)).map((record) => record.length)).toEqual([0]);
    expect(reader.push(Uint8Array.of(0, 0)).map((record) => record.length)).toEqual([0]);
  });

  it("refuses a record longer than a Noise message", () => {
    expect(reasonOf(() => meshRecord(new Uint8Array(65_536)))).toBe("payload_too_large");
  });
});

describe("handshake", () => {
  it("opens a channel only to the static key the pinned identity certified", () => {
    const { identity, staticKey, record } = certificateRecord();
    const started = startMeshInitiator({
      certificateRecord: record,
      identityPublicKey: identity.publicKey,
      environmentId,
      nowSeconds: NOW,
    });
    if (!started.ok) throw new Error(started.reason);
    const accepted = acceptMeshInitiator({
      staticKey,
      first: unpacked(started.first),
      features: MESH_SUPPORTED_FEATURES,
    });
    const initiator = started.finish(unpacked(accepted.reply)).transport;
    expect(initiator.handshakeHash).toEqual(accepted.transport.handshakeHash);
    const sealed = initiator.encrypt(encoder.encode("pairing code"));
    expect(new TextDecoder().decode(accepted.transport.decrypt(sealed))).toBe("pairing code");
  });

  it("refuses a certificate from another identity, for another environment, or expired", () => {
    const pinned = generateMeshIdentityKeyPair();
    const start = (record: Uint8Array, id = environmentId) =>
      startMeshInitiator({
        certificateRecord: record,
        identityPublicKey: pinned.publicKey,
        environmentId: id,
        nowSeconds: NOW,
      });
    expect(start(certificateRecord().record)).toEqual({ ok: false, reason: "invalid_signature" });
    expect(
      start(certificateRecord(pinned).record, EnvironmentId.make("environment-other")),
    ).toEqual({ ok: false, reason: "environment_mismatch" });
    expect(start(certificateRecord(pinned, undefined, NOW).record)).toEqual({
      ok: false,
      reason: "expired",
    });
    expect(start(encoder.encode("not json"))).toEqual({ ok: false, reason: "malformed" });
    const padded = new Uint8Array(MESH_CERTIFICATE_MAX_BYTES + 1).fill(0x20);
    expect(start(padded)).toEqual({ ok: false, reason: "malformed" });
  });

  it("refuses a first message of the wrong size before any key agreement", () => {
    const staticKey = generateNoiseKeyPair();
    for (const size of [0, 47, 49]) {
      expect(
        reasonOf(() =>
          acceptMeshInitiator({
            staticKey,
            first: new Uint8Array(size),
            features: MESH_SUPPORTED_FEATURES,
          }),
        ),
      ).toBe(size < 48 ? "message_too_short" : "unexpected_payload");
    }
  });
});

describe("channel", () => {
  const silent: MeshChannelStreamHandlers = {
    data: () => {},
    end: () => {},
    reset: () => {},
    credit: () => {},
  };

  it("closes on a record that does not authenticate, resetting its streams", () => {
    const { identity, staticKey, record } = certificateRecord();
    const started = startMeshInitiator({
      certificateRecord: record,
      identityPublicKey: identity.publicKey,
      environmentId,
      nowSeconds: NOW,
    });
    if (!started.ok) throw new Error(started.reason);
    const accepted = acceptMeshInitiator({
      staticKey,
      first: unpacked(started.first),
      features: 0,
    });
    const resets: Array<string> = [];
    const closes: Array<unknown> = [];
    const responder = createMeshChannel({
      transport: accepted.transport,
      features: 0,
      role: "responder",
      write: () => {},
      accept: () => ({ ...silent, reset: (code) => resets.push(code) }),
      onClose: (violation) => closes.push(violation),
    });
    const toResponder: Array<Uint8Array> = [];
    const initiator = createMeshChannel({
      transport: started.finish(unpacked(accepted.reply)).transport,
      features: 0,
      role: "initiator",
      write: (framed) => toResponder.push(unpacked(framed)),
      onClose: () => {},
    });
    initiator.open("http", new Uint8Array(0), silent);
    for (const opened of toResponder.splice(0)) responder.receive(opened);
    expect(responder.streams).toBe(1);
    responder.receive(new Uint8Array(32));
    expect(responder.closed).toBe(true);
    expect(resets).toEqual(["internal"]);
    expect(closes).toMatchObject([{ reason: "decrypt_failed" }]);
  });
});

/** A channel pair in memory whose responder offers `offered`; records are delivered by hand. */
function channelPair(offered: number) {
  const { identity, staticKey, record } = certificateRecord();
  const started = startMeshInitiator({
    certificateRecord: record,
    identityPublicKey: identity.publicKey,
    environmentId,
    nowSeconds: NOW,
  });
  if (!started.ok) throw new Error(started.reason);
  const accepted = acceptMeshInitiator({
    staticKey,
    first: unpacked(started.first),
    features: offered,
  });
  const handshake = started.finish(unpacked(accepted.reply));
  const toResponder: Array<[Uint8Array, MeshRecordKind]> = [];
  const toInitiator: Array<[Uint8Array, MeshRecordKind]> = [];
  const missed: Array<string> = [];
  const closes: Array<string> = [];
  const silent = { data: () => {}, end: () => {}, reset: () => {}, credit: () => {} };
  const responder = createMeshChannel({
    transport: accepted.transport,
    features: accepted.features,
    role: "responder",
    write: (framed, kind) => toInitiator.push([unpacked(framed), kind]),
    accept: () => silent,
    onClose: (violation) =>
      closes.push(
        `responder ${reasonOf(() => {
          throw violation;
        })}`,
      ),
  });
  const initiator = createMeshChannel({
    transport: handshake.transport,
    features: handshake.features,
    role: "initiator",
    write: (framed, kind) => toResponder.push([unpacked(framed), kind]),
    onMissed: () => missed.push("missed"),
    onClose: (violation) =>
      closes.push(
        `initiator ${reasonOf(() => {
          throw violation;
        })}`,
      ),
  });
  return { handshake, accepted, responder, initiator, toResponder, toInitiator, missed, closes };
}

const lastRecord = (writes: ReadonlyArray<readonly [Uint8Array, MeshRecordKind]>) => {
  const last = writes.at(-1);
  if (last === undefined) throw new Error("nothing written");
  return last[0];
};

const PAYLOAD = Uint8Array.of(0, 0, 0, 0, 0, 0, 0, 1);

describe("cost", () => {
  it("costs each side three X25519 operations per handshake", () => {
    const { identity, staticKey, record } = certificateRecord();
    const derive = vi.spyOn(x25519, "getPublicKey");
    const agree = vi.spyOn(x25519, "getSharedSecret");
    try {
      const started = startMeshInitiator({
        certificateRecord: record,
        identityPublicKey: identity.publicKey,
        environmentId,
        nowSeconds: NOW,
      });
      if (!started.ok) throw new Error(started.reason);
      const initiatorFirst = derive.mock.calls.length + agree.mock.calls.length;
      const accepted = acceptMeshInitiator({
        staticKey,
        first: unpacked(started.first),
        features: MESH_SUPPORTED_FEATURES,
      });
      const responder = derive.mock.calls.length + agree.mock.calls.length - initiatorFirst;
      started.finish(unpacked(accepted.reply));
      const initiator = derive.mock.calls.length + agree.mock.calls.length - responder;
      // Each derives its ephemeral public key once and agrees twice (es and ee); the
      // responder's static public key comes with the key pair it already holds.
      expect({ initiator, responder }).toEqual({ initiator: 3, responder: 3 });
    } finally {
      derive.mockRestore();
      agree.mockRestore();
    }
  });
});

describe("features", () => {
  it("are what the responder offered, and an earlier build's empty reply offers none", () => {
    expect(channelPair(MESH_SUPPORTED_FEATURES).handshake.features).toBe(MESH_FEATURE_KEEPALIVE);
    expect(channelPair(0).handshake.features).toBe(0);
    // Bits this build does not know are never taken as offered.
    expect(channelPair(0xffff_ffff).handshake.features).toBe(MESH_SUPPORTED_FEATURES);
  });

  it("refuse a reply that carries no feature list", () => {
    const { identity, staticKey, record } = certificateRecord();
    const started = startMeshInitiator({
      certificateRecord: record,
      identityPublicKey: identity.publicKey,
      environmentId,
      nowSeconds: NOW,
    });
    if (!started.ok) throw new Error(started.reason);
    const responder = createNkResponder({ staticKey });
    responder.readFirst(unpacked(started.first));
    const { message } = responder.writeSecond(new Uint8Array(0));
    expect(reasonOf(() => started.finish(message))).toBe("unexpected_payload");
  });

  it("take only bits this build knows from what a responder sends", () => {
    const { identity, staticKey, record } = certificateRecord();
    const started = startMeshInitiator({
      certificateRecord: record,
      identityPublicKey: identity.publicKey,
      environmentId,
      nowSeconds: NOW,
    });
    if (!started.ok) throw new Error(started.reason);
    // A later build's responder, offering features this one has never heard of.
    const responder = createNkResponder({ staticKey });
    responder.readFirst(unpacked(started.first));
    const everything = new Uint8Array(4).fill(0xff);
    const { message } = responder.writeSecond(everything);
    expect(started.finish(message).features).toBe(MESH_SUPPORTED_FEATURES);
  });

  it("are never used unless offered: no keepalive is sent to a responder that did not offer one", () => {
    const link = channelPair(0);
    expect(reasonOf(() => link.initiator.ping(PAYLOAD))).toBe("invalid_input");
    expect(link.toResponder).toEqual([]);
  });

  it("refuse a keepalive the channel did not agree on, from an initiator that pings anyway", () => {
    const link = channelPair(0);
    // Sealed with the initiator's own transport, as an initiator that ignored the reply would send.
    const rogue = encodeMeshFrame({ type: "ping", streamId: 0, data: PAYLOAD });
    expect(
      link.responder.receive(meshRecord(link.handshake.transport.encrypt(rogue)).slice(2)),
    ).toBe("traffic");
    expect(link.responder.closed).toBe(true);
    expect(link.closes).toEqual(["responder malformed_frame"]);
    expect(link.toInitiator).toEqual([]);
  });

  it("never let a responder ping", () => {
    const link = channelPair(MESH_SUPPORTED_FEATURES);
    expect(reasonOf(() => link.responder.ping(PAYLOAD))).toBe("invalid_input");
    expect(link.toInitiator).toEqual([]);
  });
});

describe("keepalive", () => {
  it("answers a ping with a pong, and labels both as keepalives, never traffic", () => {
    const link = channelPair(MESH_SUPPORTED_FEATURES);
    link.initiator.ping(PAYLOAD);
    expect(link.toResponder.map(([, kind]) => kind)).toEqual(["keepalive"]);
    expect(link.responder.receive(lastRecord(link.toResponder))).toBe("keepalive");
    expect(link.toInitiator.map(([, kind]) => kind)).toEqual(["keepalive"]);
    expect(link.initiator.receive(lastRecord(link.toInitiator))).toBe("keepalive");
    // A stream's frames are traffic, both ways.
    link.initiator.open("http", new Uint8Array(0), {
      data: () => {},
      end: () => {},
      reset: () => {},
      credit: () => {},
    });
    expect(link.toResponder.at(-1)?.[1]).toBe("traffic");
    expect(link.responder.receive(lastRecord(link.toResponder))).toBe("traffic");
  });

  const toResponderNow = (link: ReturnType<typeof channelPair>) => {
    for (const [record] of link.toResponder.splice(0)) link.responder.receive(record);
  };

  it("reports a quiet route after the miss limit, then closes the channel", () => {
    const link = channelPair(MESH_SUPPORTED_FEATURES);
    // The PINGs go out, and nothing at all comes back.
    for (let tick = 0; tick < MESH_KEEPALIVE_MAX_MISSES; tick += 1) {
      link.initiator.keepaliveTick();
      toResponderNow(link);
      link.toInitiator.splice(0);
    }
    expect(link.missed).toEqual([]);
    expect(link.initiator.closed).toBe(false);
    link.initiator.keepaliveTick();
    expect(link.missed).toEqual(["missed"]);
    expect(link.initiator.closed).toBe(true);
  });

  it("never reports a slow but busy route, whose answers all arrive too late", () => {
    const link = channelPair(MESH_SUPPORTED_FEATURES);
    const stream = link.initiator.open("http", new Uint8Array(0), {
      data: () => {},
      end: () => {},
      reset: () => {},
      credit: () => {},
    });
    toResponderNow(link);
    // Everything the responder sends arrives in order, an interval late: each PONG lands after
    // the next PING has gone, so it is stale, and only the traffic shows the route is up.
    const lag = 1;
    const inFlight: Array<Array<[Uint8Array, MeshRecordKind]>> = [];
    for (let tick = 0; tick < MESH_KEEPALIVE_MAX_MISSES * 6; tick += 1) {
      link.initiator.keepaliveTick();
      link.responder.send(stream, Uint8Array.of(tick));
      toResponderNow(link);
      inFlight.push(link.toInitiator.splice(0));
      if (inFlight.length > lag) {
        for (const [record] of inFlight.shift() ?? []) link.initiator.receive(record);
      }
    }
    expect([link.missed, link.closes]).toEqual([[], []]);
    expect(link.initiator.closed).toBe(false);
  });

  it("does nothing on a responder, or when keepalives were not agreed", () => {
    const offered = channelPair(MESH_SUPPORTED_FEATURES);
    const unagreed = channelPair(0);
    for (let tick = 0; tick < MESH_KEEPALIVE_MAX_MISSES * 2; tick += 1) {
      offered.responder.keepaliveTick();
      unagreed.initiator.keepaliveTick();
    }
    expect([offered.toInitiator, unagreed.toResponder, offered.missed, unagreed.missed]).toEqual([
      [],
      [],
      [],
      [],
    ]);
  });

  it("keeps a quiet route whose PONGs answer every PING, for many times the miss limit", () => {
    const link = channelPair(MESH_SUPPORTED_FEATURES);
    for (let tick = 0; tick < MESH_KEEPALIVE_MAX_MISSES * 6; tick += 1) {
      link.initiator.keepaliveTick();
      toResponderNow(link);
      for (const [record] of link.toInitiator.splice(0)) link.initiator.receive(record);
    }
    expect([link.missed, link.closes, link.initiator.closed]).toEqual([[], [], false]);
  });

  it("counts records the mux drops as signs of life", () => {
    const link = channelPair(MESH_SUPPORTED_FEATURES);
    const stream = link.initiator.open("http", new Uint8Array(0), {
      data: () => {},
      end: () => {},
      reset: () => {},
      credit: () => {},
    });
    toResponderNow(link);
    // This side resets the stream; the responder, not yet aware, keeps sending on it.
    link.initiator.reset(stream, "cancel");
    for (let tick = 0; tick < MESH_KEEPALIVE_MAX_MISSES * 4; tick += 1) {
      link.initiator.keepaliveTick();
      link.toResponder.splice(0);
      link.responder.send(stream, Uint8Array.of(tick));
      for (const [record, kind] of link.toInitiator.splice(0)) {
        if (kind === "traffic") link.initiator.receive(record);
      }
    }
    expect([link.missed, link.initiator.closed]).toEqual([[], false]);
  });

  it("reports nothing from a closed channel's keepalive", () => {
    const link = channelPair(MESH_SUPPORTED_FEATURES);
    link.initiator.close();
    for (let tick = 0; tick < MESH_KEEPALIVE_MAX_MISSES * 4; tick += 1)
      link.initiator.keepaliveTick();
    expect(link.missed).toEqual([]);
  });

  it("closes a channel whose peer opens more streams than it may have refused", () => {
    const link = channelPair(MESH_SUPPORTED_FEATURES);
    // The responder opens notice after notice; the initiator refuses each, a reset per refusal.
    for (let index = 0; index < MESH_MAX_REFUSED_STREAMS * 50; index += 1) {
      if (link.initiator.closed) break;
      link.responder.open("relay", new Uint8Array(0), {
        data: () => {},
        end: () => {},
        reset: () => {},
        credit: () => {},
      });
      for (const [record] of link.toInitiator.splice(0)) link.initiator.receive(record);
    }
    expect(link.initiator.closed).toBe(true);
    expect(link.closes).toEqual(["initiator stream_state"]);
    expect(link.toResponder.length).toBeLessThanOrEqual(MESH_MAX_REFUSED_STREAMS);
  });

  it("keeps a channel open through exactly as many refusals as the bound allows", () => {
    const link = channelPair(MESH_SUPPORTED_FEATURES);
    const quiet = { data: () => {}, end: () => {}, reset: () => {}, credit: () => {} };
    for (let index = 0; index < MESH_MAX_REFUSED_STREAMS; index += 1) {
      link.responder.open("relay", new Uint8Array(0), quiet);
      for (const [record] of link.toInitiator.splice(0)) link.initiator.receive(record);
    }
    expect(link.initiator.closed).toBe(false);
    link.responder.open("relay", new Uint8Array(0), quiet);
    for (const [record] of link.toInitiator.splice(0)) link.initiator.receive(record);
    expect(link.initiator.closed).toBe(true);
  });

  it("refuses every stream opened on a draining channel, without counting them as a flood", () => {
    const link = channelPair(MESH_SUPPORTED_FEATURES);
    link.responder.drain();
    const codes: Array<string> = [];
    for (let index = 0; index < MESH_MAX_REFUSED_STREAMS * 4; index += 1) {
      link.initiator.open("http", new Uint8Array(0), {
        data: () => {},
        end: () => {},
        reset: (code) => codes.push(code),
        credit: () => {},
      });
      toResponderNow(link);
      for (const [record] of link.toInitiator.splice(0)) link.initiator.receive(record);
    }
    expect(link.responder.closed).toBe(false);
    expect(new Set(codes)).toEqual(new Set(["refused"]));
    expect(codes).toHaveLength(MESH_MAX_REFUSED_STREAMS * 4);
  });

  it("counts a PONG that echoes an earlier PING as no answer", () => {
    const link = channelPair(MESH_SUPPORTED_FEATURES);
    // Encrypted for the initiator's receive direction, as a responder answering late would send it.
    const stale = encodeMeshFrame({ type: "pong", streamId: 0, data: new Uint8Array(8) });
    for (
      let tick = 0;
      tick < MESH_KEEPALIVE_MAX_MISSES * 4 && link.missed.length === 0;
      tick += 1
    ) {
      link.initiator.keepaliveTick();
      link.toResponder.splice(0);
      link.initiator.receive(meshRecord(link.accepted.transport.encrypt(stale)).slice(2));
    }
    expect(link.missed).toEqual(["missed"]);
  });

  it("closes an initiator that is sent a PING, as only initiators ping", () => {
    const link = channelPair(MESH_SUPPORTED_FEATURES);
    // Encrypted for the initiator's receive direction, as a responder that pinged would send it.
    const rogue = encodeMeshFrame({ type: "ping", streamId: 0, data: PAYLOAD });
    link.initiator.receive(meshRecord(link.accepted.transport.encrypt(rogue)).slice(2));
    expect(link.initiator.closed).toBe(true);
    expect(link.closes).toEqual(["initiator malformed_frame"]);
  });
});

describe("mesh origins", () => {
  it("names an identity by its fingerprint and nothing else", () => {
    const origin = meshOriginFor("ABCD-EFGH-IJKL-MNOP-QRST-UVWX-YZ23-4567");
    expect(origin).toBe("http://abcdefghijklmnopqrstuvwxyz234567.t3-mesh.invalid");
    expect(meshOriginFingerprint(origin)).toBe("abcdefghijklmnopqrstuvwxyz234567");
    expect(meshOriginFingerprint(`${origin}/`)).toBe("abcdefghijklmnopqrstuvwxyz234567");
    for (const other of [
      `https://abcdefghijklmnopqrstuvwxyz234567.t3-mesh.invalid`,
      `${origin}/mcp`,
      "http://user@abcdefghijklmnopqrstuvwxyz234567.t3-mesh.invalid",
      "http://abcd.t3-mesh.invalid",
      "http://192.168.1.20:3773",
    ]) {
      expect(meshOriginFingerprint(other)).toBeUndefined();
    }
    expect(meshHostFingerprint("t3-mesh.invalid")).toBeUndefined();
  });
});
