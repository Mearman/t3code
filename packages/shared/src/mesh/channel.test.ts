import { EnvironmentId } from "@t3tools/contracts";
import { describe, expect, it } from "@effect/vitest";
import { vi } from "vite-plus/test";

import {
  acceptMeshInitiator,
  createMeshChannel,
  createMeshRecordReader,
  MESH_CERTIFICATE_MAX_BYTES,
  type MeshChannelStreamHandlers,
  meshRecord,
  startMeshInitiator,
} from "./channel.ts";
import { reasonOf } from "./errors.testkit.ts";
import { generateMeshIdentityKeyPair, signMeshStaticKeyCertificate } from "./identity.ts";
import { generateNoiseKeyPair } from "./noise.ts";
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
      staticPrivateKey: staticKey.privateKey,
      first: unpacked(started.first),
    });
    const initiator = started.finish(unpacked(accepted.reply));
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
            staticPrivateKey: staticKey.privateKey,
            first: new Uint8Array(size),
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
      staticPrivateKey: staticKey.privateKey,
      first: unpacked(started.first),
    });
    const resets: Array<string> = [];
    const closes: Array<unknown> = [];
    const responder = createMeshChannel({
      transport: accepted.transport,
      role: "responder",
      write: () => {},
      accept: () => ({ ...silent, reset: (code) => resets.push(code) }),
      onClose: (violation) => closes.push(violation),
    });
    const toResponder: Array<Uint8Array> = [];
    const initiator = createMeshChannel({
      transport: started.finish(unpacked(accepted.reply)),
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

const lastRecord = (writes: ReadonlyArray<readonly [Uint8Array, string]>) => {
  const last = writes.at(-1);
  if (last === undefined) throw new Error("nothing written");
  return last[0];
};

describe("keepalive", () => {
  it("answers a ping with a pong, and labels both as keepalives, never traffic", () => {
    const { identity, staticKey, record } = certificateRecord();
    const started = startMeshInitiator({
      certificateRecord: record,
      identityPublicKey: identity.publicKey,
      environmentId,
      nowSeconds: NOW,
    });
    if (!started.ok) throw new Error(started.reason);
    const accepted = acceptMeshInitiator({
      staticPrivateKey: staticKey.privateKey,
      first: unpacked(started.first),
    });
    const toResponder: Array<[Uint8Array, string]> = [];
    const toInitiator: Array<[Uint8Array, string]> = [];
    const pongs: Array<Uint8Array> = [];
    const responder = createMeshChannel({
      transport: accepted.transport,
      role: "responder",
      write: (framed, kind) => toInitiator.push([unpacked(framed), kind]),
      accept: () => ({ data: () => {}, end: () => {}, reset: () => {}, credit: () => {} }),
      onClose: () => {},
    });
    const initiator = createMeshChannel({
      transport: started.finish(unpacked(accepted.reply)),
      role: "initiator",
      write: (framed, kind) => toResponder.push([unpacked(framed), kind]),
      onPong: (data) => pongs.push(data),
      onClose: () => {},
    });
    const payload = Uint8Array.of(0, 0, 0, 0, 0, 0, 0, 1);
    initiator.ping(payload);
    expect(toResponder.map(([, kind]) => kind)).toEqual(["keepalive"]);
    expect(responder.receive(lastRecord(toResponder))).toBe("keepalive");
    expect(toInitiator.map(([, kind]) => kind)).toEqual(["keepalive"]);
    expect(initiator.receive(lastRecord(toInitiator))).toBe("keepalive");
    expect(pongs).toEqual([payload]);
    // A stream's frames are traffic, both ways.
    initiator.open("http", new Uint8Array(0), {
      data: () => {},
      end: () => {},
      reset: () => {},
      credit: () => {},
    });
    expect(toResponder.at(-1)?.[1]).toBe("traffic");
    expect(responder.receive(lastRecord(toResponder))).toBe("traffic");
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
