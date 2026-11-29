import {
  acceptMeshInitiator,
  createMeshChannel,
  createMeshRecordReader,
  MESH_MAX_STREAMS,
  type MeshChannel,
  type MeshChannelStreamHandlers,
} from "@t3tools/shared/mesh/channel";
import { createNkInitiatorWith, generateNoiseKeyPair } from "@t3tools/shared/mesh/noise";
import { describe, expect, it } from "@effect/vitest";

import { upgradeInside } from "./MeshRelay.ts";
import { meshChannelFull, meshStreamFreed, MeshStreamSocket } from "./MeshStreamSocket.ts";

const EMPTY = new Uint8Array(0);
const silent: MeshChannelStreamHandlers = {
  data: () => {},
  end: () => {},
  reset: () => {},
  credit: () => {},
};

/** Two ends of one channel joined in memory, and how many streams the far end has taken. */
const channelPair = () => {
  const staticKey = generateNoiseKeyPair();
  const initiator = createNkInitiatorWith({
    responderStaticPublicKey: staticKey.publicKey,
    ephemeralPrivateKey: generateNoiseKeyPair().privateKey,
  });
  const accepted = acceptMeshInitiator({ staticKey, first: initiator.writeFirst(), features: 0 });
  const [reply] = createMeshRecordReader().push(accepted.reply);
  if (reply === undefined) throw new Error("the reply is one record");
  const established = initiator.readSecond(reply);
  const toFar = createMeshRecordReader();
  const toNear = createMeshRecordReader();
  let taken = 0;
  const far: MeshChannel = createMeshChannel({
    transport: accepted.transport,
    role: "responder",
    features: 0,
    write: (bytes) => queueMicrotask(() => toNear.push(bytes).forEach((r) => near.receive(r))),
    accept: () => {
      taken += 1;
      return silent;
    },
    onClose: () => {},
  });
  const near: MeshChannel = createMeshChannel({
    transport: established.transport,
    role: "initiator",
    features: 0,
    write: (bytes) => queueMicrotask(() => toFar.push(bytes).forEach((r) => far.receive(r))),
    onClose: () => {},
  });
  return { near, far, taken: () => taken };
};

/** Every stream `channel` may hold, each carried by its own socket. */
const fill = (channel: MeshChannel) =>
  Array.from({ length: MESH_MAX_STREAMS }, () => {
    const socket = new MeshStreamSocket(channel);
    socket.on("error", () => {});
    socket.attach(channel.open("http", EMPTY, socket.handlers));
    return socket;
  });

const settle = async () => {
  for (let turn = 0; turn < 20; turn += 1) await Promise.resolve();
};

describe("room on a full mesh channel", () => {
  it("is given once any socket on it goes", async () => {
    const { near } = channelPair();
    const sockets = fill(near);
    let roomy = false;
    void (async () => {
      while (meshChannelFull(near)) await meshStreamFreed(near);
      roomy = true;
    })();
    await settle();
    expect(roomy).toBe(false);
    sockets[0]?.destroy();
    await settle();
    expect(roomy).toBe(true);
  });

  it("is given when the channel closes, so nothing waits on a channel that is gone", async () => {
    const { near } = channelPair();
    fill(near);
    let roomy = false;
    void (async () => {
      while (meshChannelFull(near)) await meshStreamFreed(near);
      roomy = true;
    })();
    await settle();
    near.close();
    await settle();
    expect(roomy).toBe(true);
  });

  it("is waited for by a relay's onward upgrade, which then opens its stream", async () => {
    const { near, taken } = channelPair();
    const sockets = fill(near);
    await settle();
    expect(taken()).toBe(MESH_MAX_STREAMS);
    let failed = false;
    void upgradeInside(near, "relay.t3-mesh.invalid", {}).catch(() => {
      failed = true;
    });
    await settle();
    expect(failed).toBe(false);
    sockets[0]?.destroy();
    await settle();
    expect(taken()).toBe(MESH_MAX_STREAMS + 1);
    expect(failed).toBe(false);
    near.close();
  });

  it("is taken by onward upgrades started at once only as far as the cap, the rest waiting", async () => {
    const { near, taken } = channelPair();
    let failed = 0;
    for (let index = 0; index <= MESH_MAX_STREAMS; index += 1) {
      void upgradeInside(near, "relay.t3-mesh.invalid", {}).catch(() => {
        failed += 1;
      });
    }
    await settle();
    expect(taken()).toBe(MESH_MAX_STREAMS);
    expect(failed).toBe(0);
    near.close();
  });
});
