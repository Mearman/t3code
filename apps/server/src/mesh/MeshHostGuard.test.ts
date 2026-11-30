// @effect-diagnostics nodeBuiltinImport:off - Plain requests name any Host, as a raw client can.
import * as NodeHttp from "node:http";

import { NodeHttpServer } from "@effect/platform-node";
import { meshIdentityFingerprint } from "@t3tools/shared/mesh/identity";
import { generateMeshIdentityKeyPair } from "@t3tools/shared/mesh/keys.testkit";
import { meshOriginFor } from "@t3tools/shared/mesh/origin";
import { expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";

import { descriptorOf } from "../peer/PeerLinks.testkit.ts";
import {
  certified,
  rawChannel,
  requestOver,
  serveMachine,
  withIdentity,
} from "./MeshChannel.testkit.ts";

const box = descriptorOf("environment-box", "Box");

/** The status of a plain request on the machine's listener with this `Host`. */
const plainStatus = (url: string, host: string, headers: Record<string, string> = {}) =>
  Effect.promise(
    () =>
      new Promise<number>((resolve, reject) => {
        const target = new URL(url);
        const request = NodeHttp.request({
          host: target.hostname,
          port: Number(target.port),
          path: "/test/authenticated",
          headers: { ...headers, host },
          agent: false,
        });
        request.on("response", (response) => {
          response.resume();
          resolve(response.statusCode ?? 0);
        });
        request.on("error", reject);
        request.end();
      }),
  );

it.effect("refuses a mesh host outside a channel before authentication, and serves it inside", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const identity = generateMeshIdentityKeyPair();
      const b = yield* serveMachine({
        descriptor: withIdentity(box, identity),
        proof: identity,
        channel: certified(identity, box.environmentId),
      });
      const session = yield* b.auth.issueMcpClientSession({
        label: "T3 Code · Laptop",
        access: "read-only",
        peerLink: true,
        client: { deviceType: "bot" },
      });
      const bearer = { authorization: `Bearer ${session.token}` };
      const meshHost = new URL(meshOriginFor(meshIdentityFingerprint(identity.publicKey))).host;
      // A valid credential is not reached: the request is refused first.
      for (const host of [
        meshHost,
        `${meshHost}:80`,
        "T3-MESH.INVALID.",
        "x.t3-mesh.invalid:3773",
      ]) {
        expect(yield* plainStatus(b.url, host, bearer), host).toBe(421);
      }
      expect(yield* plainStatus(b.url, "localhost", bearer)).toBe(200);
      expect(yield* plainStatus(b.url, "t3-mesh.invalid.example", bearer)).toBe(200);

      const raw = yield* rawChannel(b.url, identity, box.environmentId);
      const channel = raw.channel;
      if (channel === undefined) return yield* Effect.die("no channel");
      const inside = yield* requestOver(
        channel,
        `GET /test/authenticated HTTP/1.1\r\nHost: ${meshHost}\r\nAuthorization: ${bearer.authorization}\r\n\r\n`,
      );
      expect(Number(inside.slice(9, 12))).toBe(200);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);
