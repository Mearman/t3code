import { NodeHttpServer } from "@effect/platform-node";
import { expect, it } from "@effect/vitest";
import {
  type ExecutionEnvironmentDescriptor,
  OrchestratorMcpFailure,
  OrchestratorMcpThreadListInput,
  OrchestratorMcpThreadListResult,
  type PeerLink,
  type PeerLinkMigrateToMeshInput,
} from "@t3tools/contracts";
import {
  generateMeshIdentityKeyPair,
  meshIdentityFingerprint,
  type MeshIdentityKeyPair,
} from "@t3tools/shared/mesh/identity";
import { meshOriginFor } from "@t3tools/shared/mesh/origin";
import { Tool, Toolkit } from "effect/ai";
import * as Context from "effect/Context";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Base64Url from "effect/encoding/Base64Url";
import * as Option from "effect/Option";
import * as Ref from "effect/Ref";
import * as SqlClient from "effect/sql/SqlClient";
import * as Fiber from "effect/Fiber";
import * as TestClock from "effect/testing/TestClock";

import * as McpHttpServer from "../mcp/McpHttpServer.ts";
import * as McpInvocationContext from "../mcp/McpInvocationContext.ts";
import * as McpToolAccess from "../mcp/McpToolAccess.ts";
import { descriptorOf, linkTo, servePeer } from "../peer/PeerLinks.testkit.ts";
import * as PeerMcpClient from "../peer/PeerMcpClient.ts";
import type { DiscoveredEntry } from "./discoveredEnvironments.ts";
import {
  certified,
  concatenated,
  entryFor,
  type Linking,
  linking as linking_,
  persistentState,
  tapTo,
  withIdentity,
} from "./MeshChannel.testkit.ts";
import * as MeshChannelKey from "./MeshChannelKey.ts";
import * as MeshChannelRoute from "./MeshChannelRoute.ts";
import { formatMigrations, MESH_MIGRATION_CHECK_TIMEOUT, migrateToMesh } from "./meshMigration.ts";

const laptop = descriptorOf("environment-laptop", "Laptop");
const box = descriptorOf("environment-box", "Box");
const tower = descriptorOf("environment-tower", "Tower");
const linking = linking_(laptop);

const threadToolkit = Toolkit.make(
  Tool.make("t3_thread_list", {
    description: "Lists threads.",
    parameters: OrchestratorMcpThreadListInput,
    success: OrchestratorMcpThreadListResult,
    failure: OrchestratorMcpFailure,
    failureMode: "return",
    dependencies: [McpInvocationContext.McpInvocationContext],
  }),
);

/** A machine reached by a tunnel link from `a`, heard on the mesh through a tap. */
const tunnelLinked = Effect.fn(function* (
  a: Linking,
  descriptor: ExecutionEnvironmentDescriptor,
  options: { readonly channel?: boolean; readonly heardAs?: MeshIdentityKeyPair } = {},
) {
  const identity = generateMeshIdentityKeyPair();
  // What the link looks like each time the machine answers a thread read, and whether it refuses.
  const seenDuringCheck = yield* Ref.make<ReadonlyArray<ReadonlyArray<string>>>([]);
  const refuseThreads = yield* Ref.make(false);
  const refusal = yield* Ref.make("Threads could not be read.");
  // Runs before each answer, with the count of reads so far; it may hold or cut the read.
  const beforeAnswer = yield* Ref.make<(reads: number) => Effect.Effect<void>>(() => Effect.void);
  const entered = yield* Deferred.make<void>();
  const handlers = McpToolAccess.toLayer(threadToolkit, {
    t3_thread_list: McpToolAccess.reads(() =>
      Effect.gen(function* () {
        const link = yield* a.links.get(descriptor.environmentId).pipe(Effect.orDie);
        if (Option.isSome(link)) {
          yield* Ref.update(seenDuringCheck, (seen) => [...seen, link.value.urls]);
        }
        yield* Deferred.succeed(entered, undefined);
        yield* (yield* Ref.get(beforeAnswer))((yield* Ref.get(seenDuringCheck)).length);
        if (yield* Ref.get(refuseThreads)) {
          return yield* new OrchestratorMcpFailure({
            code: "orchestration_error",
            message: yield* Ref.get(refusal),
          });
        }
        return { projectId: null, currentThreadId: null, threads: [], nextCursor: null, total: 0 };
      }),
    ),
  });
  // As `serveMachine` serves one, with these tools at its `/mcp`.
  const machine = yield* Layer.build(Layer.fresh(NodeHttpServer.layerTest)).pipe(
    Effect.flatMap((server) =>
      servePeer(
        withIdentity(descriptor, identity),
        McpHttpServer.toolkitRegistration(threadToolkit, handlers),
        options.channel === false
          ? Layer.empty
          : MeshChannelRoute.layer.pipe(
              Layer.provide(
                Layer.effect(
                  MeshChannelKey.MeshChannelKey,
                  certified(identity, descriptor.environmentId),
                ),
              ),
            ),
        identity,
      ).pipe(Effect.provideContext(server)),
    ),
  );
  // The tunnel link: linked with a pairing code at a loopback port forwarded to the machine.
  const tunnel = yield* tapTo(machine.url);
  const tunnelUrl = new URL(tunnel.url).origin;
  yield* linkTo(a.links, { ...machine, url: tunnelUrl }).pipe(Effect.provide(a.context));
  // Discovery hears it at its own address, which the channel then rides.
  const tap = yield* tapTo(machine.url);
  const entry = yield* entryFor(descriptor, options.heardAs ?? identity, tap.url);
  return {
    machine,
    identity,
    tunnel,
    tunnelUrl,
    tap,
    entry,
    seenDuringCheck,
    refuseThreads,
    refusal,
    beforeAnswer,
    entered,
  };
});

const migrate = (
  a: Linking,
  entries: ReadonlyArray<DiscoveredEntry>,
  input: PeerLinkMigrateToMeshInput,
) =>
  Effect.gen(function* () {
    yield* a.channels.setRoutes(() => entries);
    return yield* migrateToMesh({ active: true, entries }, input, {
      links: a.links,
      channels: a.channels,
      mcp: Context.get(a.context, PeerMcpClient.PeerMcpClient),
    });
  }).pipe(Effect.provide(a.context));

const PROOF_ROUTE = "/.well-known/t3/mesh-identity-proof";

const threadRead = {
  tool: "t3_thread_list",
  arguments: { allProjects: true, limit: 1 },
  limits: { runtimeMode: "approval-required", interactionMode: "plan" },
  success: OrchestratorMcpThreadListResult,
} as const;

const one = (descriptor: ExecutionEnvironmentDescriptor, dryRun = false) =>
  ({ scope: { _tag: "one", environmentId: descriptor.environmentId }, dryRun }) as const;

/** The stored link and its token, which every refused move must leave as they were. */
const snapshot = (a: Linking, descriptor: ExecutionEnvironmentDescriptor) =>
  Effect.gen(function* () {
    const link = yield* a.links.get(descriptor.environmentId);
    const resolved = yield* a.links.resolve(descriptor.environmentId);
    // Using a link may renew it there, which moves its end; everything else stays.
    const { expiresAt: _renewed, lastReachedAt: _reached, ...kept } = Option.getOrThrow(link);
    return { link: kept, token: resolved.token };
  }).pipe(Effect.provide(a.context));

const fingerprintOf = (identity: MeshIdentityKeyPair) =>
  meshIdentityFingerprint(identity.publicKey);

it.effect("moves a heard machine onto the mesh, and the link then works there alone", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const a = yield* linking;
      const b = yield* tunnelLinked(a, box);
      const before = yield* snapshot(a, box);
      const tunnel = b.tunnelUrl;
      expect(before.link.urls).toEqual([tunnel]);

      const { results } = yield* migrate(a, [b.entry], one(box));
      const meshOrigin = meshOriginFor(fingerprintOf(b.identity));
      expect(results).toEqual([
        expect.objectContaining({
          environmentId: box.environmentId,
          outcome: "migrated",
          fingerprint: fingerprintOf(b.identity),
          droppedUrls: [tunnel],
        }),
      ]);
      const after = yield* snapshot(a, box);
      expect(after.link).toEqual({
        ...before.link,
        urls: [meshOrigin],
        meshIdentityKey: Base64Url.encode(b.identity.publicKey),
      });
      // The same credentials: no new session there, and the same token here.
      expect(after.token).toBe(before.token);
      expect((yield* b.machine.linkedSessions).length).toBe(1);

      // A call over the link now goes through the channel, with no tunnel address to fall back to.
      const resolved = yield* a.links.resolve(box.environmentId).pipe(Effect.provide(a.context));
      expect(resolved.url).toBe(meshOrigin);
      const carried = b.tap.sent.length;
      const mcp = Context.get(a.context, PeerMcpClient.PeerMcpClient);
      yield* mcp
        .call({
          environmentId: box.environmentId,
          tool: "t3_thread_list",
          arguments: { allProjects: true, limit: 1 },
          limits: { runtimeMode: "approval-required", interactionMode: "plan" },
          success: OrchestratorMcpThreadListResult,
        })
        .pipe(Effect.provide(a.context));
      expect(b.tap.sent.length).toBeGreaterThan(carried);
      expect((yield* Ref.get(b.seenDuringCheck)).at(-1)).toEqual([meshOrigin]);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("checks a thread read through the channel while the tunnel link still stands", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const a = yield* linking;
      const b = yield* tunnelLinked(a, box);
      yield* migrate(a, [b.entry], one(box));
      // The check ran once, before the move: the link then still named only its tunnel.
      expect(yield* Ref.get(b.seenDuringCheck)).toEqual([[b.tunnelUrl]]);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("sends the link's token only inside the channel, never in clear", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const a = yield* linking;
      const b = yield* tunnelLinked(a, box);
      const { token } = yield* snapshot(a, box);
      const tunnelBefore = b.tunnel.sent.length;
      yield* migrate(a, [b.entry], one(box));
      // The check reached the machine through the tap, and none of it reads there.
      const wire = concatenated([...b.tap.sent, ...b.tap.received]);
      expect(b.tap.connections()).toBeGreaterThan(0);
      expect(wire.length).toBeGreaterThan(0);
      expect(wire).not.toContain(token);
      expect(wire.toLowerCase()).not.toContain("authorization");
      expect(wire).not.toContain("/mcp");
      // The tunnel carried the identity proof only, never the token.
      const overTunnel = concatenated(b.tunnel.sent.slice(tunnelBefore));
      expect(overTunnel).toContain("/.well-known/t3/mesh-identity-proof");
      expect(overTunnel).not.toContain(token);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("leaves a machine heard with another identity as it is, sending nothing", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const a = yield* linking;
      const b = yield* tunnelLinked(a, box, { heardAs: generateMeshIdentityKeyPair() });
      const before = yield* snapshot(a, box);
      const { results } = yield* migrate(a, [b.entry], one(box));
      expect(results.map((result) => result.outcome)).toEqual(["identity_mismatch"]);
      expect(yield* snapshot(a, box)).toEqual(before);
      expect(b.tap.connections()).toBe(0);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("leaves a machine that is not heard as it is", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const a = yield* linking;
      const b = yield* tunnelLinked(a, box);
      const before = yield* snapshot(a, box);
      const { results } = yield* migrate(a, [], one(box));
      expect(results.map((result) => result.outcome)).toEqual(["not_heard"]);
      expect(yield* snapshot(a, box)).toEqual(before);
      expect(b.tap.connections()).toBe(0);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect.each([
  { name: "its thread read fails through the channel", channel: true, refuse: true },
  { name: "it serves no channel", channel: false, refuse: false },
])("keeps the tunnel link when the mesh route fails verification: $name", ({ channel, refuse }) =>
  Effect.scoped(
    Effect.gen(function* () {
      const a = yield* linking;
      const b = yield* tunnelLinked(a, box, { channel });
      yield* Ref.set(b.refuseThreads, refuse);
      const before = yield* snapshot(a, box);
      const { results } = yield* migrate(a, [b.entry], one(box));
      expect(results).toEqual([
        expect.objectContaining({ outcome: "verification_failed", droppedUrls: [b.tunnelUrl] }),
      ]);
      expect(results[0]?.message).toContain("Its tunnel link stays");
      expect(yield* snapshot(a, box)).toEqual(before);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("keeps the tunnel link whole when the move fails halfway through its write", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const a = yield* linking;
      const b = yield* tunnelLinked(a, box);
      const before = yield* snapshot(a, box);
      // The second half of the write fails, as a crash between the two rows would.
      const sql = Context.get(a.context, SqlClient.SqlClient);
      yield* sql`
        CREATE TRIGGER crash_on_identity BEFORE INSERT ON fork_peer_link_mesh_identity
        BEGIN SELECT RAISE(ABORT, 'crash'); END
      `;
      const { results } = yield* migrate(a, [b.entry], one(box));
      expect(results).toEqual([
        expect.objectContaining({ outcome: "write_failed", droppedUrls: [] }),
      ]);
      expect(yield* snapshot(a, box)).toEqual(before);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("moving again finds the link already on the mesh and changes nothing", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const a = yield* linking;
      const b = yield* tunnelLinked(a, box);
      yield* migrate(a, [b.entry], one(box));
      const moved = yield* snapshot(a, box);
      const checks = (yield* Ref.get(b.seenDuringCheck)).length;
      const { results } = yield* migrate(a, [b.entry], one(box));
      expect(results.map((result) => result.outcome)).toEqual(["already_on_mesh"]);
      expect(yield* snapshot(a, box)).toEqual(moved);
      expect((yield* Ref.get(b.seenDuringCheck)).length).toBe(checks);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("a dry run says what would move, sends no credential and changes nothing", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const a = yield* linking;
      const b = yield* tunnelLinked(a, box);
      const before = yield* snapshot(a, box);
      const bearers = (yield* Ref.get(b.machine.bearers)).length;
      const { results } = yield* migrate(a, [b.entry], one(box, true));
      expect(results).toEqual([
        expect.objectContaining({
          outcome: "would_migrate",
          fingerprint: fingerprintOf(b.identity),
          droppedUrls: [b.tunnelUrl],
        }),
      ]);
      expect(yield* snapshot(a, box)).toEqual(before);
      // The snapshot's own resolve sent no token; nothing else reached the machine with one.
      expect((yield* Ref.get(b.machine.bearers)).length).toBe(bearers);
      expect(b.tap.connections()).toBe(0);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("moves only the machine named, and every linked one with --all", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const a = yield* linking;
      const b = yield* tunnelLinked(a, box);
      const t = yield* tunnelLinked(a, tower);
      const towerBefore = yield* snapshot(a, tower);
      const named = yield* migrate(a, [b.entry, t.entry], one(box));
      expect(named.results.map((result) => [result.environmentId, result.outcome])).toEqual([
        [box.environmentId, "migrated"],
      ]);
      expect(yield* snapshot(a, tower)).toEqual(towerBefore);

      const all = yield* migrate(a, [b.entry, t.entry], { scope: { _tag: "all" }, dryRun: false });
      expect(
        Object.fromEntries(all.results.map((result) => [result.environmentId, result.outcome])),
      ).toEqual({ [box.environmentId]: "already_on_mesh", [tower.environmentId]: "migrated" });
      const towerLink: PeerLink = Option.getOrThrow(
        yield* a.links.get(tower.environmentId).pipe(Effect.provide(a.context)),
      );
      expect(towerLink.urls).toEqual([meshOriginFor(fingerprintOf(t.identity))]);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

const sqlOf = (a: Linking) => Context.get(a.context, SqlClient.SqlClient);
const urlsOf = (a: Linking, descriptor: ExecutionEnvironmentDescriptor) =>
  a.links.get(descriptor.environmentId).pipe(
    Effect.map((link) => Option.getOrThrow(link).urls),
    Effect.provide(a.context),
  );

it.effect("with --all, one machine's failed write is its own outcome and the rest still move", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const a = yield* linking;
      const b = yield* tunnelLinked(a, box);
      const t = yield* tunnelLinked(a, tower);
      const towerBefore = yield* snapshot(a, tower);
      yield* sqlOf(a)`
        CREATE TRIGGER crash_tower BEFORE UPDATE OF urls_json ON peer_environment_links
        WHEN NEW.environment_id = 'environment-tower'
        BEGIN SELECT RAISE(ABORT, 'crash'); END
      `;
      const { results } = yield* migrate(a, [b.entry, t.entry], {
        scope: { _tag: "all" },
        dryRun: false,
      });
      expect(
        Object.fromEntries(results.map((result) => [result.environmentId, result.outcome])),
      ).toEqual({ [box.environmentId]: "migrated", [tower.environmentId]: "write_failed" });
      expect(yield* urlsOf(a, box)).toEqual([meshOriginFor(fingerprintOf(b.identity))]);
      expect(yield* snapshot(a, tower)).toEqual(towerBefore);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect.each([
  { name: "a second later", later: true },
  { name: "within the same instant", later: false },
])("refuses to move a link that was linked again after its check: $name", ({ later }) =>
  Effect.scoped(
    Effect.gen(function* () {
      const a = yield* linking;
      const b = yield* tunnelLinked(a, box);
      const key = Base64Url.encode(b.identity.publicKey);
      yield* a.channels.setRoutes(() => [b.entry]);
      yield* a.channels.open(fingerprintOf(b.identity), "Box");
      const resolved = yield* a.links
        .resolveAtMesh(box.environmentId, key)
        .pipe(Effect.provide(a.context));
      if (later) yield* TestClock.adjust("1 second");
      yield* linkTo(a.links, { ...b.machine, url: b.tunnelUrl }).pipe(Effect.provide(a.context));
      const relinked = yield* snapshot(a, box);
      expect(relinked.token).not.toBe(resolved.token);
      const refused = yield* a.links
        .adoptMeshRoute(resolved)
        .pipe(Effect.provide(a.context), Effect.flip);
      expect(refused).toMatchObject({ reason: "unknown_link" });
      expect(yield* snapshot(a, box)).toEqual(relinked);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("never moves a link onto a key other than the one it already keeps", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const a = yield* linking;
      const b = yield* tunnelLinked(a, box);
      yield* migrate(a, [b.entry], one(box));
      yield* sqlOf(a)`
        UPDATE peer_environment_links SET urls_json = ${JSON.stringify([b.tunnelUrl])}
        WHERE environment_id = ${box.environmentId}
      `;
      const resolved = yield* a.links
        .resolveAtMesh(box.environmentId, Base64Url.encode(b.identity.publicKey))
        .pipe(Effect.provide(a.context));
      const other = Base64Url.encode(generateMeshIdentityKeyPair().publicKey);
      const refused = yield* a.links
        .adoptMeshRoute({ ...resolved, identityKey: other })
        .pipe(Effect.provide(a.context), Effect.flip);
      expect(refused).toMatchObject({ reason: "unknown_link" });
      expect(yield* urlsOf(a, box)).toEqual([b.tunnelUrl]);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("a moved link still reaches its machine after a restart with nothing heard", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const state = yield* persistentState;
      const a = yield* linking_(laptop, state);
      const b = yield* tunnelLinked(a, box);
      const { results } = yield* migrate(a, [b.entry], one(box));
      expect(results.map((result) => result.outcome)).toEqual(["migrated"]);
      const restarted = yield* linking_(laptop, state);
      yield* restarted.channels.setRoutes(() => []);
      const listed = yield* Context.get(restarted.context, PeerMcpClient.PeerMcpClient)
        .call({ environmentId: box.environmentId, ...threadRead })
        .pipe(Effect.provide(restarted.context));
      expect(listed.total).toBe(0);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("a link that names its mesh origin beside a tunnel still has the tunnel dropped", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const a = yield* linking;
      const b = yield* tunnelLinked(a, box);
      yield* migrate(a, [b.entry], one(box));
      const meshOrigin = meshOriginFor(fingerprintOf(b.identity));
      yield* sqlOf(a)`
        UPDATE peer_environment_links SET urls_json = ${JSON.stringify([b.tunnelUrl, meshOrigin])}
        WHERE environment_id = ${box.environmentId}
      `;
      const { results } = yield* migrate(a, [b.entry], one(box));
      expect(results.map((result) => result.outcome)).toEqual(["migrated"]);
      expect(yield* urlsOf(a, box)).toEqual([meshOrigin]);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("compares the key a link keeps, asking the tunnel for no new proof", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const a = yield* linking;
      const b = yield* tunnelLinked(a, box);
      yield* migrate(a, [b.entry], one(box));
      yield* sqlOf(a)`
        UPDATE peer_environment_links SET urls_json = ${JSON.stringify([b.tunnelUrl])}
        WHERE environment_id = ${box.environmentId}
      `;
      const other = yield* entryFor(box, generateMeshIdentityKeyPair(), b.tap.url);
      const mismatch = yield* migrate(a, [other], one(box));
      expect(mismatch.results.map((result) => result.outcome)).toEqual(["identity_mismatch"]);
      const tunnelBefore = b.tunnel.sent.length;
      const again = yield* migrate(a, [b.entry], one(box));
      expect(again.results.map((result) => result.outcome)).toEqual(["migrated"]);
      expect(concatenated(b.tunnel.sent.slice(tunnelBefore))).not.toContain(PROOF_ROUTE);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("asks the tunnel once for a signed proof before pinning a key on first use", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const a = yield* linking;
      const b = yield* tunnelLinked(a, box);
      const tunnelBefore = b.tunnel.sent.length;
      const { results } = yield* migrate(a, [b.entry], one(box));
      expect(results.map((result) => result.outcome)).toEqual(["migrated"]);
      const overTunnel = concatenated(b.tunnel.sent.slice(tunnelBefore));
      expect(overTunnel.split(PROOF_ROUTE).length - 1).toBe(1);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("prints a refusal from the machine without anything a terminal acts on", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const a = yield* linking;
      const b = yield* tunnelLinked(a, box);
      yield* Ref.set(b.refuseThreads, true);
      yield* Ref.set(b.refusal, "bad \u001b]0;owned\u0007 \u001b[2J text");
      const { results } = yield* migrate(a, [b.entry], one(box));
      expect(results.map((result) => result.outcome)).toEqual(["verification_failed"]);
      const unsafe = /[\u0000-\u001f\u007f-\u009f]/u;
      expect(results[0]?.message).not.toMatch(unsafe);
      expect(formatMigrations(results)).not.toMatch(unsafe);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("gives up on a thread read that never answers, keeping the tunnel link", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const a = yield* linking;
      const b = yield* tunnelLinked(a, box);
      const before = yield* snapshot(a, box);
      yield* Ref.set(b.beforeAnswer, () => Effect.never);
      const running = yield* migrate(a, [b.entry], one(box)).pipe(Effect.forkScoped);
      yield* Deferred.await(b.entered);
      yield* TestClock.adjust(MESH_MIGRATION_CHECK_TIMEOUT);
      const { results } = yield* Fiber.join(running);
      expect(results).toEqual([expect.objectContaining({ outcome: "verification_failed" })]);
      expect(results[0]?.message).toContain("in time");
      expect(yield* snapshot(a, box)).toEqual(before);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("tries the thread read once more when the channel under it ends", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const a = yield* linking;
      const b = yield* tunnelLinked(a, box);
      // The first read loses its channel, as one drained at its lifetime does.
      yield* Ref.set(b.beforeAnswer, (reads) =>
        reads === 1
          ? Effect.sync(() => b.tap.sockets.forEach((socket) => socket.destroy())).pipe(
              Effect.andThen(Effect.never),
            )
          : Effect.void,
      );
      const { results } = yield* migrate(a, [b.entry], one(box));
      expect(results.map((result) => result.outcome)).toEqual(["migrated"]);
      expect((yield* Ref.get(b.seenDuringCheck)).length).toBe(2);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);
