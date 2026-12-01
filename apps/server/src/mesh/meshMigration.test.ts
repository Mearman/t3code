import { NodeHttpServer } from "@effect/platform-node";
import { expect, it } from "@effect/vitest";
import {
  EnvironmentId,
  type ExecutionEnvironmentDescriptor,
  OrchestratorMcpFailure,
  OrchestratorMcpThreadListResult,
  type PeerLink,
  PeerLinkError,
  type PeerLinkMigrateToMeshInput,
  PeerLinkMigrateToMeshResult,
} from "@t3tools/contracts";
import { meshIdentityFingerprint, type MeshIdentityKeyPair } from "@t3tools/shared/mesh/identity";
import { generateMeshIdentityKeyPair } from "@t3tools/shared/mesh/keys.testkit";
import { meshOriginFor } from "@t3tools/shared/mesh/origin";
import * as Context from "effect/Context";
import * as Deferred from "effect/Deferred";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Base64Url from "effect/encoding/Base64Url";
import * as Option from "effect/Option";
import * as Ref from "effect/Ref";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";
import * as Fiber from "effect/Fiber";
import * as TestClock from "effect/testing/TestClock";

import { descriptorOf, linkTo } from "../peer/PeerLinks.testkit.ts";
import * as PeerLinks from "../peer/PeerLinks.ts";
import * as PeerMcpClient from "../peer/PeerMcpClient.ts";
import { type DiscoveredEntry, MESH_DISCOVERED_TTL } from "./discoveredEnvironments.ts";
import {
  concatenated,
  entryFor,
  lanAddress,
  type Linking,
  linking as linking_,
  persistentState,
  serveMachine,
  tapTo,
  withIdentity,
} from "./MeshChannel.testkit.ts";
import { MeshChannelLimits } from "./MeshChannelRoute.ts";
import { noThreads, serveThreadMachine } from "./meshMigration.testkit.ts";
import {
  formatMigrations,
  MESH_MIGRATION_CHECK_TIMEOUT,
  MESH_MIGRATION_THREAD_CHECK,
  migrateToMesh,
} from "./meshMigration.ts";

const laptop = descriptorOf("environment-laptop", "Laptop");
const box = descriptorOf("environment-box", "Box");
const tower = descriptorOf("environment-tower", "Tower");
const linking = linking_(laptop);

/** A machine reached by a tunnel link from `a`, heard on the mesh through a tap. */
const tunnelLinked = Effect.fn(function* (
  a: Linking,
  descriptor: ExecutionEnvironmentDescriptor,
  options: {
    readonly channel?: boolean;
    readonly heardAs?: MeshIdentityKeyPair;
    readonly limits?: Partial<typeof MeshChannelLimits.Service>;
  } = {},
) {
  const identity = generateMeshIdentityKeyPair();
  // What the link looks like each time the machine answers a thread read, and whether it refuses.
  const seenDuringCheck = yield* Ref.make<ReadonlyArray<ReadonlyArray<string>>>([]);
  const refuseThreads = yield* Ref.make(false);
  const refusal = yield* Ref.make("Threads could not be read.");
  // Runs before each answer, with the count of reads so far; it may hold or cut the read.
  const beforeAnswer = yield* Ref.make<(reads: number) => Effect.Effect<void>>(() => Effect.void);
  const entered = yield* Deferred.make<void>();
  // Every thread read's input, in order.
  const params = yield* Ref.make<ReadonlyArray<unknown>>([]);
  const machine = yield* serveThreadMachine({
    descriptor,
    identity,
    ...(options.channel === false ? { channel: false } : {}),
    ...(options.limits === undefined ? {} : { limits: options.limits }),
    list: (input) =>
      Effect.gen(function* () {
        yield* Ref.update(params, (seen) => [...seen, input]);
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
        return noThreads;
      }),
  });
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
    params,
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

const identityOf = (pair: MeshIdentityKeyPair) => {
  const identity = PeerLinks.meshIdentityOf(Base64Url.encode(pair.publicKey));
  if (identity === undefined) throw new Error("A generated identity key always decodes.");
  return identity;
};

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
      yield* a.channels.setRoutes(() => [b.entry]);
      yield* a.channels.open(fingerprintOf(b.identity), "Box");
      const resolved = yield* a.links
        .resolveAtMesh(box.environmentId, identityOf(b.identity))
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
        .resolveAtMesh(box.environmentId, identityOf(b.identity))
        .pipe(Effect.provide(a.context));
      const other = identityOf(generateMeshIdentityKeyPair());
      const refused = yield* a.links
        .adoptMeshRoute({ ...resolved, identity: other })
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
        .call({ environmentId: box.environmentId, ...MESH_MIGRATION_THREAD_CHECK })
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

const outcomes = (results: ReadonlyArray<{ readonly outcome: string }>) =>
  results.map((result) => result.outcome);
const all = { scope: { _tag: "all" }, dryRun: false } as const;

const resultJson = Schema.fromJsonString(PeerLinkMigrateToMeshResult);
const encodeResult = Schema.encodeEffect(resultJson);
const decodeResult = Schema.decodeUnknownEffect(resultJson);

/** Moves the link once, which stores its key, then puts `urls` back on it. */
const keyStoredWith = (
  a: Linking,
  b: Effect.Success<ReturnType<typeof tunnelLinked>>,
  urls: ReadonlyArray<string>,
) =>
  Effect.gen(function* () {
    const first = yield* migrate(a, [b.entry], one(box));
    expect(outcomes(first.results)).toEqual(["migrated"]);
    yield* sqlOf(a)`
      UPDATE peer_environment_links SET urls_json = ${JSON.stringify(urls)}
      WHERE environment_id = ${box.environmentId}
    `;
  });

it.effect("leaves a link with no loopback tunnel as it is, whatever key it keeps", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const a = yield* linking;
      const b = yield* tunnelLinked(a, box);
      const https = "https://box.example.invalid";
      yield* keyStoredWith(a, b, [https]);
      const { results } = yield* migrate(a, [b.entry], one(box));
      expect(outcomes(results)).toEqual(["not_a_tunnel_link"]);
      expect(results[0]?.message).not.toContain("ssh");
      expect(yield* urlsOf(a, box)).toEqual([https]);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("with --all, a link whose stored address does not parse is its own result", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const a = yield* linking;
      const b = yield* tunnelLinked(a, box);
      const t = yield* tunnelLinked(a, tower);
      yield* sqlOf(a)`
        UPDATE peer_environment_links SET urls_json = ${JSON.stringify(["not a url"])}
        WHERE environment_id = ${tower.environmentId}
      `;
      const { results } = yield* migrate(a, [b.entry, t.entry], all);
      expect(
        Object.fromEntries(results.map((result) => [result.environmentId, result.outcome])),
      ).toEqual({ [box.environmentId]: "migrated", [tower.environmentId]: "unreadable" });
      expect(yield* urlsOf(a, tower)).toEqual(["not a url"]);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("reports a stored key that does not decode as unreadable, leaving the link", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const a = yield* linking;
      const b = yield* tunnelLinked(a, box);
      yield* keyStoredWith(a, b, [b.tunnelUrl]);
      yield* sqlOf(a)`
        UPDATE fork_peer_link_mesh_identity SET mesh_identity_key = 'not-a-key'
        WHERE environment_id = ${box.environmentId}
      `;
      // Reported as stored, before anything is heard or asked.
      const { results } = yield* migrate(a, [], one(box));
      expect(outcomes(results)).toEqual(["unreadable"]);
      expect(results[0]?.message).toContain("key that cannot be read");
      expect(yield* urlsOf(a, box)).toEqual([b.tunnelUrl]);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("with --all, a defect in one link is its own result and the rest still move", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const a = yield* linking;
      const b = yield* tunnelLinked(a, box);
      const t = yield* tunnelLinked(a, tower);
      const entries = [b.entry, t.entry];
      yield* a.channels.setRoutes(() => entries);
      const { results } = yield* migrateToMesh({ active: true, entries }, all, {
        links: {
          ...a.links,
          linkIdentity: (environmentId) =>
            environmentId === tower.environmentId
              ? Effect.die(new TypeError("Invalid URL"))
              : a.links.linkIdentity(environmentId),
        },
        channels: a.channels,
        mcp: Context.get(a.context, PeerMcpClient.PeerMcpClient),
      }).pipe(Effect.provide(a.context));
      expect(
        Object.fromEntries(results.map((result) => [result.environmentId, result.outcome])),
      ).toEqual({ [box.environmentId]: "migrated", [tower.environmentId]: "failed" });
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("with --all, a link unlinked during the run is reported as changed", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const a = yield* linking;
      const b = yield* tunnelLinked(a, box);
      const listed = yield* a.links.stored.pipe(Effect.provide(a.context));
      yield* a.links.unlink(box.environmentId).pipe(Effect.provide(a.context));
      const { results } = yield* migrateToMesh({ active: true, entries: [b.entry] }, all, {
        links: { ...a.links, stored: Effect.succeed(listed) },
        channels: a.channels,
        mcp: Context.get(a.context, PeerMcpClient.PeerMcpClient),
      }).pipe(Effect.provide(a.context));
      expect(outcomes(results)).toEqual(["changed"]);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("two moves of one link at once move it once, and neither says it stayed", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const a = yield* linking;
      const b = yield* tunnelLinked(a, box);
      const both = yield* Effect.all(
        [migrate(a, [b.entry], one(box)), migrate(a, [b.entry], one(box))],
        { concurrency: 2 },
      );
      const results = both.flatMap((run) => run.results);
      expect(outcomes(results)).toContain("migrated");
      for (const result of results.filter((each) => each.outcome === "changed")) {
        expect(result.message).not.toContain("stays as it was");
      }
      expect(yield* urlsOf(a, box)).toEqual([meshOriginFor(fingerprintOf(b.identity))]);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("the check reads one thread row across every project", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const a = yield* linking;
      const b = yield* tunnelLinked(a, box);
      yield* migrate(a, [b.entry], one(box));
      expect(yield* Ref.get(b.params)).toEqual([
        expect.objectContaining({ allProjects: true, limit: 1 }),
      ]);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("a machine answering at its mesh origin as another environment is not moved", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const a = yield* linking;
      const b = yield* tunnelLinked(a, box);
      yield* keyStoredWith(a, b, [b.tunnelUrl]);
      yield* Ref.update(b.machine.descriptor, (current) => ({
        ...current,
        environmentId: tower.environmentId,
      }));
      const { results } = yield* migrate(a, [b.entry], one(box));
      expect(outcomes(results)).toEqual(["verification_failed"]);
      expect(yield* urlsOf(a, box)).toEqual([b.tunnelUrl]);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("pins no key that a tunnel answering as another environment proves", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const a = yield* linking;
      const b = yield* tunnelLinked(a, box);
      yield* Ref.update(b.machine.descriptor, (current) => ({
        ...current,
        environmentId: tower.environmentId,
      }));
      const { results } = yield* migrate(a, [b.entry], one(box, true));
      expect(outcomes(results)).toEqual(["verification_failed"]);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("a machine that no longer keeps a linked agent's limits is not moved", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const a = yield* linking;
      const b = yield* tunnelLinked(a, box);
      yield* Ref.update(b.machine.descriptor, (current) => ({
        ...current,
        capabilities: { ...current.capabilities, linkFence: false },
      }));
      const { results } = yield* migrate(a, [b.entry], one(box));
      expect(outcomes(results)).toEqual(["verification_failed"]);
      expect(yield* urlsOf(a, box)).toEqual([b.tunnelUrl]);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("refuses to move links while discovery is off", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const a = yield* linking;
      const b = yield* tunnelLinked(a, box);
      const refused = yield* migrateToMesh({ active: false, entries: [b.entry] }, one(box), {
        links: a.links,
        channels: a.channels,
        mcp: Context.get(a.context, PeerMcpClient.PeerMcpClient),
      }).pipe(Effect.provide(a.context), Effect.flip);
      expect(refused).toMatchObject({ reason: "disabled" });
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("reports a machine not heard while another one is", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const a = yield* linking;
      yield* tunnelLinked(a, box);
      const t = yield* tunnelLinked(a, tower);
      const { results } = yield* migrate(a, [t.entry], one(box));
      expect(outcomes(results)).toEqual(["not_heard"]);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("moving again refreshes the heard addresses kept for the link", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const a = yield* linking;
      const b = yield* tunnelLinked(a, box);
      yield* keyStoredWith(a, b, [b.tunnelUrl]);
      yield* sqlOf(a)`
        UPDATE fork_peer_link_mesh_identity SET mesh_urls_json = '[]'
        WHERE environment_id = ${box.environmentId}
      `;
      yield* migrate(a, [b.entry], one(box));
      const rows = yield* sqlOf(a)<{ mesh_urls_json: string }>`
        SELECT mesh_urls_json FROM fork_peer_link_mesh_identity
        WHERE environment_id = ${box.environmentId}
      `;
      expect(JSON.parse(rows[0]?.mesh_urls_json ?? "[]")).toContain(b.tap.url);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect.each([
  { name: "the one it proves", approved: "proven", outcome: "migrated" },
  { name: "another", approved: "other", outcome: "identity_mismatch" },
] as const)("moves only to the fingerprint the user approved: $name", ({ approved, outcome }) =>
  Effect.scoped(
    Effect.gen(function* () {
      const a = yield* linking;
      const b = yield* tunnelLinked(a, box);
      const fingerprint =
        approved === "proven"
          ? fingerprintOf(b.identity)
          : fingerprintOf(generateMeshIdentityKeyPair());
      const { results } = yield* migrate(a, [b.entry], {
        scope: { _tag: "one", environmentId: box.environmentId, fingerprint },
        dryRun: false,
      });
      expect(outcomes(results)).toEqual([outcome]);
      if (outcome === "identity_mismatch") {
        expect(b.tap.connections()).toBe(0);
        expect(yield* urlsOf(a, box)).toEqual([b.tunnelUrl]);
      }
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("a check whose channel outlived its lifetime still moves the link", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const anonymous = MeshChannelLimits.defaultValue().anonymous;
      // No idle close inside the jump, so only the lifetime ends the channel.
      const limits = { anonymous: { ...anonymous, idleLimit: Duration.minutes(30) } };
      const a = yield* linking;
      const b = yield* tunnelLinked(a, box, { limits });
      const entries = [b.entry];
      yield* a.channels.setRoutes(() => entries);
      const { results } = yield* migrateToMesh({ active: true, entries }, one(box), {
        links: a.links,
        channels: {
          // The channel opens, then outlives its lifetime before the check asks anything.
          open: (fingerprint, label) =>
            a.channels
              .open(fingerprint, label)
              .pipe(
                Effect.andThen(
                  TestClock.adjust(Duration.sum(anonymous.lifetime, Duration.seconds(1))),
                ),
              ),
        },
        mcp: Context.get(a.context, PeerMcpClient.PeerMcpClient),
      }).pipe(Effect.provide(a.context));
      expect(outcomes(results)).toEqual(["migrated"]);
      expect((yield* Ref.get(b.seenDuringCheck)).length).toBe(1);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("moving a link with a tunnel and another address keeps the other address", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const a = yield* linking;
      const b = yield* tunnelLinked(a, box);
      const https = "https://box.example.invalid";
      yield* sqlOf(a)`
        UPDATE peer_environment_links SET urls_json = ${JSON.stringify([b.tunnelUrl, https])}
        WHERE environment_id = ${box.environmentId}
      `;
      const { results } = yield* migrate(a, [b.entry], one(box));
      expect(outcomes(results)).toEqual(["migrated"]);
      expect(yield* urlsOf(a, box)).toEqual([meshOriginFor(fingerprintOf(b.identity)), https]);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("a machine last heard longer ago than discovery keeps entries is not heard", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const a = yield* linking;
      const b = yield* tunnelLinked(a, box);
      // Its address may since belong to another machine, so the entry counts for nothing.
      const lastSeenAt = DateTime.subtractDuration(
        b.entry.lastSeenAt,
        Duration.sum(MESH_DISCOVERED_TTL, Duration.seconds(1)),
      );
      const { results } = yield* migrate(a, [{ ...b.entry, lastSeenAt }], one(box));
      expect(outcomes(results)).toEqual(["not_heard"]);
      expect(b.tap.connections()).toBe(0);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

/** Every column of a stored link that a read decodes, each damaged in its own way. */
const damagedColumns = [
  {
    column: "environment_id",
    id: " ",
    damage: (sql: SqlClient.SqlClient, id: string) =>
      sql`UPDATE peer_environment_links SET environment_id = ' ' WHERE environment_id = ${id}`,
  },
  {
    column: "environment_id (padded)",
    id: ` ${tower.environmentId}`,
    damage: (sql: SqlClient.SqlClient, id: string) =>
      sql`UPDATE peer_environment_links SET environment_id = ${` ${id}`} WHERE environment_id = ${id}`,
  },
  {
    column: "environment_id (blank, beside a kept key)",
    id: " ",
    damage: (sql: SqlClient.SqlClient, id: string) =>
      sql`UPDATE peer_environment_links SET environment_id = ' ' WHERE environment_id = ${id}`.pipe(
        Effect.andThen(
          sql`INSERT INTO fork_peer_link_mesh_identity (environment_id, mesh_identity_key, mesh_urls_json) VALUES (' ', 'key', '["https://tower.example.invalid"]')`,
        ),
      ),
  },
  {
    column: "environment_id (NULL)",
    id: "(no environment id)",
    damage: (sql: SqlClient.SqlClient, id: string) =>
      sql`UPDATE peer_environment_links SET environment_id = NULL WHERE environment_id = ${id}`,
  },
  {
    column: "urls_json",
    id: tower.environmentId,
    damage: (sql: SqlClient.SqlClient, id: string) =>
      sql`UPDATE peer_environment_links SET urls_json = 'not json' WHERE environment_id = ${id}`,
  },
  {
    column: "access",
    id: tower.environmentId,
    damage: (sql: SqlClient.SqlClient, id: string) =>
      sql`UPDATE peer_environment_links SET access = 'no such access' WHERE environment_id = ${id}`,
  },
  {
    column: "linked_at",
    id: tower.environmentId,
    damage: (sql: SqlClient.SqlClient, id: string) =>
      sql`UPDATE peer_environment_links SET linked_at = 'not a date' WHERE environment_id = ${id}`,
  },
  {
    column: "expires_at",
    id: tower.environmentId,
    damage: (sql: SqlClient.SqlClient, id: string) =>
      sql`UPDATE peer_environment_links SET expires_at = 'not a date', fenced = 1 WHERE environment_id = ${id}`,
  },
  {
    column: "last_reached_at",
    id: tower.environmentId,
    damage: (sql: SqlClient.SqlClient, id: string) =>
      sql`UPDATE peer_environment_links SET last_reached_at = 'not a date' WHERE environment_id = ${id}`,
  },
  {
    column: "mesh_urls_json",
    id: tower.environmentId,
    damage: (sql: SqlClient.SqlClient, id: string) =>
      sql`INSERT INTO fork_peer_link_mesh_identity (environment_id, mesh_identity_key, mesh_urls_json) VALUES (${id}, 'key', 'not json')`,
  },
] as const;

it.effect.each(damagedColumns)(
  "with --all, a stored link whose $column does not decode is its own result",
  ({ id, damage }) =>
    Effect.scoped(
      Effect.gen(function* () {
        const a = yield* linking;
        const b = yield* tunnelLinked(a, box);
        yield* tunnelLinked(a, tower);
        yield* damage(sqlOf(a), tower.environmentId);
        const { results } = yield* migrate(a, [b.entry], all);
        expect(
          Object.fromEntries(results.map((result) => [result.environmentId, result.outcome])),
        ).toEqual({ [box.environmentId]: "migrated", [id]: "unreadable" });
        // Nothing is known of its addresses, so it is not called a tunnel link.
        const unreadable = results.find((result) => result.outcome === "unreadable");
        expect(unreadable?.message).not.toContain("tunnel");
        // Both forms the command gives carry every link's result, the damaged one's included.
        expect(formatMigrations(results)).toContain(`(${id}): unreadable.`);
        const encoded = yield* encodeResult({ results });
        expect((yield* decodeResult(encoded)).results).toHaveLength(results.length);
      }),
    ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("moving one machine that is not linked is refused as unknown", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const a = yield* linking;
      yield* tunnelLinked(a, box);
      const error = yield* Effect.flip(migrate(a, [], one(tower)));
      expect(error).toMatchObject({ _tag: "PeerLinkError", reason: "unknown_link" });
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("a stored id with surrounding space names its row, and no other", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const a = yield* linking;
      const b = yield* tunnelLinked(a, box);
      const padded = EnvironmentId.make(` ${box.environmentId}`);
      yield* sqlOf(a)`
        UPDATE peer_environment_links SET environment_id = ${padded}
        WHERE environment_id = ${box.environmentId}
      `;
      const { results } = yield* migrate(a, [b.entry], {
        scope: { _tag: "one", environmentId: padded },
        dryRun: false,
      });
      expect(results.map((result) => [result.environmentId, result.outcome])).toEqual([
        [padded, "unreadable"],
      ]);
      // No name is offered that unlinking could not then find.
      expect((yield* Effect.flip(a.links.names))._tag).toBe("PeerLinkError");
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect.each([
  { name: "heard", state: "heard" },
  { name: "not heard", state: "unheard" },
  { name: "already on the mesh", state: "moved" },
] as const)("reports an expired link as expired: $name", ({ state }) =>
  Effect.scoped(
    Effect.gen(function* () {
      const a = yield* linking;
      const b = yield* tunnelLinked(a, box);
      if (state === "moved") yield* migrate(a, [b.entry], one(box));
      yield* sqlOf(a)`
        UPDATE peer_environment_links SET expires_at = linked_at
        WHERE environment_id = ${box.environmentId}
      `;
      const before = yield* urlsOf(a, box);
      const bearers = (yield* Ref.get(b.machine.bearers)).length;
      const { results } = yield* migrate(a, state === "unheard" ? [] : [b.entry], all);
      expect(outcomes(results)).toEqual(["expired"]);
      expect(results[0]?.message).toContain("new pairing code");
      expect((yield* Ref.get(b.machine.bearers)).length).toBe(bearers);
      expect(yield* urlsOf(a, box)).toEqual(before);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("a link whose token is gone from the secret store is reported as such", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const a = yield* linking;
      const b = yield* tunnelLinked(a, box);
      // The row stands but names a token the secret store does not hold.
      yield* sqlOf(a)`
        UPDATE peer_environment_links SET secret_name = 'peer-link-token-gone'
        WHERE environment_id = ${box.environmentId}
      `;
      const { results } = yield* migrate(a, [b.entry], one(box));
      expect(outcomes(results)).toEqual(["credential_lost"]);
      expect(results[0]?.message).toContain("Link it again");
      expect(yield* urlsOf(a, box)).toEqual([b.tunnelUrl]);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("asks only the link's tunnel addresses for the identity it pins", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const a = yield* linking;
      const b = yield* tunnelLinked(a, box);
      // Another machine answers as this one at a LAN address the link also keeps.
      const impostor = generateMeshIdentityKeyPair();
      const other = yield* serveMachine({
        descriptor: withIdentity(box, impostor),
        proof: impostor,
        channel: undefined,
        listenOnEveryAddress: true,
      });
      const lan = `http://${lanAddress()}:${new URL(other.url).port}`;
      // What answers at the tunnel now is another environment, so only the LAN address could prove.
      const elsewhere = generateMeshIdentityKeyPair();
      const tunnel = (yield* serveMachine({
        descriptor: withIdentity(tower, elsewhere),
        proof: elsewhere,
        channel: undefined,
      })).url;
      yield* sqlOf(a)`
        UPDATE peer_environment_links SET urls_json = ${JSON.stringify([tunnel, lan])}
        WHERE environment_id = ${box.environmentId}
      `;
      const probes = yield* Ref.get(other.probes);
      const heard = yield* entryFor(box, impostor, b.tap.url);
      const { results } = yield* migrate(a, [heard], one(box));
      expect(outcomes(results)).toEqual(["verification_failed"]);
      expect(yield* Ref.get(other.probes)).toBe(probes);
      expect(yield* urlsOf(a, box)).toEqual([tunnel, lan]);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

/** Runs `--all` with box and tower heard; `during` runs while box's thread read is answered. */
const allWithChangeDuringBox = <E>(during: (a: Linking) => Effect.Effect<unknown, E>) =>
  Effect.gen(function* () {
    const a = yield* linking;
    const b = yield* tunnelLinked(a, box);
    const t = yield* tunnelLinked(a, tower);
    yield* Ref.set(b.beforeAnswer, () => during(a).pipe(Effect.orDie, Effect.asVoid));
    const { results } = yield* migrate(a, [b.entry, t.entry], all);
    return Object.fromEntries(results.map((result) => [result.environmentId, result.outcome]));
  });

it.effect("a link made again with a token not yet stored is changed, not credential_lost", () =>
  Effect.scoped(
    allWithChangeDuringBox(
      (a) =>
        sqlOf(a)`
        UPDATE peer_environment_links
        SET linked_at = '2000-01-01T00:00:00.000Z', secret_name = 'peer-link-token-gone'
        WHERE environment_id = ${tower.environmentId}
      `,
    ).pipe(
      Effect.map((outcomes) =>
        expect(outcomes).toEqual({
          [box.environmentId]: "migrated",
          [tower.environmentId]: "changed",
        }),
      ),
    ),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("a link left with no tunnel by the time it is checked fails, without hanging", () =>
  Effect.scoped(
    allWithChangeDuringBox(
      (a) =>
        sqlOf(a)`
        UPDATE peer_environment_links SET urls_json = ${JSON.stringify(["https://tower.example.invalid"])}
        WHERE environment_id = ${tower.environmentId}
      `,
    ).pipe(
      Effect.map((outcomes) =>
        expect(outcomes).toEqual({
          [box.environmentId]: "migrated",
          [tower.environmentId]: "verification_failed",
        }),
      ),
    ),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("a failed read while telling a lost token from a change is not a failed write", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const a = yield* linking;
      const b = yield* tunnelLinked(a, box);
      yield* sqlOf(a)`
        UPDATE peer_environment_links SET secret_name = 'peer-link-token-gone'
        WHERE environment_id = ${box.environmentId}
      `;
      const entries = [b.entry];
      yield* a.channels.setRoutes(() => entries);
      // The move reads the link by itself only after finding its token missing.
      const { results } = yield* migrateToMesh({ active: true, entries }, one(box), {
        links: {
          ...a.links,
          get: () =>
            Effect.fail(new PeerLinkError({ reason: "storage", message: "The read failed." })),
        },
        channels: a.channels,
        mcp: Context.get(a.context, PeerMcpClient.PeerMcpClient),
      }).pipe(Effect.provide(a.context));
      expect(outcomes(results)).toEqual(["unreadable"]);
      expect(yield* urlsOf(a, box)).toEqual([b.tunnelUrl]);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);
