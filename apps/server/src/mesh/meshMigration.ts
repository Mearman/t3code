import {
  OrchestratorMcpThreadListResult,
  type PeerLink,
  PeerLinkError,
  type PeerLinkMeshMigration,
  type PeerLinkMigrateToMeshInput,
  printableText,
} from "@t3tools/contracts";
import { decodeMeshIdentityKey, meshIdentityFingerprint } from "@t3tools/shared/mesh/identity";
import { meshOriginFor } from "@t3tools/shared/mesh/origin";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Result from "effect/Result";

import * as PeerLinks from "../peer/PeerLinks.ts";
import type * as PeerMcpClient from "../peer/PeerMcpClient.ts";
import {
  type DiscoveredEntry,
  DISCOVERY_OFF_MESSAGE,
  heardWith,
  presentAt,
} from "./discoveredEnvironments.ts";
import type * as MeshChannels from "./MeshChannels.ts";

const STAYS = "Its tunnel link stays as it was.";

/** How long the machine has to answer the thread read; a stalled peer must not hold `--all`. */
export const MESH_MIGRATION_CHECK_TIMEOUT = Duration.seconds(30);

/** A thread-level read through the link, bounded to one row so the check costs one small reply. */
const threadCheck = {
  tool: "t3_thread_list",
  arguments: { allProjects: true, limit: 1 },
  limits: { runtimeMode: "approval-required", interactionMode: "plan" },
  success: OrchestratorMcpThreadListResult,
} as const;

interface MigrationServices {
  readonly links: PeerLinks.PeerLinks["Service"];
  readonly channels: Pick<MeshChannels.MeshChannels["Service"], "open">;
  readonly mcp: Pick<PeerMcpClient.PeerMcpClient["Service"], "callAt">;
}

/**
 * Moves links made over a tunnel onto the mesh channel. A link moves only when its machine is heard
 * with the identity the link proves, and a real thread read with the link's own token has succeeded
 * through the channel; only then are its tunnel addresses dropped, in one write.
 */
export const migrateToMesh = Effect.fn("MeshDiscovery.migrate")(function* (
  discovery: { readonly active: boolean; readonly entries: ReadonlyArray<DiscoveredEntry> },
  input: PeerLinkMigrateToMeshInput,
  mesh: MigrationServices,
) {
  if (!discovery.active) {
    return yield* new PeerLinkError({ reason: "disabled", message: DISCOVERY_OFF_MESSAGE });
  }
  const entries = presentAt(discovery.entries, yield* DateTime.now);
  if (input.scope._tag === "one") {
    const environmentId = input.scope.environmentId;
    const link = yield* mesh.links.get(environmentId);
    if (Option.isNone(link)) {
      return yield* new PeerLinkError({
        reason: "unknown_link",
        message: `This environment is not linked to ${environmentId}.`,
      });
    }
    return { results: [yield* settled(link.value, migrateOne(link.value, entries, input, mesh))] };
  }
  // One machine's failure is its own outcome: the rest are still moved and every one is reported.
  const results = yield* Effect.forEach(yield* mesh.links.names, (name) =>
    settled(
      name,
      mesh.links.get(name.environmentId).pipe(
        Effect.flatMap(
          Option.match({
            onNone: () =>
              Effect.fail(
                new PeerLinkError({
                  reason: "unknown_link",
                  message: `${printableText(name.label)} was unlinked while links were being moved.`,
                }),
              ),
            onSome: (link) => migrateOne(link, entries, input, mesh),
          }),
        ),
      ),
    ),
  );
  return { results };
});

/** A failure after the checks: the link was not moved, and the reason is reported for it. */
const settled = <E extends PeerLinkError>(
  link: Pick<PeerLink, "environmentId" | "label">,
  migration: Effect.Effect<PeerLinkMeshMigration, E>,
) =>
  migration.pipe(
    Effect.catch((error) =>
      Effect.succeed<PeerLinkMeshMigration>({
        environmentId: link.environmentId,
        label: link.label,
        outcome: error.reason === "storage" ? "write_failed" : "changed",
        message: `${printableText(error.message)} ${STAYS}`,
        droppedUrls: [],
      }),
    ),
  );

const fingerprintOf = (identityKey: string) => {
  const key = decodeMeshIdentityKey(identityKey);
  return key === undefined ? undefined : meshIdentityFingerprint(key);
};

const migrateOne = Effect.fn("MeshDiscovery.migrateOne")(function* (
  link: PeerLink,
  entries: ReadonlyArray<DiscoveredEntry>,
  input: Pick<PeerLinkMigrateToMeshInput, "dryRun">,
  mesh: MigrationServices,
) {
  const name = printableText(link.label);
  const report = (
    outcome: PeerLinkMeshMigration["outcome"],
    message: string,
    extra: Partial<Pick<PeerLinkMeshMigration, "fingerprint" | "droppedUrls">> = {},
  ): PeerLinkMeshMigration => ({
    environmentId: link.environmentId,
    label: link.label,
    outcome,
    // Messages quote what the machine said: nothing a terminal acts on is kept.
    message: printableText(message),
    droppedUrls: [],
    ...extra,
  });

  if (link.meshIdentityKey !== undefined) {
    const route = meshRouteOf(link, link.meshIdentityKey);
    if (route.dropped.length === 0 && link.urls.some((url) => url === route.meshOrigin)) {
      return report("already_on_mesh", `${name} is already linked through the mesh channel.`, {
        ...route.fingerprint,
      });
    }
  }
  const heard = entries.filter((entry) => entry.environmentId === link.environmentId);
  if (heard.length === 0) {
    return report("not_heard", `${name} is not heard on this machine's networks. ${STAYS}`);
  }
  const proven = yield* mesh.links.linkIdentity(link.environmentId).pipe(Effect.result);
  if (Result.isFailure(proven)) {
    return report("verification_failed", `${proven.failure.message} ${STAYS}`);
  }
  const identityKey = proven.success;
  const fingerprint = fingerprintOf(identityKey);
  if (
    fingerprint === undefined ||
    heardWith(heard, link.environmentId, fingerprint) === undefined
  ) {
    const announced = heard.map((entry) => printableText(entry.fingerprint)).join(", ");
    return report(
      "identity_mismatch",
      `${name} is heard with the identity ${announced}, not the ${fingerprint ?? "unreadable"} its link proves, so nothing was sent. ${STAYS}`,
    );
  }
  const route = meshRouteOf(link, identityKey);
  const planned = { fingerprint, droppedUrls: route.dropped };
  const dropping = route.dropped.length === 0 ? "" : ` and drop ${route.dropped.join(", ")}`;
  if (input.dryRun) {
    return report(
      "would_migrate",
      `Would check a thread read through the mesh channel to ${fingerprint}, then move ${name} there${dropping}.`,
      planned,
    );
  }
  // The tunnel still carries the link while the mesh route is checked end to end.
  const stalled = new PeerLinkError({
    reason: "unreachable",
    message: `${name} did not answer a thread read through the mesh channel in time.`,
  });
  // A channel may end at its lifetime under a request: the check is tried once more on a new one.
  const verified = yield* Effect.gen(function* () {
    yield* mesh.channels.open(fingerprint, name);
    const resolved = yield* mesh.links.resolveAtMesh(link.environmentId, identityKey);
    yield* mesh.mcp.callAt(resolved, threadCheck).pipe(
      Effect.timeoutOrElse({
        duration: MESH_MIGRATION_CHECK_TIMEOUT,
        orElse: () => Effect.fail(stalled),
      }),
    );
    return resolved;
  }).pipe(
    Effect.retry({ times: 1, while: (error) => error._tag === "PeerCallDropped" }),
    Effect.result,
  );
  if (Result.isFailure(verified)) {
    return report("verification_failed", `${verified.failure.message} ${STAYS}`, planned);
  }
  // What is written is the link as read for the check, so report what that drops.
  const moved = meshRouteOf(verified.success.link, identityKey).dropped;
  yield* mesh.links.adoptMeshRoute(verified.success);
  return report(
    "migrated",
    `Moved ${name} to the mesh channel at ${fingerprint}, keeping its credentials${moved.length === 0 ? "" : `, and dropped ${moved.join(", ")}`}. Its ssh tunnel is left running for whatever started it to stop.`,
    { fingerprint, droppedUrls: moved },
  );
});

const meshRouteOf = (link: PeerLink, identityKey: string) => {
  const route = PeerLinks.meshRouteUrls(link.urls, identityKey);
  const fingerprint = fingerprintOf(identityKey);
  return {
    ...route,
    meshOrigin: fingerprint === undefined ? undefined : meshOriginFor(fingerprint),
    fingerprint: fingerprint === undefined ? {} : { fingerprint },
  };
};

/** The results as `t3 environment migrate` prints them, one line per linked machine. */
export const formatMigrations = (results: ReadonlyArray<PeerLinkMeshMigration>) =>
  results.length === 0
    ? "No linked environments."
    : results
        .map(
          (result) =>
            `${printableText(result.label)} (${printableText(result.environmentId)}): ${result.outcome.replaceAll("_", " ")}. ${printableText(result.message)}`,
        )
        .join("\n");
