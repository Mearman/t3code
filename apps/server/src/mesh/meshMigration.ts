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
  const targets: ReadonlyArray<PeerLink> =
    input.scope._tag === "one"
      ? [yield* linked(mesh.links, input.scope.environmentId)]
      : yield* Effect.forEach(yield* mesh.links.names, (name) =>
          linked(mesh.links, name.environmentId),
        );
  const results = yield* Effect.forEach(targets, (link) =>
    migrateOne(link, entries, input.dryRun, mesh),
  );
  return { results };
});

const linked = (links: PeerLinks.PeerLinks["Service"], environmentId: PeerLink["environmentId"]) =>
  links.get(environmentId).pipe(
    Effect.flatMap(
      Option.match({
        onSome: Effect.succeed,
        onNone: () =>
          Effect.fail(
            new PeerLinkError({
              reason: "unknown_link",
              message: `This environment is not linked to ${environmentId}.`,
            }),
          ),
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
  dryRun: boolean,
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
    message,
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
  if (dryRun) {
    return report(
      "would_migrate",
      `Would check a thread read through the mesh channel to ${fingerprint}, then move ${name} there${dropping}.`,
      planned,
    );
  }
  // The tunnel still carries the link while the mesh route is checked end to end.
  const verified = yield* Effect.gen(function* () {
    yield* mesh.channels.open(fingerprint, name);
    const resolved = yield* mesh.links.resolveAtMesh(link.environmentId);
    yield* mesh.mcp.callAt(resolved, threadCheck);
    return resolved;
  }).pipe(Effect.result);
  if (Result.isFailure(verified)) {
    return report(
      "verification_failed",
      `${printableText(verified.failure.message)} ${STAYS}`,
      planned,
    );
  }
  yield* mesh.links.adoptMeshRoute(verified.success);
  return report(
    "migrated",
    `Moved ${name} to the mesh channel at ${fingerprint}, keeping its credentials${route.dropped.length === 0 ? "" : `, and dropped ${route.dropped.join(", ")}`}. Its ssh tunnel is left running for whatever started it to stop.`,
    planned,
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
            `${printableText(result.label)} (${printableText(result.environmentId)}): ${result.outcome.replaceAll("_", " ")}. ${result.message}`,
        )
        .join("\n");
