import {
  OrchestratorMcpThreadListResult,
  type PeerLink,
  PeerLinkError,
  type PeerLinkMeshMigration,
  type PeerLinkMigrateToMeshInput,
  printableText,
} from "@t3tools/contracts";
import { meshIdentityFingerprintMatches } from "@t3tools/shared/mesh/identity";
import * as Cause from "effect/Cause";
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
export const MESH_MIGRATION_THREAD_CHECK = {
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
 * Moves links made over a loopback tunnel onto the mesh channel. A link moves only when its machine is heard with the identity the link proves (or the one the user approved), and a real thread read with the link's own token has succeeded through the channel; only then are its tunnel addresses dropped, in one write. Each link's failure, expected or not, is that link's own result.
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
  const { scope } = input;
  // Every stored link is read on its own, expired and unreadable ones included, so each one asked for gets a result.
  const stored = yield* mesh.links.stored;
  const asked =
    scope._tag === "all"
      ? stored
      : stored.filter(
          (row) =>
            (row._tag === "readable" ? row.link.environmentId : row.environmentId) ===
            scope.environmentId,
        );
  if (scope._tag === "one" && asked.length === 0) {
    return yield* new PeerLinkError({
      reason: "unknown_link",
      message: `This environment is not linked to ${scope.environmentId}.`,
    });
  }
  const approved = {
    dryRun: input.dryRun,
    fingerprint: scope._tag === "one" ? scope.fingerprint : undefined,
  };
  const results = yield* Effect.forEach(asked, (row) =>
    row._tag === "unreadable"
      ? Effect.succeed<PeerLinkMeshMigration>({
          environmentId: row.environmentId,
          label: row.label,
          outcome: "unreadable",
          message: printableText(
            `${row.label} has a stored link that cannot be read, so it was left as it is.`,
          ),
          droppedUrls: [],
        })
      : settled(row.link, migrateOne(row.link, entries, approved, mesh)),
  );
  return { results };
});

/** Ends any failure of one link, a defect included, as that link's result; an interrupt stops. */
const settled = <E extends PeerLinkError>(
  link: Pick<PeerLink, "environmentId" | "label">,
  migration: Effect.Effect<PeerLinkMeshMigration, E>,
) =>
  migration.pipe(
    Effect.catchCause((cause) => {
      if (Cause.hasInterruptsOnly(cause)) return Effect.failCause(cause);
      const typed = Cause.findErrorOption(cause);
      const result = (outcome: PeerLinkMeshMigration["outcome"], message: string) =>
        Effect.succeed<PeerLinkMeshMigration>({
          environmentId: link.environmentId,
          label: link.label,
          outcome,
          message: printableText(message),
          droppedUrls: [],
        });
      if (Option.isSome(typed)) {
        const error = typed.value;
        // The write is one transaction, so a failed one changed nothing.
        return error.reason === "storage"
          ? result("write_failed", `${error.message} ${STAYS}`)
          : result("changed", error.message);
      }
      return Effect.logError("Moving a link onto the mesh failed", cause).pipe(
        Effect.andThen(
          result(
            "failed",
            `Moving ${link.label} failed unexpectedly; the server log has details. \`t3 environment list\` shows its link as it now is.`,
          ),
        ),
      );
    }),
  );

const migrateOne = Effect.fn("MeshDiscovery.migrateOne")(function* (
  link: PeerLink,
  entries: ReadonlyArray<DiscoveredEntry>,
  input: { readonly dryRun: boolean; readonly fingerprint?: string | undefined },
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

  // An expired link needs a new pairing code whatever else holds, so that is reported first.
  if (DateTime.isLessThanOrEqualTo(link.expiresAt, yield* DateTime.now)) {
    return report(
      "expired",
      `The link to ${name} expired. Link it again with a new pairing code from ${name}.`,
    );
  }
  const addresses = PeerLinks.linkAddresses(link.urls);
  if (addresses === undefined) {
    return report("unreadable", `${name} has a stored address that cannot be read. ${STAYS}`);
  }
  const stored = link.meshIdentityKey;
  const storedIdentity = stored === undefined ? undefined : PeerLinks.meshIdentityOf(stored);
  if (stored !== undefined && storedIdentity === undefined) {
    return report(
      "unreadable",
      `${name} has a stored mesh identity key that cannot be read. ${STAYS}`,
    );
  }
  if (
    storedIdentity !== undefined &&
    addresses.tunnels.length === 0 &&
    addresses.others.includes(storedIdentity.origin)
  ) {
    return report("already_on_mesh", `${name} is already linked through the mesh channel.`, {
      fingerprint: storedIdentity.fingerprint,
    });
  }
  if (addresses.tunnels.length === 0) {
    return report(
      "not_a_tunnel_link",
      `${name} is linked at ${link.urls.join(", ")}, with no loopback tunnel to move, so it was left as it is.`,
    );
  }
  const heard = entries.filter((entry) => entry.environmentId === link.environmentId);
  if (heard.length === 0) {
    return report("not_heard", `${name} is not heard on this machine's networks. ${STAYS}`);
  }
  const proven = yield* mesh.links.linkIdentity(link.environmentId).pipe(Effect.result);
  if (Result.isFailure(proven)) {
    if (proven.failure.reason !== "unknown_link") {
      return report("verification_failed", `${proven.failure.message} ${STAYS}`);
    }
    // The same link still stored means its token is gone, not that the link changed.
    const reread = yield* mesh.links.get(link.environmentId).pipe(Effect.result);
    if (Result.isFailure(reread)) {
      return report("unreadable", `${reread.failure.message} ${STAYS}`);
    }
    const now = reread.success;
    const same = Option.isSome(now) && DateTime.Equivalence(now.value.linkedAt, link.linkedAt);
    return same
      ? report("credential_lost", `${proven.failure.message} ${STAYS}`)
      : report("changed", proven.failure.message);
  }
  const identity = PeerLinks.meshIdentityOf(proven.success);
  if (identity === undefined) {
    return report("unreadable", `${name} has a mesh identity key that cannot be read. ${STAYS}`);
  }
  const { fingerprint } = identity;
  if (
    input.fingerprint !== undefined &&
    !meshIdentityFingerprintMatches(identity.key, input.fingerprint)
  ) {
    return report(
      "identity_mismatch",
      `${name} proves the identity ${fingerprint}, not the ${input.fingerprint} you approved, so nothing was sent. ${STAYS}`,
    );
  }
  if (heardWith(heard, link.environmentId, fingerprint) === undefined) {
    const announced = heard.map((entry) => printableText(entry.fingerprint)).join(", ");
    return report(
      "identity_mismatch",
      `${name} is heard with the identity ${announced}, not the ${fingerprint} its link proves, so nothing was sent. ${STAYS}`,
    );
  }
  const planned = { fingerprint, droppedUrls: addresses.tunnels };
  if (input.dryRun) {
    return report(
      "would_migrate",
      `Would check a thread read through the mesh channel to ${fingerprint}, then move ${name} there and drop ${addresses.tunnels.join(", ")}.`,
      planned,
    );
  }
  // The tunnel still carries the link while the mesh route is checked end to end.
  const stalled = new PeerLinkError({
    reason: "unreachable",
    message: `${name} did not answer a thread read through the mesh channel in time.`,
  });
  // The channels replace one that drains; a connection cut under the read is tried once more.
  const verified = yield* Effect.gen(function* () {
    yield* mesh.channels.open(fingerprint, name);
    const resolved = yield* mesh.links.resolveAtMesh(link.environmentId, identity);
    yield* mesh.mcp.callAt(resolved, MESH_MIGRATION_THREAD_CHECK).pipe(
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
  const moved = PeerLinks.linkAddresses(verified.success.link.urls)?.tunnels ?? [];
  yield* mesh.links.adoptMeshRoute(verified.success);
  return report(
    "migrated",
    `Moved ${name} to the mesh channel at ${fingerprint}, keeping its credentials, and dropped ${moved.join(", ")}. The tunnel itself is left running for whatever started it to stop.`,
    { fingerprint, droppedUrls: moved },
  );
});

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
