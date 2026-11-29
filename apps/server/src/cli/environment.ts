import {
  AuthMcpClientAccess,
  DiscoveredEnvironment,
  EnvironmentId,
  PeerLinkError,
  peerLinkFailureKind,
  PeerLinkMigrateToMeshResult,
  type PeerLinkSummary,
  printableText,
} from "@t3tools/contracts";
import * as Console from "effect/Console";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as References from "effect/References";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import * as Stdio from "effect/Stdio";
import * as Stream from "effect/Stream";
import * as Argument from "effect/cli/Argument";
import * as CliError from "effect/cli/CliError";
import * as Command from "effect/cli/Command";
import * as Flag from "effect/cli/Flag";
import * as GlobalFlag from "effect/cli/GlobalFlag";
import { meshIdentityFingerprint } from "@t3tools/shared/mesh/identity";

import * as ServerSecretStore from "../auth/ServerSecretStore.ts";
import * as ServerConfig from "../config.ts";
import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import * as PeerLinks from "../peer/PeerLinks.ts";
import * as PeerMcpClient from "../peer/PeerMcpClient.ts";
import * as MeshChannels from "../mesh/MeshChannels.ts";
import { formatMigrations, migrateToMesh } from "../mesh/meshMigration.ts";
import { getOrCreateMeshIdentity } from "../mesh/MeshIdentity.ts";
import {
  type DiscoveredEntry,
  DISCOVERY_OFF_MESSAGE,
  discoveryActive,
  formatDiscovered,
  listedDiscovered,
  readDiscoveredFile,
  toDiscoveredEnvironment,
  trustDiscovered,
} from "../mesh/discoveredEnvironments.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as ManagedPolicy from "../policy/ManagedPolicy.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import { expandHomePath } from "../os-jank.ts";
import { authLocationFlags, type CliAuthLocationFlags, resolveCliAuthConfig } from "./config.ts";

/**
 * Links live in this environment's database and secret store, so these
 * commands work whether or not its server is running.
 */
interface DiscoveredRead {
  /** Whether discovery is on in this environment's settings and policy. */
  readonly active: boolean;
  /** This environment's own mesh fingerprint, for the user to compare on the other machine. */
  readonly ownFingerprint: Effect.Effect<string, PeerLinkError>;
  /** What its server last heard on its networks, as it saved it. */
  readonly entries: Effect.Effect<
    ReadonlyArray<DiscoveredEntry>,
    PeerLinkError,
    FileSystem.FileSystem | Path.Path
  >;
}

const runWithPeerLinks = Effect.fn("environment.runWithPeerLinks")(function* <A, E>(
  flags: CliAuthLocationFlags,
  run: (
    links: PeerLinks.PeerLinks["Service"],
    discovered: DiscoveredRead,
    channels: MeshChannels.MeshChannels["Service"],
    mcp: PeerMcpClient.PeerMcpClient["Service"],
  ) => Effect.Effect<A, E, FileSystem.FileSystem | Path.Path>,
  options?: { readonly quietLogs?: boolean },
) {
  const logLevel = yield* GlobalFlag.LogLevel;
  const config = yield* resolveCliAuthConfig(flags, logLevel, options);
  return yield* Effect.gen(function* () {
    const links = yield* PeerLinks.PeerLinks;
    const settings = yield* (yield* ServerSettings.ServerSettingsService).getSettings;
    const active = discoveryActive(settings, yield* ManagedPolicy.ManagedPolicy);
    const secrets = yield* ServerSecretStore.ServerSecretStore;
    const ownFingerprint = getOrCreateMeshIdentity(secrets).pipe(
      Effect.map((identity) => meshIdentityFingerprint(identity.publicKey)),
      Effect.mapError(
        (cause) =>
          new PeerLinkError({
            reason: "storage",
            message: "This environment's mesh identity could not be read.",
            cause,
          }),
      ),
    );
    return yield* run(
      links,
      { active, ownFingerprint, entries: readDiscoveredFile(config.stateDir) },
      yield* MeshChannels.MeshChannels,
      yield* PeerMcpClient.PeerMcpClient,
    );
  }).pipe(
    // A refused or unreachable link is an expected outcome: print its message, not a stack.
    Effect.catchIf(Schema.is(PeerLinkError), (error) =>
      // Messages may quote another machine's name, so nothing a terminal acts on is printed.
      Effect.fail(
        new CliError.UserError({ cause: error, userMessage: printableText(error.message) }),
      ),
    ),
    Effect.provide(
      PeerMcpClient.layer.pipe(
        Layer.provideMerge(PeerLinks.layer),
        Layer.provideMerge(ManagedPolicy.layer),
        Layer.provideMerge(
          Layer.mergeAll(
            ServerSecretStore.layer,
            SqlitePersistence.layerCliConfig,
            // Trust links through the encrypted channel, and later calls follow the link there.
            MeshChannels.layerHttpClient.pipe(Layer.provideMerge(MeshChannels.layer)),
          ),
        ),
        Layer.provide(ServerEnvironment.layer.pipe(Layer.provide(ServerSecretStore.layer))),
        Layer.provideMerge(
          ServerSettings.layer.pipe(
            Layer.provide(
              Layer.mergeAll(
                ServerSecretStore.layer,
                SqlitePersistence.layerCliConfig,
                ManagedPolicy.layer,
              ),
            ),
          ),
        ),
        Layer.provide(ServerConfig.layer(config)),
        Layer.provide(
          Layer.succeed(References.MinimumLogLevel, options?.quietLogs ? "Error" : config.logLevel),
        ),
      ),
    ),
  );
});

const jsonFlag = Flag.Boolean("json").pipe(
  Flag.withDescription("Emit JSON instead of human-readable output."),
  Flag.withDefault(false),
);

const encodeLinks = Schema.encodeEffect(
  Schema.fromJsonString(Schema.Array(Schema.toEncoded(Schema.Unknown))),
);

const DISCOVERED_HEADING =
  "Discovered on a network this machine is on, not trusted (no access either way):";

/** What is listed as discovered: nothing while discovery is off here. */
const currentDiscovered = Effect.fn("environment.currentDiscovered")(function* (
  links: PeerLinks.PeerLinks["Service"],
  discovered: DiscoveredRead,
) {
  if (!discovered.active) return [];
  const listed = yield* listedDiscovered(links, yield* discovered.entries, yield* DateTime.now);
  return listed.map(toDiscoveredEnvironment);
});

const formatLinks = (links: ReadonlyArray<PeerLinkSummary>) =>
  links.length === 0
    ? "No linked environments.\n"
    : `${links
        .map(
          (link) =>
            `${printableText(link.label)} (${link.environmentId})\n  ${link.status}, access ${link.access}, expires ${DateTime.formatIso(link.expiresAt)}\n  ${link.urls.join(", ")}${link.lastError === null ? "" : `\n  last error: ${printableText(link.lastError)}`}`,
        )
        .join("\n\n")}\n`;

export class EnvironmentLinkUsageError extends Schema.TaggedError<EnvironmentLinkUsageError>()(
  "EnvironmentLinkUsageError",
  { detail: Schema.String },
) {
  override get message(): string {
    return this.detail;
  }
}

export class EnvironmentLinkBatchError extends Schema.TaggedError<EnvironmentLinkBatchError>()(
  "EnvironmentLinkBatchError",
  { failed: Schema.Number, total: Schema.Number },
) {
  override get message(): string {
    return `${this.failed} of ${this.total} environments were not linked.`;
  }
}

/** Pairings a batch opens at once, so a fleet is not signed in to all at the same moment. */
const LINK_BATCH_CONCURRENCY = 4;

const FAILURE_KIND_LABELS = {
  unreachable: "unreachable",
  code_refused: "code refused",
  wrong_environment: "wrong environment answered",
  other: "failed",
} as const;

/**
 * How a result line names its entry: the address's origin, since a username,
 * password, path or query in it may be a credential and stdout is kept in logs.
 */
const linkBatchEntryName = (entry: { readonly line: number; readonly url: string }) => {
  const parsed = URL.parse(entry.url);
  return parsed !== null && (parsed.protocol === "https:" || parsed.protocol === "http:")
    ? parsed.origin
    : `line ${entry.line}`;
};

/** One `<url> <pairing-code>` per line; blank lines and `#` comments are skipped. */
const parseLinkBatch = (text: string) =>
  text.split(/\r?\n/).flatMap((raw, index) => {
    const fields = raw.trim().split(/\s+/);
    if (raw.trim().length === 0 || raw.trim().startsWith("#")) return [];
    const [url, pairingCode] = fields;
    return [
      url !== undefined && pairingCode !== undefined && fields.length === 2
        ? { line: index + 1, url, pairingCode }
        : { line: index + 1, url: url ?? "", pairingCode: null },
    ];
  });

const linkBatch = Effect.fn("environment.linkBatch")(function* (
  links: PeerLinks.PeerLinks["Service"],
  text: string,
  access: AuthMcpClientAccess,
) {
  const entries = parseLinkBatch(text);
  if (entries.length === 0) {
    return yield* new EnvironmentLinkUsageError({
      detail: "Nothing to link: expected lines of `<url> <pairing-code>`.",
    });
  }
  // Results never include a pairing code, only where it was sent.
  const outcomes = yield* Effect.forEach(
    entries,
    (entry) =>
      entry.pairingCode === null
        ? Effect.succeed({
            linked: false,
            text: `line ${entry.line}: failed: expected \`<url> <pairing-code>\``,
          })
        : links.linkUnlessLinked({ url: entry.url, pairingCode: entry.pairingCode, access }).pipe(
            Effect.map(({ link, alreadyLinked }) => ({
              linked: true,
              text: alreadyLinked
                ? `${linkBatchEntryName(entry)}: already linked as ${printableText(link.label)} (${link.environmentId}), left as it is`
                : `${linkBatchEntryName(entry)}: linked ${printableText(link.label)} (${link.environmentId}) with ${link.access} access`,
            })),
            Effect.catch((error) =>
              Effect.succeed({
                linked: false,
                text: `${linkBatchEntryName(entry)}: ${FAILURE_KIND_LABELS[peerLinkFailureKind(error)]}: ${printableText(error.message)}`,
              }),
            ),
          ),
    { concurrency: LINK_BATCH_CONCURRENCY },
  );
  const failed = outcomes.filter((outcome) => !outcome.linked).length;
  yield* Console.log(
    `${outcomes.map((outcome) => outcome.text).join("\n")}\n\n${outcomes.length - failed} of ${outcomes.length} linked.\n`,
  );
  if (failed > 0) {
    return yield* new EnvironmentLinkBatchError({ failed, total: outcomes.length });
  }
});

const readLinkBatch = Effect.fn("environment.readLinkBatch")(function* (from: string) {
  if (from === "-") {
    return yield* Stdio.Stdio.pipe(
      Effect.flatMap((stdio) => stdio.stdin.pipe(Stream.decodeText(), Stream.mkString)),
    );
  }
  const fs = yield* FileSystem.FileSystem;
  return yield* fs.readFileString(yield* expandHomePath(from));
});

const environmentLinkCommand = Command.make("link", {
  ...authLocationFlags,
  url: Argument.String("url").pipe(
    Argument.withDescription(
      "Where the other environment answers: its T3 Connect, Tailscale, LAN or loopback address.",
    ),
    Argument.optional,
  ),
  alternateUrl: Flag.String("url").pipe(
    Flag.withDescription("Another address for the same environment, tried after the first."),
    Flag.atLeast(0),
  ),
  pairingCode: Flag.String("pairing-code").pipe(
    Flag.withDescription("A pairing code from the other environment (`t3 pair` there)."),
    Flag.optional,
  ),
  from: Flag.String("from").pipe(
    Flag.withDescription(
      "Link several environments: a file with one `<url> <pairing-code>` per line, or - for stdin. Environments already linked are left as they are.",
    ),
    Flag.optional,
  ),
  access: Flag.Literals("access", AuthMcpClientAccess.literals).pipe(
    Flag.withDescription(
      "What this environment's agents may do there: read-only, or the broadest runtime mode.",
    ),
    Flag.withDefault("approval-required" as const),
  ),
}).pipe(
  Command.withDescription(
    "Link another T3 Code environment, so agents here can work there. It shows up there under Authorized clients in Settings → Sharing & access, where it can be revoked.",
  ),
  Command.withHandler((flags) =>
    Effect.gen(function* () {
      if (Option.isSome(flags.from)) {
        if (
          Option.isSome(flags.url) ||
          Option.isSome(flags.pairingCode) ||
          flags.alternateUrl.length > 0
        ) {
          return yield* new EnvironmentLinkUsageError({
            detail: "--from takes its addresses and pairing codes from the file.",
          });
        }
        const text = yield* readLinkBatch(flags.from.value);
        return yield* runWithPeerLinks(flags, (links) => linkBatch(links, text, flags.access));
      }
      if (Option.isNone(flags.url) || Option.isNone(flags.pairingCode)) {
        return yield* new EnvironmentLinkUsageError({
          detail: "Give an address and --pairing-code, or --from <file>.",
        });
      }
      const url = flags.url.value;
      const pairingCode = flags.pairingCode.value;
      return yield* runWithPeerLinks(flags, (links) =>
        Effect.gen(function* () {
          const linked = yield* links.link({
            url,
            alternateUrls: flags.alternateUrl,
            pairingCode,
            access: flags.access,
          });
          yield* Console.log(
            `Linked ${printableText(linked.label)} (${linked.environmentId}) with ${linked.access} access, until ${DateTime.formatIso(linked.expiresAt)}.\n`,
          );
        }),
      );
    }),
  ),
);

const environmentListCommand = Command.make("list", { ...authLocationFlags, json: jsonFlag }).pipe(
  Command.withDescription(
    "List linked environments and whether each answers now, then the untrusted ones heard on this machine's networks.",
  ),
  Command.withHandler((flags) =>
    runWithPeerLinks(
      flags,
      (links, discovered) =>
        Effect.gen(function* () {
          const listed = yield* links.list;
          if (flags.json) {
            // The JSON stays a list of links: scripts read it, and `discovered --json` has the
            // rest.
            return yield* Console.log(`${yield* encodeLinks(listed)}\n`);
          }
          // A damaged discovery file must not hide the links, which are what this lists first.
          const heard = yield* currentDiscovered(links, discovered).pipe(
            Effect.map((environments) =>
              environments.length === 0
                ? ""
                : `\n${DISCOVERED_HEADING}\n\n${formatDiscovered(environments)}\n`,
            ),
            Effect.catch((error) =>
              Effect.succeed(`\nDiscovered environments could not be listed: ${error.message}\n`),
            ),
          );
          yield* Console.log(`${formatLinks(listed)}${heard}`);
        }),
      { quietLogs: flags.json },
    ),
  ),
);

const encodeDiscovered = Schema.encodeEffect(
  Schema.fromJsonString(Schema.Array(DiscoveredEnvironment)),
);

const environmentDiscoveredCommand = Command.make("discovered", {
  ...authLocationFlags,
  json: jsonFlag,
}).pipe(
  Command.withDescription(
    "List environments heard on this machine's networks that are not linked. None has any access here, nor this one there, until it is trusted.",
  ),
  Command.withHandler((flags) =>
    runWithPeerLinks(
      flags,
      (links, discovered) =>
        Effect.gen(function* () {
          const heard = yield* currentDiscovered(links, discovered);
          if (flags.json) return yield* Console.log(`${yield* encodeDiscovered(heard)}\n`);
          const own = `This machine's fingerprint: ${yield* discovered.ownFingerprint}\n`;
          yield* Console.log(
            !discovered.active
              ? `${own}\n${DISCOVERY_OFF_MESSAGE}\n`
              : heard.length === 0
                ? `${own}\nNo untrusted environments heard on this machine's networks.\n`
                : `${own}\n${DISCOVERED_HEADING}\n\n${formatDiscovered(heard)}\n`,
          );
        }),
      { quietLogs: flags.json },
    ),
  ),
);

const environmentTrustCommand = Command.make("trust", {
  ...authLocationFlags,
  environmentId: Argument.String("environment-id").pipe(
    Argument.withDescription("The discovered environment's id, from `t3 environment discovered`."),
  ),
  fingerprint: Flag.String("fingerprint").pipe(
    Flag.withDescription(
      "The fingerprint you compared with the one that environment shows (`t3 environment discovered` there).",
    ),
  ),
  pairingCode: Flag.String("pairing-code").pipe(
    Flag.withDescription("A pairing code from that environment (`t3 pair` there)."),
  ),
  access: Flag.Literals("access", AuthMcpClientAccess.literals).pipe(
    Flag.withDescription(
      "What this environment's agents may do there: read-only, or the broadest runtime mode.",
    ),
    Flag.withDefault("approval-required" as const),
  ),
}).pipe(
  Command.withDescription(
    "Trust a discovered environment by linking it at the identity you approved. The pairing code and the link travel only inside the encrypted mesh channel to that identity.",
  ),
  Command.withHandler((flags) =>
    runWithPeerLinks(flags, (links, discovered, channels) =>
      Effect.gen(function* () {
        const entries = yield* discovered.entries;
        yield* channels.setRoutes(() => entries);
        const link = yield* trustDiscovered(
          { active: discovered.active, entries },
          {
            environmentId: EnvironmentId.make(flags.environmentId),
            fingerprint: flags.fingerprint,
            pairingCode: flags.pairingCode,
            access: flags.access,
          },
          { links, channels },
        );
        yield* Console.log(`Linked ${printableText(link.label)} (${link.environmentId}).`);
      }),
    ),
  ),
);

const encodeMigrations = Schema.encodeEffect(Schema.fromJsonString(PeerLinkMigrateToMeshResult));

const environmentMigrateCommand = Command.make("migrate", {
  ...authLocationFlags,
  environmentId: Argument.String("environment-id").pipe(
    Argument.withDescription("The linked environment's id, from `t3 environment list`."),
    Argument.optional,
  ),
  all: Flag.Boolean("all").pipe(
    Flag.withDescription("Move every linked environment."),
    Flag.withDefault(false),
  ),
  dryRun: Flag.Boolean("dry-run").pipe(
    Flag.withDescription(
      "Print what would move and each machine's fingerprint, sending no credential and changing nothing.",
    ),
    Flag.withDefault(false),
  ),
  fingerprint: Flag.String("fingerprint").pipe(
    Flag.withDescription(
      "The fingerprint the named environment shows (`t3 environment discovered` there); the link moves only to that identity.",
    ),
    Flag.optional,
  ),
  json: jsonFlag,
}).pipe(
  Command.withDescription(
    "Move links made over a loopback tunnel (such as an ssh port forward) onto the encrypted mesh channel. A link moves only once its machine is heard with the identity the link proves, or the one --fingerprint names, and a thread read through the channel works; its token and history are kept, and on any failure it stays as it was. Links with no loopback address are left alone, and the tunnel itself is left running.",
  ),
  Command.withHandler((flags) =>
    runWithPeerLinks(
      flags,
      (links, discovered, channels, mcp) =>
        Effect.gen(function* () {
          if (Option.isSome(flags.environmentId) === flags.all) {
            return yield* new CliError.UserError({
              cause: undefined,
              userMessage: "Name one linked environment, or pass --all.",
            });
          }
          if (flags.all && Option.isSome(flags.fingerprint)) {
            return yield* new CliError.UserError({
              cause: undefined,
              userMessage:
                "--fingerprint names one machine's identity, so it needs one environment id.",
            });
          }
          const entries = yield* discovered.entries;
          yield* channels.setRoutes(() => entries);
          const { results } = yield* migrateToMesh(
            { active: discovered.active, entries },
            {
              scope: Option.match(flags.environmentId, {
                onNone: () => ({ _tag: "all" }) as const,
                onSome: (id) =>
                  ({
                    _tag: "one",
                    environmentId: EnvironmentId.make(id),
                    ...Option.match(flags.fingerprint, {
                      onNone: () => ({}),
                      onSome: (fingerprint) => ({ fingerprint }),
                    }),
                  }) as const,
              }),
              dryRun: flags.dryRun,
            },
            { links, channels, mcp },
          );
          if (flags.json) return yield* Console.log(`${yield* encodeMigrations({ results })}\n`);
          yield* Console.log(formatMigrations(results));
        }),
      { quietLogs: flags.json },
    ),
  ),
);

const environmentUnlinkCommand = Command.make("unlink", {
  ...authLocationFlags,
  environmentId: Argument.String("environment-id").pipe(
    Argument.withDescription("The linked environment's id, from `t3 environment list`."),
  ),
}).pipe(
  Command.withDescription(
    "Forget a linked environment here, and end its session there when that environment answers.",
  ),
  Command.withHandler((flags) =>
    runWithPeerLinks(flags, (links) =>
      Effect.gen(function* () {
        const { removed, endedThere } = yield* links.unlink(
          EnvironmentId.make(flags.environmentId),
        );
        yield* Console.log(
          !removed
            ? `No linked environment ${flags.environmentId}.\n`
            : endedThere
              ? `Forgot ${flags.environmentId} and ended its session there.\n`
              : `Forgot ${flags.environmentId}. It did not answer, so revoke it in that environment's Sharing & access to end its session there.\n`,
        );
      }),
    ),
  ),
);

export const environmentCommand = Command.make("environment").pipe(
  Command.withDescription("Link other T3 Code environments, so agents here can work there."),
  Command.withSubcommands([
    environmentLinkCommand,
    environmentListCommand,
    environmentDiscoveredCommand,
    environmentTrustCommand,
    environmentMigrateCommand,
    environmentUnlinkCommand,
  ]),
);
