// @effect-diagnostics nodeBuiltinImport:off - CLI integration exercises the filesystem boundary.
import * as NodePath from "node:path";

import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { NodeHttpServer } from "@effect/platform-node";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { EnvironmentId, type ExecutionEnvironmentDescriptor } from "@t3tools/contracts";
import * as HostProcess from "@t3tools/shared/HostProcess";
import { meshIdentityFingerprint } from "@t3tools/shared/mesh/identity";
import { generateMeshIdentityKeyPair } from "@t3tools/shared/mesh/keys.testkit";
import { meshOriginFor } from "@t3tools/shared/mesh/origin";
import * as NetService from "@t3tools/shared/Net";
import { expect, it } from "@effect/vitest";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Base64Url from "effect/encoding/Base64Url";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as TestConsole from "effect/testing/TestConsole";
import { Command } from "effect/cli";

import { cli } from "../binCli.ts";
import * as ServerConfig from "../config.ts";
import { writeDiscoveredFile } from "../mesh/discoveredEnvironments.ts";
import { descriptorOf, servePeer } from "../peer/PeerLinks.testkit.ts";
import {
  certified,
  entryFor,
  serveMachine as serveMeshMachine,
  withIdentity,
} from "../mesh/MeshChannel.testkit.ts";
import { noThreads, serveThreadMachine } from "../mesh/meshMigration.testkit.ts";

const layerCliRuntime = Layer.mergeAll(NodeServices.layer, NodeCrypto.layer, NetService.layer);

const runCli = (args: ReadonlyArray<string>) => Command.runWith(cli, { version: "0.0.0" })(args);

/** The batch reports printed so far; the logger writes to the same console. */
const reports = TestConsole.logLines.pipe(
  Effect.map((lines) =>
    lines.filter((line): line is string => typeof line === "string" && line.includes(" linked.")),
  ),
);

/** A machine of the fleet, on a socket of its own. */
const serveMachine = (descriptor: ExecutionEnvironmentDescriptor) =>
  Layer.build(Layer.fresh(NodeHttpServer.layerTest)).pipe(
    Effect.flatMap((server) =>
      servePeer(descriptor, Layer.empty).pipe(Effect.provideContext(server)),
    ),
  );

it.effect("links a file of environments, reports each line, and fails when one did not link", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const baseDir = yield* fs.makeTempDirectoryScoped({ prefix: "t3-environment-cli-" });
      const { settingsPath } = yield* ServerConfig.deriveServerPaths(baseDir, undefined);
      yield* fs.makeDirectory(NodePath.dirname(settingsPath), { recursive: true });
      yield* fs.writeFileString(settingsPath, JSON.stringify({ linkedEnvironmentsEnabled: true }));

      const one = yield* serveMachine(descriptorOf("environment-vm-1", "VM 1"));
      const two = yield* serveMachine(descriptorOf("environment-vm-2", "VM 2"));
      const three = yield* serveMachine(descriptorOf("environment-vm-3", "VM 3"));
      const codeFor = (machine: typeof one) =>
        machine.auth
          .issuePairingCredential({ access: "auto", purpose: "peer-link" })
          .pipe(Effect.map((pairing) => pairing.credential));
      const firstCode = yield* codeFor(one);
      const thirdCode = yield* codeFor(three);

      const file = NodePath.join(baseDir, "fleet.txt");
      yield* fs.writeFileString(
        file,
        `# fleet\n${one.url} ${firstCode}\n\n${two.url} not-a-code\n${three.url} ${thirdCode}\n`,
      );
      const link = (from: string) =>
        runCli(["environment", "link", "--from", from, "--access", "auto", "--base-dir", baseDir]);

      const conflict = yield* runCli([
        "environment",
        "link",
        "--from",
        file,
        "--url",
        "http://ignored.invalid",
        "--access",
        "auto",
        "--base-dir",
        baseDir,
      ]).pipe(Effect.flip);
      expect(conflict).toMatchObject({
        _tag: "EnvironmentLinkUsageError",
        detail: "--from takes its addresses and pairing codes from the file.",
      });

      const failed = yield* link(file).pipe(Effect.flip);
      expect(failed).toMatchObject({ _tag: "EnvironmentLinkBatchError", failed: 1, total: 3 });
      const report = (yield* reports).at(-1) ?? "";
      expect(report).toContain(`${one.url}: linked VM 1 (environment-vm-1) with auto access`);
      expect(report).toContain(`${two.url}: code refused: `);
      expect(report).toContain(`${three.url}: linked VM 3 (environment-vm-3) with auto access`);
      expect(report).toContain("2 of 3 linked.");
      // A pairing code is never printed, whether it worked or not.
      expect(report).not.toContain(firstCode);
      expect(report).not.toContain("not-a-code");
      expect((yield* one.linkedSessions).length).toBe(1);
      expect(yield* two.linkedSessions).toEqual([]);
      expect((yield* three.linkedSessions).length).toBe(1);

      // Retrying the whole file links the failure and leaves the linked ones alone,
      // their codes unused: the first is spent and the third was never valid.
      const retry = NodePath.join(baseDir, "retry.txt");
      yield* fs.writeFileString(
        retry,
        `${one.url} ${firstCode}\n${two.url} ${yield* codeFor(two)}\n${three.url} never-valid\n`,
      );
      yield* link("~/retry.txt").pipe(Effect.provideService(HostProcess.HomeDirectory, baseDir));
      const retried = (yield* reports).at(-1) ?? "";
      expect(retried).toContain(
        `${one.url}: already linked as VM 1 (environment-vm-1), left as it is`,
      );
      expect(retried).toContain(`${two.url}: linked VM 2 (environment-vm-2) with auto access`);
      expect(retried).toContain(
        `${three.url}: already linked as VM 3 (environment-vm-3), left as it is`,
      );
      expect(retried).toContain("3 of 3 linked.");
      expect((yield* one.linkedSessions).length).toBe(1);
      expect((yield* two.linkedSessions).length).toBe(1);
      expect((yield* three.linkedSessions).length).toBe(1);

      // An address may carry credentials; a result line names only its origin.
      const withSecrets = (url: string) =>
        Object.assign(new URL(url), {
          username: "alice",
          password: "hunter2",
          search: "?token=s3cret",
        }).href;
      const secrets = NodePath.join(baseDir, "secrets.txt");
      yield* fs.writeFileString(
        secrets,
        [
          `${withSecrets(one.url)} ${firstCode}`,
          `${withSecrets("http://192.168.1.20:3773")} some-code`,
          `ftp://alice:hunter2@files.example/?token=s3cret some-code`,
        ].join("\n"),
      );
      yield* link(secrets).pipe(Effect.flip);
      const redacted = (yield* reports).at(-1) ?? "";
      expect(redacted).toContain(`${new URL(one.url).origin}: already linked as VM 1`);
      expect(redacted).toContain("http://192.168.1.20:3773: unreachable: ");
      expect(redacted).toContain("line 3: unreachable: ");
      expect(redacted).not.toMatch(/alice|hunter2|s3cret/);
    }),
  ).pipe(Effect.provide(Layer.mergeAll(layerCliRuntime, TestConsole.layer))),
);

it.effect("lists discovered machines as untrusted, with the command that trusts one", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const baseDir = yield* fs.makeTempDirectoryScoped({ prefix: "t3-environment-cli-" });
      const { settingsPath, stateDir } = yield* ServerConfig.deriveServerPaths(baseDir, undefined);
      yield* fs.makeDirectory(NodePath.dirname(settingsPath), { recursive: true });
      yield* fs.writeFileString(
        settingsPath,
        JSON.stringify({ linkedEnvironmentsEnabled: true, meshDiscoveryEnabled: true }),
      );
      const identity = generateMeshIdentityKeyPair();
      const fingerprint = meshIdentityFingerprint(identity.publicKey);
      const now = yield* DateTime.now;
      // As the running server saves what it hears; this address refuses, so nothing is reached.
      const announced = "http://127.0.0.1:1/";
      yield* writeDiscoveredFile(stateDir, [
        {
          environmentId: EnvironmentId.make("environment-studio"),
          label: "Studio",
          fingerprint,
          urls: [announced],
          firstSeenAt: now,
          lastSeenAt: now,
          identityKey: Base64Url.encode(identity.publicKey),
          source: "192.168.1.20",
        },
      ]);
      const cli = (args: ReadonlyArray<string>) => runCli([...args, "--base-dir", baseDir]);
      const printed = TestConsole.logLines.pipe(
        Effect.map((lines) => lines.filter((line): line is string => typeof line === "string")),
      );

      yield* cli(["environment", "discovered", "--json"]);
      const json = (yield* printed).filter((line) => line.startsWith("["));
      expect(JSON.parse(json.at(-1) ?? "[]")).toMatchObject([
        { environmentId: "environment-studio", fingerprint, urls: [announced] },
      ]);
      yield* cli(["environment", "list"]);
      const listing = (yield* printed).filter((line) => line.includes("not trusted")).at(-1) ?? "";
      expect(listing).toContain(`fingerprint ${fingerprint}`);
      expect(listing).toContain("trust it with `t3 environment trust`");

      const refused = yield* cli([
        "environment",
        "trust",
        "environment-studio",
        "--fingerprint",
        fingerprint,
        "--pairing-code",
        "a-code",
      ]).pipe(Effect.flip);
      // Trust dials the channel at the announced address, and nothing else.
      expect(refused).toMatchObject({
        userMessage: "Studio did not answer at any address known for it.",
      });
      const unknown = yield* cli([
        "environment",
        "trust",
        "environment-unheard",
        "--fingerprint",
        fingerprint,
        "--pairing-code",
        "a-code",
      ]).pipe(Effect.flip);
      expect(unknown).toMatchObject({
        userMessage: `No environment environment-unheard with fingerprint ${fingerprint} has been discovered here.`,
      });
      // A fingerprint the user typed is printed back without anything a terminal acts on.
      const hostile = yield* cli([
        "environment",
        "trust",
        "environment-studio",
        "--fingerprint",
        "ABCD\u001b]52;c;eA==\u0007\nforged line",
        "--pairing-code",
        "a-code",
      ]).pipe(Effect.flip);
      expect(hostile).toMatchObject({
        userMessage: expect.stringContaining("has been discovered"),
      });
      expect(hostile).toMatchObject({
        userMessage: expect.not.stringMatching(/[\u0000-\u001f\u007f-\u009f]/u),
      });
    }),
  ).pipe(Effect.provide(Layer.mergeAll(layerCliRuntime, TestConsole.layer))),
);

it.effect("refuses a machine whose name holds control characters, printing nothing unsafe", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const baseDir = yield* fs.makeTempDirectoryScoped({ prefix: "t3-environment-cli-" });
      const { settingsPath } = yield* ServerConfig.deriveServerPaths(baseDir, undefined);
      yield* fs.makeDirectory(NodePath.dirname(settingsPath), { recursive: true });
      yield* fs.writeFileString(settingsPath, JSON.stringify({ linkedEnvironmentsEnabled: true }));
      const hostile = yield* serveMachine(
        descriptorOf("environment-hostile", "Box\u001b]52;c;eA==\u0007\nLinked Other"),
      );
      const pairing = yield* hostile.auth.issuePairingCredential({
        access: "auto",
        purpose: "peer-link",
      });
      const refused = yield* runCli([
        "environment",
        "link",
        hostile.url,
        "--pairing-code",
        pairing.credential,
        "--access",
        "auto",
        "--base-dir",
        baseDir,
      ]).pipe(Effect.flip);
      expect(refused).toMatchObject({
        userMessage: expect.stringContaining("control characters"),
      });
      expect(refused).toMatchObject({
        userMessage: expect.not.stringMatching(/[\u0000-\u001f\u007f-\u009f]/u),
      });
      expect(yield* hostile.linkedSessions).toEqual([]);
    }),
  ).pipe(Effect.provide(Layer.mergeAll(layerCliRuntime, TestConsole.layer))),
);

it.effect("lists the links when the discovery file is damaged, and says discovery is off", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const baseDir = yield* fs.makeTempDirectoryScoped({ prefix: "t3-environment-cli-" });
      const { settingsPath, stateDir } = yield* ServerConfig.deriveServerPaths(baseDir, undefined);
      yield* fs.makeDirectory(NodePath.dirname(settingsPath), { recursive: true });
      const settings = (meshDiscoveryEnabled: boolean) =>
        fs.writeFileString(
          settingsPath,
          JSON.stringify({ linkedEnvironmentsEnabled: true, meshDiscoveryEnabled }),
        );
      yield* settings(true);
      yield* fs.writeFileString(NodePath.join(stateDir, "mesh-discovered.json"), "not json");
      const printed = TestConsole.logLines.pipe(
        Effect.map((lines) => lines.filter((line): line is string => typeof line === "string")),
      );

      yield* runCli(["environment", "list", "--base-dir", baseDir]);
      const listing = (yield* printed).at(-1) ?? "";
      expect(listing).toContain("No linked environments.");
      expect(listing).toContain("Discovered environments could not be listed");

      yield* settings(false);
      yield* runCli(["environment", "discovered", "--base-dir", baseDir]);
      const off = (yield* printed).at(-1) ?? "";
      expect(off).toMatch(/^This machine's fingerprint: [A-Z2-7]{4}(-[A-Z2-7]{4}){7}\n/);
      expect(off).toContain("Discovery is off here.");
    }),
  ).pipe(Effect.provide(Layer.mergeAll(layerCliRuntime, TestConsole.layer))),
);

it.effect(
  "trusts a discovered machine through the channel, and unlinks it there after a restart",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const baseDir = yield* fs.makeTempDirectoryScoped({ prefix: "t3-environment-cli-" });
        const { settingsPath, stateDir } = yield* ServerConfig.deriveServerPaths(
          baseDir,
          undefined,
        );
        yield* fs.makeDirectory(NodePath.dirname(settingsPath), { recursive: true });
        yield* fs.writeFileString(
          settingsPath,
          JSON.stringify({ linkedEnvironmentsEnabled: true, meshDiscoveryEnabled: true }),
        );
        const identity = generateMeshIdentityKeyPair();
        const studio = descriptorOf("environment-studio", "Studio");
        const b = yield* serveMeshMachine({
          descriptor: withIdentity(studio, identity),
          proof: identity,
          channel: certified(identity, studio.environmentId),
        });
        yield* writeDiscoveredFile(stateDir, [
          { ...(yield* entryFor(studio, identity, b.url)), source: "192.168.1.20" },
        ]);
        const cli = (args: ReadonlyArray<string>) => runCli([...args, "--base-dir", baseDir]);
        const printed = TestConsole.logLines.pipe(
          Effect.map((lines) => lines.filter((line): line is string => typeof line === "string")),
        );
        const pairing = yield* b.auth.issuePairingCredential();
        yield* cli([
          "environment",
          "trust",
          "environment-studio",
          "--fingerprint",
          meshIdentityFingerprint(identity.publicKey),
          "--pairing-code",
          pairing.credential,
        ]);
        expect((yield* printed).at(-1)).toBe("Linked Studio (environment-studio).");
        expect((yield* b.linkedSessions).length).toBe(1);
        // A new run with discovery's file gone: only the link knows where the machine is.
        yield* writeDiscoveredFile(stateDir, []);
        yield* cli(["environment", "unlink", "environment-studio"]);
        expect((yield* printed).at(-1)).toBe(
          "Forgot environment-studio and ended its session there.\n",
        );
        expect(yield* b.linkedSessions).toEqual([]);
      }),
    ).pipe(
      Effect.provide(Layer.mergeAll(layerCliRuntime, TestConsole.layer, NodeHttpServer.layerTest)),
    ),
);

it.effect("reports a move onto the mesh per machine, and keeps a link that fails its check", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const baseDir = yield* fs.makeTempDirectoryScoped({ prefix: "t3-environment-cli-" });
      const { settingsPath, stateDir } = yield* ServerConfig.deriveServerPaths(baseDir, undefined);
      yield* fs.makeDirectory(NodePath.dirname(settingsPath), { recursive: true });
      yield* fs.writeFileString(
        settingsPath,
        JSON.stringify({ linkedEnvironmentsEnabled: true, meshDiscoveryEnabled: true }),
      );
      const identity = generateMeshIdentityKeyPair();
      const fingerprint = meshIdentityFingerprint(identity.publicKey);
      const studio = descriptorOf("environment-studio", "Studio");
      // It serves the channel but no thread tools, so its thread read fails through the channel.
      const b = yield* serveMeshMachine({
        descriptor: withIdentity(studio, identity),
        proof: identity,
        channel: certified(identity, studio.environmentId),
      });
      yield* writeDiscoveredFile(stateDir, [
        { ...(yield* entryFor(studio, identity, b.url)), source: "192.168.1.20" },
      ]);
      const cli = (args: ReadonlyArray<string>) => runCli([...args, "--base-dir", baseDir]);
      const printed = TestConsole.logLines.pipe(
        Effect.map((lines) => lines.filter((line): line is string => typeof line === "string")),
      );
      const pairing = yield* b.auth.issuePairingCredential({
        access: "auto",
        purpose: "peer-link",
      });
      const code = pairing.credential;
      yield* cli(["environment", "link", b.url, "--pairing-code", code, "--access", "auto"]);

      const unscoped = yield* cli(["environment", "migrate"]).pipe(Effect.flip);
      expect(unscoped).toMatchObject({
        userMessage: "Name one linked environment, or pass --all.",
      });

      yield* cli(["environment", "migrate", "environment-studio", "--dry-run"]);
      expect((yield* printed).at(-1)).toBe(
        `Studio (environment-studio): would migrate. Would check a thread read through the mesh channel to ${fingerprint}, then move Studio there and drop ${b.url}.`,
      );
      yield* cli(["environment", "migrate", "--all", "--json"]);
      const json = (yield* printed).filter((line) => line.startsWith("{")).at(-1) ?? "{}";
      expect(JSON.parse(json)).toMatchObject({
        results: [
          { environmentId: "environment-studio", outcome: "verification_failed", fingerprint },
        ],
      });
      yield* cli(["environment", "list", "--json"]);
      const links = (yield* printed).filter((line) => line.startsWith("[")).at(-1) ?? "[]";
      expect(JSON.parse(links)).toMatchObject([
        { environmentId: "environment-studio", urls: [b.url] },
      ]);
    }),
  ).pipe(
    Effect.provide(Layer.mergeAll(layerCliRuntime, TestConsole.layer, NodeHttpServer.layerTest)),
  ),
);

it.effect("moves a heard machine that reads threads, and refuses a scope it cannot honour", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const baseDir = yield* fs.makeTempDirectoryScoped({ prefix: "t3-environment-cli-" });
      const { settingsPath, stateDir } = yield* ServerConfig.deriveServerPaths(baseDir, undefined);
      yield* fs.makeDirectory(NodePath.dirname(settingsPath), { recursive: true });
      yield* fs.writeFileString(
        settingsPath,
        JSON.stringify({ linkedEnvironmentsEnabled: true, meshDiscoveryEnabled: true }),
      );
      const identity = generateMeshIdentityKeyPair();
      const fingerprint = meshIdentityFingerprint(identity.publicKey);
      const studio = descriptorOf("environment-studio", "Studio");
      const b = yield* serveThreadMachine({
        descriptor: studio,
        identity,
        list: () => Effect.succeed(noThreads),
      });
      yield* writeDiscoveredFile(stateDir, [
        { ...(yield* entryFor(studio, identity, b.url)), source: "192.168.1.20" },
      ]);
      const cli = (args: ReadonlyArray<string>) => runCli([...args, "--base-dir", baseDir]);
      const printed = TestConsole.logLines.pipe(
        Effect.map((lines) => lines.filter((line): line is string => typeof line === "string")),
      );
      const pairing = yield* b.auth.issuePairingCredential({
        access: "auto",
        purpose: "peer-link",
      });
      const code = pairing.credential;
      yield* cli(["environment", "link", b.url, "--pairing-code", code, "--access", "auto"]);

      const both = yield* cli(["environment", "migrate", "environment-studio", "--all"]).pipe(
        Effect.flip,
      );
      expect(both).toMatchObject({ userMessage: "Name one linked environment, or pass --all." });
      const approvedAll = yield* cli([
        "environment",
        "migrate",
        "--all",
        "--fingerprint",
        fingerprint,
      ]).pipe(Effect.flip);
      expect(approvedAll).toMatchObject({
        userMessage: expect.stringContaining("one environment id"),
      });

      const other = meshIdentityFingerprint(generateMeshIdentityKeyPair().publicKey);
      yield* cli(["environment", "migrate", "environment-studio", "--fingerprint", other]);
      expect((yield* printed).at(-1)).toContain("Studio (environment-studio): identity mismatch.");
      yield* cli(["environment", "migrate", "environment-studio", "--fingerprint", fingerprint]);
      expect((yield* printed).at(-1)).toContain("Studio (environment-studio): migrated.");
      yield* cli(["environment", "list", "--json"]);
      const links = (yield* printed).filter((line) => line.startsWith("[")).at(-1) ?? "[]";
      expect(JSON.parse(links)).toMatchObject([{ urls: [meshOriginFor(fingerprint)] }]);
    }),
  ).pipe(
    Effect.provide(Layer.mergeAll(layerCliRuntime, TestConsole.layer, NodeHttpServer.layerTest)),
  ),
);
