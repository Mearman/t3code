import {
  type ExecutionEnvironmentDescriptor,
  OrchestratorMcpFailure,
  OrchestratorMcpThreadListInput,
  OrchestratorMcpThreadListResult,
} from "@t3tools/contracts";
import type { MeshIdentityKeyPair } from "@t3tools/shared/mesh/identity";
import { Tool, Toolkit } from "effect/ai";
import * as Effect from "effect/Effect";

import * as McpHttpServer from "../mcp/McpHttpServer.ts";
import * as McpInvocationContext from "../mcp/McpInvocationContext.ts";
import * as McpToolAccess from "../mcp/McpToolAccess.ts";
import { certified, serveMachine, withIdentity } from "./MeshChannel.testkit.ts";
import type * as MeshChannelRoute from "./MeshChannelRoute.ts";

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

export const noThreads = {
  projectId: null,
  currentThreadId: null,
  threads: [],
  nextCursor: null,
  total: 0,
} satisfies OrchestratorMcpThreadListResult;

/**
 * A machine on its own listener that answers `t3_thread_list` with `list`, and serves the mesh
 * channel unless `channel` is false.
 */
export const serveThreadMachine = (options: {
  readonly descriptor: ExecutionEnvironmentDescriptor;
  readonly identity: MeshIdentityKeyPair;
  readonly list: (
    input: OrchestratorMcpThreadListInput,
  ) => Effect.Effect<OrchestratorMcpThreadListResult, OrchestratorMcpFailure>;
  readonly channel?: boolean;
  readonly limits?: Partial<typeof MeshChannelRoute.MeshChannelLimits.Service>;
}) =>
  serveMachine({
    ...(options.limits === undefined ? {} : { limits: options.limits }),
    descriptor: withIdentity(options.descriptor, options.identity),
    proof: options.identity,
    channel:
      options.channel === false
        ? undefined
        : certified(options.identity, options.descriptor.environmentId),
    tools: McpHttpServer.toolkitRegistration(
      threadToolkit,
      McpToolAccess.toLayer(threadToolkit, {
        t3_thread_list: McpToolAccess.reads(options.list),
      }),
    ),
  });
