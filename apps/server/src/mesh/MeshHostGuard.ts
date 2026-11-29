import { isMeshDomainHost } from "@t3tools/shared/mesh/origin";
import * as Effect from "effect/Effect";
import * as HttpRouter from "effect/http/HttpRouter";
import * as HttpServerRequest from "effect/http/HttpServerRequest";
import * as HttpServerResponse from "effect/http/HttpServerResponse";

import { isMeshStreamRequest } from "../auth/utils.ts";

/**
 * Whether `request` names a mesh origin without having arrived on a mesh stream. The server builds a DPoP proof's expected URL from `Host`, so refusing such a `Host` here also makes a proof signed for a mesh origin valid only inside a channel.
 */
const namesMeshHostOutsideChannel = (request: HttpServerRequest.HttpServerRequest) => {
  const host = request.headers.host;
  return (
    host !== undefined &&
    isMeshDomainHost(host.replace(/:\d*$/u, "")) &&
    !isMeshStreamRequest(request.source)
  );
};

/** Refuses a mesh host outside a channel before any route, so before any authentication. */
export const layer = HttpRouter.middleware(
  (httpEffect) =>
    Effect.flatMap(HttpServerRequest.HttpServerRequest, (request) =>
      namesMeshHostOutsideChannel(request)
        ? Effect.succeed(HttpServerResponse.text("Misdirected Request", { status: 421 }))
        : httpEffect,
    ),
  { global: true },
);
