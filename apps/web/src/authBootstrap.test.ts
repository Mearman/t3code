import {
  EnvironmentAuthInvalidError,
  type AuthBrowserSessionResult,
  type AuthCreatePairingCredentialInput,
  type AuthSessionState,
  type DesktopBridge,
  type DesktopEnvironmentBootstrap,
  DESKTOP_PRIMARY_ADDRESS_SAFETY_CAP_MS,
} from "@t3tools/contracts";
import { createBrowserHistory } from "@tanstack/react-router";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import { HttpClientError, HttpClientRequest } from "effect/http";
import { afterEach, beforeEach, describe, expect, it, vi } from "vite-plus/test";

import { installEnvironmentHttpTest } from "../test/environmentHttpTest";
import { __setPrimaryHttpRunnerForTests, makePrimaryHttpRunner } from "./lib/runtime";

type TestWindow = {
  location: URL;
  history: {
    state: unknown;
    replaceState: (_data: unknown, _unused: string, url?: string) => void;
  };
  desktopBridge?: Partial<DesktopBridge>;
};

const LOOPBACK_AUTH = {
  policy: "loopback-browser",
  bootstrapMethods: ["one-time-token"],
  sessionMethods: ["browser-session-cookie"],
  sessionCookieName: "t3_session",
} as const;

const DESKTOP_AUTH = {
  policy: "desktop-managed-local",
  bootstrapMethods: ["desktop-bootstrap"],
  sessionMethods: ["browser-session-cookie"],
  sessionCookieName: "t3_session",
} as const;

const SESSION_EXPIRES_AT = DateTime.makeUnsafe("2026-04-05T00:00:00.000Z");
const unauthenticatedSession = (auth: AuthSessionState["auth"]): AuthSessionState => ({
  authenticated: false,
  auth,
});

const authenticatedSession = (auth: AuthSessionState["auth"]): AuthSessionState => ({
  authenticated: true,
  auth,
  sessionMethod: "browser-session-cookie",
  expiresAt: SESSION_EXPIRES_AT,
});

const browserSession = (scopes: AuthBrowserSessionResult["scopes"]): AuthBrowserSessionResult => ({
  authenticated: true,
  scopes,
  sessionMethod: "browser-session-cookie",
  expiresAt: SESSION_EXPIRES_AT,
});

function installTestBrowser(url: string) {
  const testWindow: TestWindow = {
    location: new URL(url),
    history: {
      state: null,
      replaceState: (data, _unused, nextUrl) => {
        testWindow.history.state = data;
        if (nextUrl !== undefined) {
          testWindow.location = new URL(nextUrl, testWindow.location.href);
        }
      },
    },
  };

  vi.stubGlobal("window", testWindow);
  vi.stubGlobal("document", { title: "T3 Code" });

  return testWindow;
}

// Electron gives its registered app scheme a real origin; Node's URL reports "null" for it.
function installDesktopSchemeBrowser() {
  const testWindow = installTestBrowser("t3code://app/");
  Object.defineProperty(testWindow.location, "origin", { value: "t3code://app" });
  return testWindow;
}

function sequence<A>(...values: ReadonlyArray<A>) {
  let index = 0;
  return () => values[Math.min(index++, values.length - 1)]!;
}

function createSignal() {
  let resolve = () => {};
  const promise = new Promise<void>((resolvePromise) => {
    resolve = resolvePromise;
  });
  return { promise, resolve };
}

let disposeHttpTest: (() => Promise<void>) | undefined;

async function installAuthApi(input: {
  readonly session?: () => AuthSessionState;
  readonly browserSession?: (
    credential: string,
  ) => Effect.Effect<AuthBrowserSessionResult, EnvironmentAuthInvalidError>;
  readonly pairingCredential?: (payload: AuthCreatePairingCredentialInput) => Effect.Effect<{
    readonly id: string;
    readonly credential: string;
    readonly label?: string;
    readonly expiresAt: DateTime.Utc;
  }>;
}) {
  const testApi = await installEnvironmentHttpTest({
    ...(input.session ? { session: () => Effect.succeed(input.session!()) } : {}),
    ...(input.browserSession
      ? { browserSession: (payload) => input.browserSession!(payload.credential) }
      : {}),
    ...(input.pairingCredential
      ? { pairingCredential: (payload) => input.pairingCredential!(payload) }
      : {}),
  });
  disposeHttpTest = testApi.dispose;
  return testApi;
}

// The live runner and client layer, with the test API as the client the layer builds.
async function installLivePrimaryRunner() {
  const testApi = await installAuthApi({ session: () => authenticatedSession(DESKTOP_AUTH) });
  const { layerWith } = await import("./environments/primary/httpClient");
  const builtForUrls: string[] = [];
  __setPrimaryHttpRunnerForTests(
    makePrimaryHttpRunner(
      layerWith((baseUrl) => {
        builtForUrls.push(baseUrl);
        return Effect.succeed(testApi.client);
      }),
    ),
  );
  return builtForUrls;
}

const PENDING_ATTACHED_PRIMARY: DesktopEnvironmentBootstrap = {
  id: "primary",
  label: "Local",
  httpBaseUrl: null,
  wsBaseUrl: null,
  attached: true,
};
const READY_ATTACHED_PRIMARY: DesktopEnvironmentBootstrap = {
  ...PENDING_ATTACHED_PRIMARY,
  httpBaseUrl: "http://127.0.0.1:3773/",
  wsBaseUrl: "ws://127.0.0.1:3773/",
};

// A desktop bridge whose bootstraps and startup state the test changes as main would.
function installDesktopBridge(
  testWindow: TestWindow,
  initial: readonly DesktopEnvironmentBootstrap[],
  enabled = true,
) {
  const state = { bootstraps: initial, failing: false, unavailableShown: [] as boolean[] };
  testWindow.desktopBridge = {
    getLocalEnvironmentEnabled: () => enabled,
    getLocalEnvironmentBootstraps: () => state.bootstraps,
    getPrimaryStartupFailing: () => state.failing,
    setPrimaryUnavailableShown: async (shown) => void state.unavailableShown.push(shown),
  };
  return state;
}

function trackSettlement(promise: Promise<unknown>) {
  let state: "pending" | "resolved" | "rejected" = "pending";
  void promise.then(
    () => (state = "resolved"),
    () => (state = "rejected"),
  );
  return () => state;
}

describe("resolveInitialServerAuthGateState", () => {
  beforeEach(() => {
    vi.restoreAllMocks();
    vi.useRealTimers();
    installTestBrowser("http://localhost/");
  });

  afterEach(async () => {
    await disposeHttpTest?.();
    disposeHttpTest = undefined;
    const { __resetServerAuthBootstrapForTests } = await import("./environments/primary");
    __resetServerAuthBootstrapForTests();
    __setPrimaryHttpRunnerForTests();
    vi.unstubAllEnvs();
    vi.useRealTimers();
    vi.restoreAllMocks();
  });

  it("reuses an in-flight silent bootstrap attempt", async () => {
    const nextSession = sequence(
      unauthenticatedSession(DESKTOP_AUTH),
      authenticatedSession(DESKTOP_AUTH),
    );
    const testApi = await installAuthApi({
      session: nextSession,
      browserSession: () => Effect.succeed(browserSession(["orchestration:read", "access:write"])),
    });

    const testWindow = installTestBrowser("http://localhost/");
    testWindow.desktopBridge = {
      getLocalEnvironmentEnabled: () => true,
      getPrimaryStartupFailing: () => false,
      setPrimaryUnavailableShown: async () => {},
      getLocalEnvironmentBootstraps: () => [
        {
          id: "primary",
          label: "Windows",
          httpBaseUrl: "http://localhost:3773",
          wsBaseUrl: "ws://localhost:3773",
          bootstrapToken: "desktop-bootstrap-token",
        },
      ],
    };

    const { resolveInitialServerAuthGateState } = await import("./environments/primary");

    await Promise.all([resolveInitialServerAuthGateState(), resolveInitialServerAuthGateState()]);

    expect(testApi.calls.session).toBe(2);
    expect(testApi.calls.browserSession).toEqual([{ credential: "desktop-bootstrap-token" }]);
  });

  it("retries the desktop bootstrap while the backend is still unreachable", async () => {
    const nextSession = sequence(
      unauthenticatedSession(DESKTOP_AUTH),
      authenticatedSession(DESKTOP_AUTH),
    );
    const testApi = await installAuthApi({
      session: nextSession,
      browserSession: () => Effect.succeed(browserSession(["orchestration:read", "access:write"])),
    });
    // What FetchHttpClient yields when nothing listens on the backend port.
    const connectionRefused = new HttpClientError.HttpClientError({
      reason: new HttpClientError.TransportError({
        request: HttpClientRequest.get("http://localhost:3773/api/auth/session"),
        cause: new TypeError("Failed to fetch"),
      }),
    });
    let unreachableAttempts = 1;
    __setPrimaryHttpRunnerForTests((effect) => {
      if (unreachableAttempts > 0) {
        unreachableAttempts -= 1;
        return Promise.reject(connectionRefused);
      }
      return testApi.run(effect);
    });

    const testWindow = installTestBrowser("http://localhost/");
    testWindow.desktopBridge = {
      getLocalEnvironmentEnabled: () => true,
      getPrimaryStartupFailing: () => false,
      setPrimaryUnavailableShown: async () => {},
      getLocalEnvironmentBootstraps: () => [
        {
          id: "primary",
          label: "Local",
          httpBaseUrl: "http://localhost:3773",
          wsBaseUrl: "ws://localhost:3773",
          bootstrapToken: "desktop-bootstrap-token",
        },
      ],
    };

    const { resolveInitialServerAuthGateState } = await import("./environments/primary");

    vi.useFakeTimers({ toFake: ["setTimeout", "Date"] });
    await Promise.all([
      expect(resolveInitialServerAuthGateState()).resolves.toEqual({ status: "authenticated" }),
      vi.advanceTimersByTimeAsync(1_000),
    ]);
    expect(testApi.calls.browserSession).toEqual([{ credential: "desktop-bootstrap-token" }]);
  });

  it("waits for a desktop window's primary address instead of using its custom-scheme origin", async () => {
    const builtForUrls = await installLivePrimaryRunner();
    const { resolveInitialServerAuthGateState } = await import("./environments/primary");
    const main = installDesktopBridge(installDesktopSchemeBrowser(), [PENDING_ATTACHED_PRIMARY]);

    vi.useFakeTimers({ toFake: ["setTimeout", "Date"] });
    const gateState = resolveInitialServerAuthGateState();
    await vi.advanceTimersByTimeAsync(5_000);
    main.bootstraps = [READY_ATTACHED_PRIMARY];
    await Promise.all([
      expect(gateState).resolves.toEqual({ status: "authenticated" }),
      vi.advanceTimersByTimeAsync(1_000),
    ]);
    expect(builtForUrls).toEqual(["http://127.0.0.1:3773/"]);
    expect(main.unavailableShown).toEqual([false]);
  });

  it("keeps the primary client usable when a request starts before the address exists", async () => {
    const builtForUrls = await installLivePrimaryRunner();
    const { fetchSessionState } = await import("./environments/primary/auth");
    const main = installDesktopBridge(installDesktopSchemeBrowser(), [PENDING_ATTACHED_PRIMARY]);

    vi.useFakeTimers({ toFake: ["setTimeout", "Date"] });
    const early = fetchSessionState();
    await vi.advanceTimersByTimeAsync(5_000);
    main.bootstraps = [READY_ATTACHED_PRIMARY];
    await Promise.all([
      expect(early).resolves.toMatchObject({ authenticated: true }),
      vi.advanceTimersByTimeAsync(1_000),
    ]);
    await expect(fetchSessionState()).resolves.toMatchObject({ authenticated: true });
    expect(builtForUrls).toEqual(["http://127.0.0.1:3773/"]);
  });

  it("builds the primary client again after a build that gave up waiting", async () => {
    await installLivePrimaryRunner();
    const { fetchSessionState } = await import("./environments/primary/auth");
    const main = installDesktopBridge(installDesktopSchemeBrowser(), [PENDING_ATTACHED_PRIMARY]);
    main.failing = true;

    await expect(fetchSessionState()).rejects.toThrow();
    main.failing = false;
    main.bootstraps = [READY_ATTACHED_PRIMARY];
    await expect(fetchSessionState()).resolves.toMatchObject({ authenticated: true });
  });

  // Main publishing late: after a cycle begun just inside its bound (with an existing or a newly
  // issued session), after a timed-out issue then a list and a revoke, and at the end of its slowest
  // pair of cycles. The times are main's constants written out, so a cap missing a term fails.
  it.each([
    { path: "an existing session", publishAtMs: 189_000 },
    { path: "a session issued by the CLI", publishAtMs: 219_000 },
    { path: "a timed-out issue, then a list and a revoke", publishAtMs: 296_000 },
    {
      path: "the slowest pair of cycles",
      publishAtMs: 180_000 + 2_000 + 2 * (5 * 2_000 + 2 * 30_000 + 3 * 5_000) - 500,
    },
  ])(
    "waits for an attached owner that main publishes late through $path",
    async ({ publishAtMs }) => {
      await installLivePrimaryRunner();
      const { resolveInitialServerAuthGateState } = await import("./environments/primary");
      const main = installDesktopBridge(installDesktopSchemeBrowser(), [PENDING_ATTACHED_PRIMARY]);

      vi.useFakeTimers({ toFake: ["setTimeout", "Date"] });
      const gateState = resolveInitialServerAuthGateState();
      await vi.advanceTimersByTimeAsync(publishAtMs);
      main.bootstraps = [READY_ATTACHED_PRIMARY];
      await Promise.all([
        expect(gateState).resolves.toEqual({ status: "authenticated" }),
        vi.advanceTimersByTimeAsync(1_000),
      ]);
      expect(main.unavailableShown).toEqual([false]);
    },
  );

  it.each([
    { attached: true, advice: "t3 serve" },
    { attached: false, advice: "restart the app" },
  ])(
    "gives up once the main process reports the primary failing (attached: $attached)",
    async ({ attached, advice }) => {
      await installLivePrimaryRunner();
      const main = installDesktopBridge(
        installDesktopSchemeBrowser(),
        attached ? [PENDING_ATTACHED_PRIMARY] : [],
      );
      const { resolveInitialServerAuthGateState } = await import("./environments/primary");

      vi.useFakeTimers({ toFake: ["setTimeout", "Date"] });
      const gateState = resolveInitialServerAuthGateState();
      const settlement = trackSettlement(gateState);
      await vi.advanceTimersByTimeAsync(30_000);
      expect(settlement()).toBe("pending");
      main.failing = true;
      await Promise.all([
        expect(gateState).rejects.toMatchObject({
          _tag: "DesktopPrimaryEnvironmentUnavailableError",
          reportedFailing: true,
          message: expect.stringContaining(advice),
        }),
        vi.advanceTimersByTimeAsync(1_000),
      ]);
      expect(main.unavailableShown).toEqual([true]);
    },
  );

  it("does not report the local server unavailable for another bootstrap failure", async () => {
    // A server that answers but fails the session request in a way no retry fixes.
    __setPrimaryHttpRunnerForTests(() => Promise.reject(new Error("decode failed")));
    const main = installDesktopBridge(installDesktopSchemeBrowser(), [READY_ATTACHED_PRIMARY]);
    const { resolveInitialServerAuthGateState } = await import("./environments/primary");

    await expect(resolveInitialServerAuthGateState()).rejects.toMatchObject({
      _tag: "PrimaryEnvironmentRequestError",
    });
    expect(main.unavailableShown).toEqual([false]);
  });

  it("gives up at the safety cap when the main process never reports the primary failing", async () => {
    await installLivePrimaryRunner();
    const main = installDesktopBridge(installDesktopSchemeBrowser(), [PENDING_ATTACHED_PRIMARY]);
    const { resolveInitialServerAuthGateState } = await import("./environments/primary");

    vi.useFakeTimers({ toFake: ["setTimeout", "Date"] });
    const gateState = resolveInitialServerAuthGateState();
    const settlement = trackSettlement(gateState);
    await vi.advanceTimersByTimeAsync(DESKTOP_PRIMARY_ADDRESS_SAFETY_CAP_MS - 1_000);
    expect(settlement()).toBe("pending");
    await Promise.all([
      expect(gateState).rejects.toMatchObject({
        _tag: "DesktopPrimaryEnvironmentUnavailableError",
        reportedFailing: false,
      }),
      vi.advanceTimersByTimeAsync(2_000),
    ]);
    expect(main.unavailableShown).toEqual([true]);
  });

  it("rejects at once when the desktop bootstrap address cannot be parsed", async () => {
    installDesktopBridge(installDesktopSchemeBrowser(), [
      { ...READY_ATTACHED_PRIMARY, httpBaseUrl: "http://[", wsBaseUrl: "ws://[" },
    ]);
    const { waitForPrimaryEnvironmentTarget } = await import("./environments/primary");

    vi.useFakeTimers({ toFake: ["setTimeout", "Date"] });
    const target = waitForPrimaryEnvironmentTarget();
    const settlement = trackSettlement(target);
    await vi.advanceTimersByTimeAsync(0);
    expect(settlement()).toBe("rejected");
    await expect(target).rejects.toMatchObject({ _tag: "PrimaryEnvironmentUrlInvalidError" });
  });

  it("uses an https desktop window's origin when no bootstrap exists", async () => {
    installDesktopBridge(installTestBrowser("https://app.example.test/"), []);
    const { readPrimaryEnvironmentTarget } = await import("./environments/primary");

    expect(readPrimaryEnvironmentTarget()).toEqual({
      source: "window-origin",
      target: { httpBaseUrl: "https://app.example.test/", wsBaseUrl: "wss://app.example.test/" },
    });
  });

  it("does not wait for a primary address when the local environment is disabled", async () => {
    installDesktopBridge(installDesktopSchemeBrowser(), [], false);
    const { waitForPrimaryEnvironmentTarget } = await import("./environments/primary");

    await expect(waitForPrimaryEnvironmentTarget()).resolves.toBeNull();
  });

  it("takes a pairing token from the location hash and strips it immediately", async () => {
    const testWindow = installTestBrowser("http://localhost/#token=pairing-token");
    const { takePairingTokenFromUrl } = await import("./environments/primary");

    expect(takePairingTokenFromUrl()).toBe("pairing-token");
    expect(testWindow.location.hash).toBe("");
    expect(testWindow.location.searchParams.get("token")).toBeNull();
  });

  it.each([
    { suffix: "#token=replacement-token", cached: false },
    { suffix: "#token=replacement-token", cached: true },
    { suffix: "?token=replacement-token", cached: true },
    { suffix: "/#token=replacement-token", cached: true },
  ])(
    "re-pairs an authenticated browser with $suffix when cached=$cached",
    async ({ suffix, cached }) => {
      let scopes: AuthBrowserSessionResult["scopes"] = ["orchestration:read"];
      const testApi = await installAuthApi({
        session: () => ({ ...authenticatedSession(LOOPBACK_AUTH), scopes }),
        browserSession: () =>
          Effect.sync(() => {
            scopes = ["orchestration:read", "orchestration:operate"];
            return browserSession(scopes);
          }),
      });
      const testWindow = installTestBrowser("http://localhost/");
      const {
        resolveInitialServerAuthGateState,
        submitServerAuthCredential,
        takePairingTokenFromUrl,
      } = await import("./environments/primary");
      const { fetchSessionState } = await import("./environments/primary/auth");

      if (cached) {
        await expect(resolveInitialServerAuthGateState()).resolves.toEqual({
          status: "authenticated",
        });
      }

      testWindow.location = new URL(`http://localhost/pair${suffix}`);
      await expect(resolveInitialServerAuthGateState()).resolves.toEqual({
        status: "requires-auth",
        auth: LOOPBACK_AUTH,
      });
      expect(testApi.calls.browserSession).toEqual([]);

      const token = takePairingTokenFromUrl();
      expect(token).toBe("replacement-token");
      await submitServerAuthCredential(token!);

      expect(testApi.calls.browserSession).toEqual([{ credential: "replacement-token" }]);
      await expect(fetchSessionState()).resolves.toMatchObject({
        authenticated: true,
        scopes: ["orchestration:read", "orchestration:operate"],
      });
      await expect(resolveInitialServerAuthGateState()).resolves.toEqual({
        status: "authenticated",
      });
    },
  );

  it.each([false, true])(
    "keeps rejected replacement pairing open when cached=%s",
    async (cached) => {
      const existingSession = {
        ...authenticatedSession(LOOPBACK_AUTH),
        scopes: ["orchestration:read"] as const,
      };
      const exchangeStarted = createSignal();
      const finishExchange = createSignal();
      const testApi = await installAuthApi({
        session: () => existingSession,
        browserSession: () =>
          Effect.gen(function* () {
            exchangeStarted.resolve();
            yield* Effect.promise(() => finishExchange.promise);
            return yield* new EnvironmentAuthInvalidError({
              code: "auth_invalid",
              reason: "invalid_credential",
              traceId: "trace-invalid-replacement",
            });
          }),
      });
      const testWindow = installTestBrowser("http://localhost/");
      const {
        resolveInitialServerAuthGateState,
        submitServerAuthCredential,
        takePairingTokenFromUrl,
      } = await import("./environments/primary");
      const { fetchSessionState } = await import("./environments/primary/auth");
      if (cached) {
        await resolveInitialServerAuthGateState();
      }
      testWindow.location = new URL("http://localhost/pair#token=invalid-replacement");
      const history = createBrowserHistory({
        window: {
          get location() {
            return testWindow.location;
          },
          history: testWindow.history,
          addEventListener() {},
          removeEventListener() {},
        },
      });
      const gateLoads: Array<ReturnType<typeof resolveInitialServerAuthGateState>> = [];
      const unsubscribe = history.subscribe(() => {
        gateLoads.push(resolveInitialServerAuthGateState());
      });
      try {
        const requiresAuth = { status: "requires-auth", auth: LOOPBACK_AUTH };
        await expect(resolveInitialServerAuthGateState()).resolves.toEqual(requiresAuth);

        // Token removal synchronously reloads the TanStack auth gate via replaceState.
        const pairingHistoryState = history.location.state;
        const token = takePairingTokenFromUrl();
        expect(history.location.state).toEqual(pairingHistoryState);
        expect(gateLoads).toHaveLength(1);
        await expect(gateLoads[0]).resolves.toEqual(requiresAuth);
        const rejected = expect(submitServerAuthCredential(token!)).rejects.toMatchObject({
          _tag: "PrimaryEnvironmentPairingCredentialRejectedError",
          message: "Invalid pairing token. Check the token and try again.",
        });
        await exchangeStarted.promise;
        await expect(resolveInitialServerAuthGateState()).resolves.toEqual(requiresAuth);
        finishExchange.resolve();
        await rejected;
        await expect(resolveInitialServerAuthGateState()).resolves.toEqual(requiresAuth);
        expect(testApi.calls.browserSession).toEqual([{ credential: "invalid-replacement" }]);
        await expect(fetchSessionState()).resolves.toEqual(existingSession);

        testWindow.history.replaceState({}, "", "/");
        await expect(gateLoads[1]).resolves.toEqual({ status: "authenticated" });
        testWindow.history.replaceState({}, "", "/pair");
        await expect(gateLoads[2]).resolves.toEqual({ status: "authenticated" });
      } finally {
        finishExchange.resolve();
        unsubscribe();
        history.destroy();
      }
    },
  );

  it("makes later callers wait for a URL token that arrives during bootstrap", async () => {
    let releaseExchange!: () => void;
    const exchangeRelease = new Promise<void>((resolve) => {
      releaseExchange = resolve;
    });
    let markExchangeStarted!: () => void;
    const exchangeStarted = new Promise<void>((resolve) => {
      markExchangeStarted = resolve;
    });
    const nextSession = sequence(
      authenticatedSession(LOOPBACK_AUTH),
      authenticatedSession(LOOPBACK_AUTH),
    );
    const testApi = await installAuthApi({
      session: nextSession,
      browserSession: () => {
        markExchangeStarted();
        return Effect.promise(() => exchangeRelease).pipe(
          Effect.andThen(
            Effect.fail(
              new EnvironmentAuthInvalidError({
                code: "auth_invalid",
                reason: "invalid_credential",
                traceId: "trace-rejected-queued-credential",
              }),
            ),
          ),
        );
      },
    });
    const testWindow = installTestBrowser("http://localhost/");
    const { resolveInitialServerAuthGateState } = await import("./environments/primary");

    const initialBootstrap = resolveInitialServerAuthGateState();
    testWindow.location = new URL("http://localhost/#token=reusable-token");
    const explicitPairing = resolveInitialServerAuthGateState();
    const laterCaller = resolveInitialServerAuthGateState();
    let laterCallerSettled = false;
    void laterCaller.then(() => {
      laterCallerSettled = true;
    });

    try {
      await expect(initialBootstrap).resolves.toEqual({ status: "authenticated" });
      await exchangeStarted;
      expect(laterCallerSettled).toBe(false);
    } finally {
      releaseExchange();
    }

    const rejectedState = {
      status: "requires-auth",
      auth: LOOPBACK_AUTH,
      errorMessage: "Invalid pairing token. Check the token and try again.",
    } as const;
    await expect(explicitPairing).resolves.toEqual(rejectedState);
    await expect(laterCaller).resolves.toEqual(rejectedState);
    expect(testApi.calls.browserSession).toEqual([{ credential: "reusable-token" }]);
    expect(testApi.calls.session).toBe(2);
  });

  it("reports a rejected URL token without caching false success", async () => {
    const cause = new EnvironmentAuthInvalidError({
      code: "auth_invalid",
      reason: "invalid_credential",
      traceId: "trace-invalid-url-credential",
    });
    const nextSession = sequence(
      authenticatedSession(LOOPBACK_AUTH),
      unauthenticatedSession(LOOPBACK_AUTH),
    );
    const testApi = await installAuthApi({
      session: nextSession,
      browserSession: () => Effect.fail(cause),
    });
    installTestBrowser("http://localhost/#token=rejected-token");
    const { resolveInitialServerAuthGateState } = await import("./environments/primary");

    await expect(resolveInitialServerAuthGateState()).resolves.toEqual({
      status: "requires-auth",
      auth: LOOPBACK_AUTH,
      errorMessage: "Invalid pairing token. Check the token and try again.",
    });
    await expect(resolveInitialServerAuthGateState()).resolves.toEqual({
      status: "requires-auth",
      auth: LOOPBACK_AUTH,
    });
    expect(testApi.calls.browserSession).toEqual([{ credential: "rejected-token" }]);
  });
});
