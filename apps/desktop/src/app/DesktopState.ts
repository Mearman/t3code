import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Ref from "effect/Ref";
import * as SubscriptionRef from "effect/SubscriptionRef";
import type { DatabaseMigrationProgress } from "@t3tools/contracts";

import type { BackendStartupFailure } from "../backend/DesktopBackendManager.ts";

/** Startup health of the primary local backend, read by the startup recovery window. */
export type PrimaryBackendStartup =
  | { readonly _tag: "Starting" }
  | { readonly _tag: "Ready" }
  | ({ readonly _tag: "Failing" } & BackendStartupFailure);

/** The page the main window has loaded: each load, navigation or close starts a new one. */
export interface MainPageState {
  readonly load: number;
  /** The page's renderer reported that it shows the local environment as unavailable. */
  readonly showsPrimaryUnavailable: boolean;
  /** A reload of this page was already requested. */
  readonly reloadRequested: boolean;
}

const INITIAL_MAIN_PAGE: MainPageState = {
  load: 0,
  showsPrimaryUnavailable: false,
  reloadRequested: false,
};

/** The state of the main window's next page. */
export const nextMainPage = (page: MainPageState): MainPageState => ({
  ...INITIAL_MAIN_PAGE,
  load: page.load + 1,
});

export class DesktopState extends Context.Service<
  DesktopState,
  {
    readonly backendReady: Ref.Ref<boolean>;
    readonly quitting: Ref.Ref<boolean>;
    // Set by DesktopUpdates.configure, which runs before the first backend start.
    readonly canInstallUpdates: Ref.Ref<boolean>;
    readonly primaryBackendStartup: SubscriptionRef.SubscriptionRef<PrimaryBackendStartup>;
    readonly databaseMigrationProgress: Ref.Ref<DatabaseMigrationProgress | null>;
    readonly mainPage: Ref.Ref<MainPageState>;
  }
>()("@t3tools/desktop/app/DesktopState") {}

const make = Effect.all({
  backendReady: Ref.make(false),
  quitting: Ref.make(false),
  canInstallUpdates: Ref.make(false),
  primaryBackendStartup: SubscriptionRef.make<PrimaryBackendStartup>({ _tag: "Starting" }),
  databaseMigrationProgress: Ref.make<DatabaseMigrationProgress | null>(null),
  mainPage: Ref.make(INITIAL_MAIN_PAGE),
});

export const layer = Layer.effect(DesktopState, make);
