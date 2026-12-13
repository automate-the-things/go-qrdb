// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

/**
 * Shared pieces of the desktop tier (playwright.desktop.config.ts): the run's
 * temp home, the profile global-setup.ts connects, and calls into the REAL
 * Wails bindings of the running `wails dev` process through `window.go`.
 *
 * Nothing here stands in for a binding: a call that the Go process does not
 * answer fails the spec.
 */

import { readFileSync } from "node:fs";
import { join } from "node:path";
import type { Page } from "@playwright/test";

/** The run's temp home; the config creates it and the app's XDG homes live in it. */
export const DESKTOP_HOME_ENV = "QRDB_DESKTOP_E2E_HOME";

/** Timeout for the first page load: the dev server may still be warming. */
export const DESKTOP_LOAD_TIMEOUT = 60_000;

/** The run's temp home. */
export function desktopHome(): string {
  const home = process.env[DESKTOP_HOME_ENV];
  if (home === undefined || home === "") {
    throw new Error(`${DESKTOP_HOME_ENV} is not set: run with --config=playwright.desktop.config.ts`);
  }
  return home;
}

/** The app's config directory: os.UserConfigDir()/qrdb under the temp home. */
export function appConfigDir(): string {
  return join(desktopHome(), ".config", "qrdb");
}

/** The file global-setup.ts records the connected profile in. */
function profileFile(): string {
  return join(desktopHome(), "desktop-e2e-profile.json");
}

/** The embedded profile global-setup.ts saved and connected. */
export interface DesktopProfile {
  id: string;
  name: string;
  dataDir: string;
}

export function recordedProfile(): DesktopProfile {
  return JSON.parse(readFileSync(profileFile(), "utf8")) as DesktopProfile;
}

export function profileFilePath(): string {
  return profileFile();
}

/** Waits until the Wails runtime has bound `window.go.main` in the page. */
export async function waitForBindings(page: Page, timeout = DESKTOP_LOAD_TIMEOUT): Promise<void> {
  await page.waitForFunction(
    () => {
      const w = window as unknown as { go?: { main?: Record<string, unknown> } };
      return w.go?.main?.["ConnectionManagerBinding"] !== undefined &&
        w.go?.main?.["AdminBinding"] !== undefined;
    },
    undefined,
    { timeout },
  );
}

/**
 * Calls `window.go.main[binding][method](...args)` in the page, which the
 * Wails bridge sends to the Go process, and returns its answer. A rejected
 * call rejects with the Go error's text.
 */
export async function callBinding<T>(
  page: Page,
  binding: string,
  method: string,
  ...args: unknown[]
): Promise<T> {
  return page.evaluate(
    async ([b, m, a]) => {
      const w = window as unknown as {
        go: { main: Record<string, Record<string, (...x: unknown[]) => Promise<unknown>>> };
      };
      const fn = w.go.main[b]?.[m];
      if (fn === undefined) {
        throw new Error(`window.go.main.${b}.${m} is not bound`);
      }
      return fn(...a);
    },
    [binding, method, args] as const,
  ) as Promise<T>;
}

/** Opens the app at a hash route once its bindings are up. */
export async function gotoDesktop(page: Page, hash: string): Promise<void> {
  await page.goto(`/${hash}`);
  await waitForBindings(page);
}
