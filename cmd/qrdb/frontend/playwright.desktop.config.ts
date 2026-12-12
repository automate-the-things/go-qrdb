// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

/**
 * Playwright configuration for the desktop tier: the real Wails bindings.
 *
 * `wails dev` builds and runs the desktop app (cmd/qrdb with the `desktop`
 * tag) and serves its frontend on the dev server, http://localhost:34115,
 * where every `window.go.main.*` call reaches the running Go process over the
 * Wails IPC bridge. Nothing is mocked: the specs in e2e/desktop drive the
 * same bindings the desktop window does, against a fresh embedded store.
 *
 * The app needs a display (GTK + WebKitGTK), so the tier runs under Xvfb in
 * the devcontainer e2e image: `make test-e2e-desktop` (host) or
 * `make _test-e2e-desktop` (inside the container) wraps this run in
 * `xvfb-run`. The mocked tier (playwright.config.ts) stays the fast tier.
 *
 * Isolation: the app's XDG config and data homes point at a temp directory
 * created once per run, so it reads no profile, barrier or config of the
 * machine it runs on; e2e/desktop/global-setup.ts saves one embedded profile
 * (pebble, data dir in that temp directory) and connects it.
 *
 * One worker: the specs share one desktop process and its one embedded
 * server, as a desktop user does.
 */

import { defineConfig, devices } from "@playwright/test";
import { mkdtempSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { DESKTOP_HOME_ENV } from "./e2e/desktop/desktop-env.ts";

/** cmd/qrdb, where wails.json is. */
const appDir = fileURLToPath(new URL("..", import.meta.url));

/** The dev server's address; QRDB_DESKTOP_DEVSERVER overrides it. */
const devServer = process.env["QRDB_DESKTOP_DEVSERVER"] ?? "localhost:34115";
const baseURL = `http://${devServer}`;

/**
 * Build tags for `wails dev`. The Makefile passes the desktop build's tags
 * without `production`: wails adds its own `dev` tag, and `production` would
 * compile wails' app_production.go beside app_dev.go.
 */
const desktopTags = process.env["QRDB_DESKTOP_TAGS"] ?? "desktop webkit2_41 codec_json raft qrdb_embedded";

// One temp HOME per run. Workers and the web server inherit it from this
// process, so every config load sees the same directory.
process.env[DESKTOP_HOME_ENV] ??= mkdtempSync(join(tmpdir(), "qrdb-desktop-e2e-"));
const desktopHome = process.env[DESKTOP_HOME_ENV]!;

export default defineConfig({
  testDir: "./e2e/desktop",
  globalSetup: "./e2e/desktop/global-setup.ts",
  globalTeardown: "./e2e/desktop/global-teardown.ts",
  fullyParallel: false,
  forbidOnly: !!process.env["CI"],
  // The dev server recompiles and rebuilds in the background; a page load
  // can stall past its timeout while it does. A genuine failure fails every
  // attempt.
  retries: process.env["CI"] ? 2 : 0,
  workers: 1,
  reporter: [["html", { outputFolder: "playwright-report-desktop", open: "never" }], ["list"]],
  timeout: 60_000,
  // The whole run, the cold `wails dev` build included, is bounded well under
  // the CI job's 60 minutes (the Makefile's `timeout` is the backstop), so a
  // stall fails with Playwright's message instead of a cancelled job.
  globalTimeout: 30 * 60_000,
  expect: { timeout: 15_000 },
  use: {
    baseURL,
    trace: "on-first-retry",
    screenshot: "only-on-failure",
    navigationTimeout: 60_000,
  },
  projects: [
    {
      name: "chromium-desktop",
      use: { ...devices["Desktop Chrome"] },
    },
  ],
  webServer: {
    // wails dev builds the Go app on first boot (minutes from a cold cache),
    // generates the bindings, runs the frontend watcher and starts the app.
    command: `wails dev -tags "${desktopTags}" -devserver ${devServer} -noreload`,
    cwd: appDir,
    url: baseURL,
    reuseExistingServer: false,
    timeout: 15 * 60_000,
    stdout: "pipe",
    stderr: "pipe",
    // Stop `wails dev` with SIGINT, not Playwright's default SIGKILL of its
    // process group: wails starts the frontend watcher (`npm run dev`, vite
    // on :5173) in a process group of its own, so a SIGKILL leaves the watcher
    // running with the dev server's stderr, and the run never exits. On
    // SIGINT wails kills the app and SIGTERMs the watcher's group itself.
    gracefulShutdown: { signal: "SIGINT", timeout: 30_000 },
    // The app finds its profiles, config and ceremony files through
    // os.UserConfigDir, which is XDG_CONFIG_HOME on Linux, and WebKitGTK its
    // data through XDG_DATA_HOME. HOME and XDG_CACHE_HOME are left alone: the
    // Go build cache (os.UserCacheDir), the module cache and the npm cache
    // under them are what `wails dev` builds from.
    env: {
      XDG_CONFIG_HOME: join(desktopHome, ".config"),
      XDG_DATA_HOME: join(desktopHome, ".local", "share"),
      [DESKTOP_HOME_ENV]: desktopHome,
    },
  },
});
