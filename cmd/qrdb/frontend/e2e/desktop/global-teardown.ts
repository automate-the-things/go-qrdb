// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

/**
 * Desktop tier teardown: disconnect the embedded profile through the real
 * binding (so the store closes cleanly before `wails dev` is stopped), then
 * remove the run's temp home.
 */

import { existsSync, rmSync } from "node:fs";
import { chromium, type FullConfig } from "@playwright/test";
import {
  callBinding,
  desktopHome,
  profileFilePath,
  recordedProfile,
  waitForBindings,
} from "./desktop-env.ts";

export default async function globalTeardown(config: FullConfig): Promise<void> {
  const baseURL = config.projects[0]?.use.baseURL;
  const home = desktopHome();
  try {
    if (baseURL !== undefined && existsSync(profileFilePath())) {
      const { id } = recordedProfile();
      const browser = await chromium.launch();
      try {
        const page = await browser.newPage();
        await page.goto(baseURL);
        await waitForBindings(page, 30_000);
        await callBinding<void>(page, "ConnectionManagerBinding", "Disconnect", id);
      } finally {
        await browser.close();
      }
    }
  } catch (err) {
    // The app may already be gone; the temp home is removed either way.
    console.warn(`desktop tier teardown: disconnect failed: ${String(err)}`);
  } finally {
    rmSync(home, { recursive: true, force: true });
  }
}
