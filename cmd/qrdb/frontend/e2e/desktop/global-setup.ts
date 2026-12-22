// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

/**
 * Desktop tier setup: once `wails dev` serves the app, save one embedded
 * profile (pebble, data dir in the run's temp home) through the real
 * ConnectionManagerBinding, connect it and make it active, so every spec
 * opens the app on a running embedded server. The profile is recorded in the
 * temp home for the specs and the teardown.
 */

import { randomUUID } from "node:crypto";
import { writeFileSync } from "node:fs";
import { join } from "node:path";
import { chromium, type FullConfig } from "@playwright/test";
import {
  callBinding,
  desktopHome,
  profileFilePath,
  waitForBindings,
  type DesktopProfile,
} from "./desktop-env.ts";

interface ConnectionState {
  profileId: string;
  status: string;
  error?: string;
  isEmbedded: boolean;
}

export default async function globalSetup(config: FullConfig): Promise<void> {
  const baseURL = config.projects[0]?.use.baseURL;
  if (baseURL === undefined) {
    throw new Error("desktop tier: no baseURL in playwright.desktop.config.ts");
  }
  const home = desktopHome();
  const profile: DesktopProfile = {
    id: randomUUID(),
    name: "Desktop e2e",
    dataDir: join(home, "data"),
  };

  const browser = await chromium.launch();
  try {
    const page = await browser.newPage();
    await page.goto(baseURL);
    await waitForBindings(page);

    await callBinding<void>(page, "ConnectionManagerBinding", "SaveProfile", {
      id: profile.id,
      name: profile.name,
      type: "embedded",
      embedded: {
        storageBackend: "pebble",
        storeEngine: "",
        dataDir: profile.dataDir,
        raftEnabled: false,
      },
      createdAt: new Date().toISOString(),
    });

    const state = await callBinding<ConnectionState>(
      page,
      "ConnectionManagerBinding",
      "Connect",
      profile.id,
    );
    if (state.status !== "connected") {
      throw new Error(
        `desktop tier: embedded profile did not connect: status ${state.status}` +
          (state.error ? `: ${state.error}` : ""),
      );
    }
    await callBinding<void>(page, "ConnectionManagerBinding", "SetActive", profile.id);
  } finally {
    await browser.close();
  }

  writeFileSync(profileFilePath(), JSON.stringify(profile), "utf8");
}
