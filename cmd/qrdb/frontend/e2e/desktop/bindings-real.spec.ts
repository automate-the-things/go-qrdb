// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

/**
 * Smoke spec of the desktop tier: the page served by `wails dev` talks to the
 * REAL Go bindings through `window.go`. Every answer checked here comes from
 * the running Go process: the profile global-setup.ts saved is on disk in
 * the app's config directory (written by the Go connection manager, not by
 * the page), and the Prometheus text is the embedded server's registry.
 */

import { existsSync, readFileSync } from "node:fs";
import { join } from "node:path";
import { expect, test } from "@playwright/test";
import { appConfigDir, callBinding, gotoDesktop, recordedProfile } from "./desktop-env.ts";

interface ConnectionProfile {
  id: string;
  name: string;
  type: string;
  embedded?: { storageBackend: string; dataDir: string };
}

interface ConnectionState {
  profileId: string;
  status: string;
  isEmbedded: boolean;
}

test.describe("desktop tier: real Wails bindings", () => {
  test("window.go answers from the Go process", async ({ page }) => {
    const profile = recordedProfile();
    await gotoDesktop(page, "#/");

    const profiles = await callBinding<ConnectionProfile[]>(
      page,
      "ConnectionManagerBinding",
      "ListProfiles",
    );
    const saved = profiles.find((p) => p.id === profile.id);
    expect(saved, "the profile global-setup saved is listed").toBeDefined();
    expect(saved?.type).toBe("embedded");
    expect(saved?.embedded?.storageBackend).toBe("pebble");
    expect(saved?.embedded?.dataDir).toBe(profile.dataDir);

    // Only the Go process writes the profile store.
    const store = join(appConfigDir(), "connections.json");
    expect(existsSync(store), `${store} exists`).toBe(true);
    expect(readFileSync(store, "utf8")).toContain(profile.id);

    expect(
      await callBinding<string>(page, "ConnectionManagerBinding", "GetActiveProfileID"),
    ).toBe(profile.id);
    const state = await callBinding<ConnectionState>(
      page,
      "ConnectionManagerBinding",
      "GetState",
      profile.id,
    );
    expect(state.status).toBe("connected");
    expect(state.isEmbedded).toBe(true);
  });

  test("AdminBinding.Metrics returns the embedded server's registry", async ({ page }) => {
    await gotoDesktop(page, "#/");
    const text = await callBinding<string>(page, "AdminBinding", "Metrics");
    expect(text).toContain("# TYPE go_goroutines gauge");
  });

  test("an unknown profile is refused by the Go connection manager", async ({ page }) => {
    await gotoDesktop(page, "#/");
    await expect(
      callBinding<void>(page, "ConnectionManagerBinding", "SetActive", "no-such-profile"),
    ).rejects.toThrow();
  });
});
