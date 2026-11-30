// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

import {
  test,
  expect,
  secondLaunchEmbeddedState,
} from "./fixtures/wails-mock.ts";
import type { Page } from "@playwright/test";

/** Timeout for async operations. */
const LOAD_TIMEOUT = 10_000;

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/** Navigates to the Settings page. */
async function navigateToSettings(page: Page): Promise<void> {
  await page.goto("/");
  await expect(
    page.locator(".breadcrumbs").getByText("Home"),
  ).toBeVisible({ timeout: LOAD_TIMEOUT });

  await page.locator("aside").getByText("Settings").click();
  await expect(page.getByTestId("settings-page")).toBeVisible({
    timeout: LOAD_TIMEOUT,
  });
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

test.describe("Admin - Settings", () => {
  test.use({ mockState: secondLaunchEmbeddedState });

  test("shows version information in the Version section", async ({
    page,
  }) => {
    await navigateToSettings(page);

    const version = page.getByTestId("settings-version");
    await expect(
      version.getByRole("heading", { name: "Version" }),
    ).toBeVisible({ timeout: LOAD_TIMEOUT });

    // The WailsClient returns { sdk: "0.1.0", server: "embedded" }.
    await expect(version.getByText("0.1.0")).toBeVisible({
      timeout: LOAD_TIMEOUT,
    });
    await expect(version.getByText("embedded", { exact: true })).toBeVisible();
    await expect(version.getByText("sdk", { exact: true })).toBeVisible();
    await expect(version.getByText("server", { exact: true })).toBeVisible();
  });

  test("shows the connection section with status, transport and address", async ({
    page,
  }) => {
    await navigateToSettings(page);

    const connection = page.getByTestId("settings-connection");
    await expect(
      connection.getByRole("heading", { name: "Connection" }),
    ).toBeVisible({ timeout: LOAD_TIMEOUT });
    await expect(connection.getByText("Status", { exact: true })).toBeVisible();
    await expect(
      connection.getByText("Transport", { exact: true }),
    ).toBeVisible();
    await expect(connection.getByText("Address", { exact: true })).toBeVisible();
    await expect(page.getByTestId("settings-transport")).toHaveText(
      "embedded",
    );
    await expect(page.getByTestId("settings-address")).toHaveText(
      "(embedded)",
    );
  });

  test("shows the connection status", async ({ page }) => {
    await navigateToSettings(page);

    await expect(page.getByTestId("settings-connection-status")).toHaveText(
      /Connected|Disconnected/,
      { timeout: LOAD_TIMEOUT },
    );
  });

  test("shows the server's setup state", async ({ page }) => {
    await navigateToSettings(page);

    await expect(page.getByTestId("settings-server-initialized")).toHaveText(
      "Yes",
      { timeout: LOAD_TIMEOUT },
    );
    await expect(page.getByTestId("settings-server-embedded")).toBeVisible();
  });

  test("the theme control switches between dark and light", async ({
    page,
  }) => {
    await navigateToSettings(page);

    const theme = page.getByRole("radiogroup", { name: "Theme" });
    await expect(theme).toBeVisible({ timeout: LOAD_TIMEOUT });
    const dark = theme.getByRole("radio", { name: "Dark" });
    const light = theme.getByRole("radio", { name: "Light" });

    const startDark = (await dark.getAttribute("aria-checked")) === "true";
    const other = startDark ? light : dark;
    await other.click();
    await expect(other).toHaveAttribute("aria-checked", "true");
    await expect(startDark ? dark : light).toHaveAttribute(
      "aria-checked",
      "false",
    );
  });

  test("the daemon section is hidden for an embedded server", async ({
    page,
  }) => {
    await navigateToSettings(page);

    await expect(page.getByTestId("settings-version")).toBeVisible({
      timeout: LOAD_TIMEOUT,
    });
    await expect(page.getByTestId("settings-daemon")).toHaveCount(0);
  });
});
