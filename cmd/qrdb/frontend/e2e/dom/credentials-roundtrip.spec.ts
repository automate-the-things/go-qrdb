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

// Real-backend roundtrip for the Credentials admin page (CredentialsPage):
// store a named credential against a live qrdbd, see it listed, retrieve
// (reveal) its value, rotate it to a new version with a grace period, list
// both versions and reveal each one, then delete it through the confirm
// modal.

import { test, expect, type Page } from "@playwright/test";
import {
  startDaemon,
  stopDaemon,
  waitForHealthy,
  UI_BASE_URL,
  type DomDaemon,
} from "./fixtures/dom-daemon.ts";

const LOAD_TIMEOUT = 15_000;

let daemon: DomDaemon | null = null;

test.beforeEach(async () => {
  // The credential service is part of the seal subsystem: it exists only
  // with seal.enabled, so boot the passthrough ("none") strategy enabled.
  daemon = await startDaemon({ seal: "none-committed" });
  await initializeCeremony(daemon);
  await waitForHealthy(daemon);
});

// Runs the first-boot ceremony (what `qrdb init` does) with the none
// strategy and a server-generated admin credential, which this throwaway
// daemon discards. The Server Initialization wizard cannot do this: it sends
// no SO PIN or user PIN, both of which the ceremony requires.
async function initializeCeremony(d: DomDaemon): Promise<void> {
  const https = await import("https");
  await new Promise<void>((resolve, reject) => {
    const body = JSON.stringify({
      so_pin: "so-pin-dom-e2e",
      user_pin: "user-pin-dom-e2e",
      admin_generate: true,
    });
    const req = https.default.request(
      `${d.adminUrl}/v1/ceremony/initialize`,
      {
        method: "POST",
        rejectUnauthorized: false,
        headers: { "Content-Type": "application/json", "Content-Length": Buffer.byteLength(body) },
      },
      (res) => {
        let text = "";
        res.on("data", (c: Buffer) => (text += c.toString()));
        res.on("end", () => {
          if (res.statusCode && res.statusCode < 300) resolve();
          else reject(new Error(`ceremony initialize returned ${res.statusCode}: ${text.slice(0, 300)}`));
        });
      },
    );
    req.on("error", reject);
    req.end(body);
  });
}


test.afterEach(async () => {
  await stopDaemon(daemon);
  daemon = null;
});

async function openCredentialsView(page: Page): Promise<void> {
  await page.goto(UI_BASE_URL);
  await expect(page.getByText("Seal Manager")).toBeVisible({ timeout: 20_000 });
  await page.getByRole("button", { name: "Credentials", exact: true }).click();
  await expect(page.getByTestId("new-credential-btn")).toBeVisible({
    timeout: LOAD_TIMEOUT,
  });
}

test("credential store + retrieve + rotate + versions + delete round-trip (UI ↔ live daemon)", async ({ page }) => {
  const errors: string[] = [];
  page.on("pageerror", (err) => errors.push(err.message));

  const name = `ui-cred-${Date.now()}`;
  const firstValue = "first-secret-value";
  const secondValue = "second-secret-value";

  await openCredentialsView(page);
  await expect(page.getByText("No credentials yet")).toBeVisible({ timeout: LOAD_TIMEOUT });

  // Store; the page then opens the new credential's sheet.
  await page.getByTestId("new-credential-btn").click();
  const createSheet = page.getByTestId("new-credential-sheet");
  await expect(createSheet).toBeVisible();
  await createSheet.getByTestId("new-credential-name").fill(name);
  await createSheet.getByTestId("new-credential-value").fill(firstValue);
  await createSheet.getByTestId("new-credential-submit").click();
  await expect(page.getByText(`Credential "${name}" stored`)).toBeVisible({ timeout: LOAD_TIMEOUT });

  // List: the credential is a row; selecting it opens its sheet.
  const sheet = page.getByTestId("credential-sheet");
  await expect(sheet).toBeVisible({ timeout: LOAD_TIMEOUT });
  await page.getByTestId("credential-sheet-close").click();
  const row = page.getByTestId("credentials-table-row").filter({ hasText: name });
  await expect(row).toBeVisible({ timeout: LOAD_TIMEOUT });
  await row.click();
  await expect(sheet.getByRole("heading", { name })).toBeVisible();

  // Retrieve: Reveal shows the stored value.
  const value = page.getByTestId("credential-value");
  await page.getByTestId("credential-reveal").click();
  await expect(value).toHaveText(firstValue, { timeout: LOAD_TIMEOUT });
  await page.getByTestId("credential-reveal").click();
  await expect(page.getByText(firstValue, { exact: true })).toHaveCount(0);

  // Rotate with a grace period, so the previous version stays readable.
  await page.getByTestId("credential-rotate").click();
  await page.getByTestId("credential-rotate-value").fill(secondValue);
  await page.getByTestId("credential-rotate-grace").fill("3600");
  await page.getByTestId("credential-rotate-submit").click();
  const rotated = page.getByText(new RegExp(`Credential "${name}" rotated from version (\\d+) to (\\d+)`));
  await expect(rotated).toBeVisible({ timeout: LOAD_TIMEOUT });
  const m = /rotated from version (\d+) to (\d+)/.exec((await rotated.textContent()) ?? "");
  expect(m).not.toBeNull();
  const prev = m![1]!;
  const next = m![2]!;
  expect(Number(next)).toBeGreaterThan(Number(prev));

  // Versions: both are listed, the new one is current, each reveals its value.
  const versionRow = (v: string) => page.getByTestId("credential-versions-row").filter({ has: page.getByTestId(`credential-version-${v}`) });
  await expect(versionRow(prev)).toBeVisible({ timeout: LOAD_TIMEOUT });
  await expect(versionRow(next)).toContainText("Current");
  await expect(versionRow(prev)).toContainText("Previous");
  await page.getByRole("button", { name: `Reveal version ${next}` }).click();
  await expect(page.getByTestId(`credential-version-value-${next}`)).toHaveText(secondValue, {
    timeout: LOAD_TIMEOUT,
  });
  await page.getByRole("button", { name: `Reveal version ${prev}` }).click();
  await expect(page.getByTestId(`credential-version-value-${prev}`)).toHaveText(firstValue, {
    timeout: LOAD_TIMEOUT,
  });

  // Retrieve after rotation returns the new value.
  await page.getByTestId("credential-reveal").click();
  await expect(value).toHaveText(secondValue, { timeout: LOAD_TIMEOUT });

  // Delete through the confirm dialog; the list is empty again.
  await page.getByTestId("credential-delete").click();
  const confirm = page.getByTestId("credential-delete-dialog");
  await expect(confirm.getByRole("heading", { name: "Delete credential" })).toBeVisible();
  await confirm.getByTestId("credential-delete-dialog-confirm").click();
  await expect(page.getByText(`Credential "${name}" deleted`)).toBeVisible({ timeout: LOAD_TIMEOUT });
  await expect(page.getByTestId("credentials-table-row").filter({ hasText: name })).toHaveCount(0);
  await expect(page.getByText("No credentials yet")).toBeVisible({ timeout: LOAD_TIMEOUT });

  expect(errors).toEqual([]);
});
