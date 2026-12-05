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

// Walks the database wizard, the one way to create a database, from the
// databases page to the review step's submit.

import { expect, type Page } from "@playwright/test";

const STEP_TIMEOUT = 10_000;

/** Options for walkDatabaseWizard. */
export interface WizardWalkOptions {
  /** Turn the MySQL wire protocol on at the protocols step. */
  readonly mysql?: boolean;
  /** Turn the PostgreSQL wire protocol on at the protocols step. */
  readonly postgresql?: boolean;
}

/**
 * Opens the database wizard from the databases page ("Create database" in
 * main), then creates a standalone database named name with no barrier.
 */
export async function walkDatabaseWizard(page: Page, name: string, opts: WizardWalkOptions = {}): Promise<void> {
  const main = page.locator("main");
  await main.getByRole("button", { name: "Create database" }).first().click();
  await expect(page.locator("#db-name")).toBeVisible({ timeout: STEP_TIMEOUT });
  await page.locator("#db-name").fill(name);
  await main.getByRole("button", { name: "Next" }).click();

  await expect(page.getByRole("heading", { name: "Storage Backend" })).toBeVisible({ timeout: STEP_TIMEOUT });
  await main.getByRole("button", { name: "Next" }).click();

  await expect(page.getByRole("heading", { name: /SQL Wire Protocols|Protocols/i })).toBeVisible({
    timeout: STEP_TIMEOUT,
  });
  if (opts.mysql === true) await main.getByText("MySQL", { exact: true }).click();
  if (opts.postgresql === true) await main.getByText("PostgreSQL", { exact: true }).click();
  await main.getByRole("button", { name: "Next" }).click();

  await expect(page.getByRole("heading", { name: "Database Encryption Barrier" })).toBeVisible({
    timeout: STEP_TIMEOUT,
  });
  await main.getByText("None", { exact: true }).first().click();
  await main.getByRole("button", { name: "Next" }).click();

  await expect(page.getByRole("heading", { name: "Review Configuration" })).toBeVisible({ timeout: STEP_TIMEOUT });
  await main.getByRole("button", { name: "Create Database" }).click();
}
