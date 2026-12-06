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

/**
 * Operations > Embeddings in desktop mode, through the WailsClient and the
 * mocked EmbeddingBinding. The Wails runtime rejects a Go error as its message
 * string, so the page sees no HTTP status: an embedded profile with no
 * embedding service ("EmbeddingServicer must not be nil") shows the empty
 * state, and any other error shows its own text.
 */

import type { Page } from "@playwright/test";
import {
  test,
  expect,
  injectError,
  secondLaunchEmbeddedState,
} from "./fixtures/wails-mock.ts";

const LOAD_TIMEOUT = 10_000;

async function gotoEmbeddings(page: Page): Promise<void> {
  await page.goto("/#/ops/embeddings");
  await page.getByTestId("embeddings-page").waitFor({ state: "visible", timeout: LOAD_TIMEOUT });
}

/**
 * Opens the page with a binding error already set: the mock state lives in
 * the page, so the error is injected on another view and the page is opened
 * by a hash change, which keeps that state.
 */
async function gotoEmbeddingsFailing(page: Page, method: string, message: string): Promise<void> {
  await page.goto("/#/ops/metrics");
  await page.getByTestId("metrics-page").waitFor({ state: "visible", timeout: LOAD_TIMEOUT });
  await injectError(page, method, message);
  await page.evaluate(() => {
    window.location.hash = "#/ops/embeddings";
  });
  await page.getByTestId("embeddings-page").waitFor({ state: "visible", timeout: LOAD_TIMEOUT });
}

test.describe("Embeddings page (desktop mode)", () => {
  test.use({ mockState: secondLaunchEmbeddedState });

  test("is in the Operations nav", async ({ page }) => {
    await gotoEmbeddings(page);
    await expect(page.locator("aside").getByText("Embeddings", { exact: true })).toBeVisible();
  });

  test("lists models", async ({ page }) => {
    await gotoEmbeddings(page);

    const models = page.getByTestId("embeddings-model");
    await expect(models).toHaveCount(2, { timeout: LOAD_TIMEOUT });
    await expect(models.nth(0)).toHaveAttribute("data-model", "mock-embed-small");
    await expect(models.nth(1)).toHaveAttribute("data-model", "mock-embed-large");
  });

  test("embeds two texts", async ({ page }) => {
    await gotoEmbeddings(page);

    await page.getByTestId("embeddings-texts").fill("hello world\nquantum");
    await page.getByTestId("embeddings-submit").click();

    await expect(page.getByTestId("embeddings-result-model")).toHaveText("mock-embed-small");
    await expect(page.getByTestId("embeddings-result-cached")).toHaveText("no");
    await expect(page.getByTestId("embeddings-result-text")).toHaveText(["hello world", "quantum"]);
    await expect(page.getByTestId("embeddings-result-preview")).toHaveText([
      "[1.1000, -0.5000, 0.0000]",
      "[0.7000, -0.5000, 1.0000]",
    ]);
  });

  test("batch embeds", async ({ page }) => {
    await gotoEmbeddings(page);

    await page.getByTestId("embeddings-texts").fill("a\nbb\nccc");
    await page.getByTestId("embeddings-batch").click();
    await page.getByTestId("embeddings-submit").click();

    await expect(page.getByTestId("embeddings-result-text")).toHaveText(["a", "bb", "ccc"]);
    await expect(page.getByTestId("embeddings-result-dims")).toHaveText(["3", "3", "3"]);
    await expect(page.getByTestId("embeddings-result-cached")).toHaveCount(0);
  });

  test("an embedded profile with no embedding service shows the empty state", async ({ page }) => {
    await gotoEmbeddingsFailing(
      page,
      "EmbeddingBinding.ListModels",
      "embedded: EmbeddingServicer must not be nil",
    );

    await expect(page.getByTestId("embeddings-absent")).toContainText(
      "No embedding provider is configured",
      { timeout: LOAD_TIMEOUT },
    );
    await expect(page.getByTestId("embeddings-form")).toHaveCount(0);
  });

  // A desktop external profile over REST against a server with no embedding
  // provider: the route is not registered, so the Go RequestError says 404 in
  // its text only, and the binding's rejection carries no numeric status.
  test("a REST profile with no embedding service shows the empty state", async ({ page }) => {
    await gotoEmbeddingsFailing(
      page,
      "EmbeddingBinding.ListModels",
      "transport: request ListEmbeddingModels failed (status 404): 404 page not found",
    );

    await expect(page.getByTestId("embeddings-absent")).toContainText(
      "No embedding provider is configured",
      { timeout: LOAD_TIMEOUT },
    );
    await expect(page.getByTestId("embeddings-form")).toHaveCount(0);
  });

  // The same 404 text on a call that names a provider says that provider is
  // unknown, not that the service is absent.
  test("a REST profile's 404 for a named provider says the provider was not found", async ({ page }) => {
    await gotoEmbeddings(page);
    await injectError(
      page,
      "EmbeddingBinding.Embed",
      "transport: request Embed failed (status 404): provider not found",
    );
    await page.getByTestId("embeddings-provider-input").fill("nosuch");
    await page.getByTestId("embeddings-texts").fill("hello");
    await page.getByTestId("embeddings-submit").click();

    await expect(page.getByTestId("embeddings-error")).toContainText(
      'Provider "nosuch" was not found on this server.',
      { timeout: LOAD_TIMEOUT },
    );
    await expect(page.getByTestId("embeddings-absent")).toHaveCount(0);
    await expect(page.getByTestId("embeddings-form")).toBeVisible();
  });

  test("a refused embed shows the binding's error and keeps no result", async ({ page }) => {
    await gotoEmbeddingsFailing(page, "EmbeddingBinding.Embed", "permission denied: embedding:embed");

    await page.getByTestId("embeddings-texts").fill("secret");
    await page.getByTestId("embeddings-submit").click();
    await expect(page.getByTestId("embeddings-error")).toContainText(
      "permission denied: embedding:embed",
    );
    await expect(page.getByTestId("embeddings-result")).toHaveCount(0);
  });

  test("an unreachable provider shows the binding's error", async ({ page }) => {
    await gotoEmbeddingsFailing(
      page,
      "EmbeddingBinding.BatchEmbed",
      "embedding provider unavailable: dial tcp 127.0.0.1:9: connection refused",
    );

    await page.getByTestId("embeddings-texts").fill("x");
    await page.getByTestId("embeddings-batch").click();
    await page.getByTestId("embeddings-submit").click();
    await expect(page.getByTestId("embeddings-error")).toContainText("connection refused");
  });
});
