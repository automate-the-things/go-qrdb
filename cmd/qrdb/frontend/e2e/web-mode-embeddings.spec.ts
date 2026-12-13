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
 * Operations > Embeddings in web mode, against the real RestClient. The
 * web-mode mock answers GET /v1/embedding/models and POST /v1/embeddings(/batch)
 * as a server with one provider; each test that needs another answer routes
 * the path itself.
 *
 * Delegated-view decision: `embeddings` is in the delegated probe set. A user
 * the server lets list models sees the admin section with Embeddings in it; a
 * server with no embedding service (404 on the no-provider probe) grants
 * nothing, so a user refused everything else gets no admin section.
 */

import type { Page } from "@playwright/test";
import { webTest, expect, type WebMockState } from "./fixtures/web-mode-mock.ts";

const LOAD_TIMEOUT = 10_000;

const webState: WebMockState = {
  sealStatus: {
    sealed: false,
    initialized: true,
    strategy: "none",
    hardware_backed: false,
    initialized_at: "2026-01-01T00:00:00Z",
  },
  databases: [{ name: "default", backend: "pebble", status: "open" }],
};

const MODELS = "**/v1/embedding/models**";
const EMBED = "**/v1/embeddings";
const BATCH = "**/v1/embeddings/batch";

async function answer(page: Page, pattern: string, status: number, error: string): Promise<void> {
  await page.route(pattern, (route) =>
    route.fulfill({ status, contentType: "application/json", body: JSON.stringify({ error }) }),
  );
}

async function gotoEmbeddings(page: Page): Promise<void> {
  await page.goto("/#/ops/embeddings");
  await page.getByTestId("embeddings-page").waitFor({ state: "visible", timeout: LOAD_TIMEOUT });
}

webTest.describe("Embeddings page (web mode)", () => {
  webTest.use({ webMockState: webState });

  webTest("lists the default provider's models", async ({ page }) => {
    await gotoEmbeddings(page);

    const models = page.getByTestId("embeddings-model");
    await expect(models).toHaveCount(2, { timeout: LOAD_TIMEOUT });
    await expect(models.nth(0)).toHaveAttribute("data-model", "mock-embed-small");
    const large = page.getByTestId("embeddings-models-table").locator("tbody tr", {
      has: page.locator('[data-model="mock-embed-large"]'),
    });
    await expect(large.locator("td").nth(1)).toHaveText("3");
    await expect(large.locator("td").nth(2)).toHaveText("2048");
  });

  webTest("lists a named provider's models and sends its name", async ({ page }) => {
    let asked = "";
    await page.route(MODELS, (route) => {
      asked = new URL(route.request().url()).searchParams.get("provider") ?? "";
      return route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify({ models: asked === "" ? [{ name: "default-model" }] : [] }),
      });
    });
    await gotoEmbeddings(page);
    await expect(page.getByTestId("embeddings-model")).toHaveCount(1, { timeout: LOAD_TIMEOUT });

    await page.getByTestId("embeddings-models-provider").fill("local");
    await page.getByTestId("embeddings-models-refresh").click();
    await expect(page.getByTestId("embeddings-no-models")).toContainText('Provider "local"');
    expect(asked).toBe("local");
  });

  webTest("embeds two texts and shows each vector", async ({ page }) => {
    let sent: unknown = null;
    await page.route(EMBED, async (route) => {
      sent = route.request().postDataJSON();
      await route.fallback();
    });
    await gotoEmbeddings(page);
    await expect(page.getByTestId("embeddings-no-result")).toBeVisible({ timeout: LOAD_TIMEOUT });

    await page.getByTestId("embeddings-texts").fill("hello world\n\n  quantum  \n");
    await page.getByTestId("embeddings-model-input").fill("mock-embed-large");
    await page.getByTestId("embeddings-submit").click();

    const result = page.getByTestId("embeddings-result");
    await expect(result).toBeVisible();
    await expect(page.getByTestId("embeddings-result-model")).toHaveText("mock-embed-large");
    await expect(page.getByTestId("embeddings-result-cached")).toHaveText("no");
    await expect(page.getByTestId("embeddings-result-usage")).toContainText("2 prompt, 2 total");
    await expect(page.getByTestId("embeddings-result-text")).toHaveText(["hello world", "quantum"]);
    await expect(page.getByTestId("embeddings-result-dims")).toHaveText(["3", "3"]);
    await expect(page.getByTestId("embeddings-result-preview")).toHaveText([
      "[1.1000, -0.5000, 0.0000]",
      "[0.7000, -0.5000, 1.0000]",
    ]);
    expect(sent).toEqual({ texts: ["hello world", "quantum"], model: "mock-embed-large" });
  });

  webTest("batch embeds through /v1/embeddings/batch with the batch size", async ({ page }) => {
    let sent: unknown = null;
    await page.route(BATCH, async (route) => {
      sent = route.request().postDataJSON();
      await route.fallback();
    });
    await gotoEmbeddings(page);

    await page.getByTestId("embeddings-texts").fill("a\nbb\nccc");
    await page.getByTestId("embeddings-batch").click();
    await page.getByTestId("embeddings-batch-size").fill("2");
    await page.getByTestId("embeddings-submit").click();

    await expect(page.getByTestId("embeddings-result-text")).toHaveText(["a", "bb", "ccc"]);
    // A batch answer carries no cached flag, so the panel shows none.
    await expect(page.getByTestId("embeddings-result-cached")).toHaveCount(0);
    expect(sent).toEqual({ texts: ["a", "bb", "ccc"], batch_size: 2 });
  });

  webTest("shows the empty state when the server has no embedding service", async ({ page }) => {
    await answer(page, MODELS, 404, "404 page not found");
    await gotoEmbeddings(page);

    await expect(page.getByTestId("embeddings-absent")).toContainText(
      "No embedding provider is configured",
      { timeout: LOAD_TIMEOUT },
    );
    await expect(page.getByTestId("embeddings-absent")).toContainText("embedding.providers");
    await expect(page.getByTestId("embeddings-form")).toHaveCount(0);
  });

  webTest("a missing default provider keeps the form for a named provider", async ({ page }) => {
    // The service is there but its default provider was deregistered: the
    // provider-free call answers the server's EmbeddingProviderNotFoundError
    // as 404. The page must not take that for an absent service.
    await page.route(MODELS, (route) => {
      const provider = new URL(route.request().url()).searchParams.get("provider") ?? "";
      if (provider === "") {
        return route.fulfill({
          status: 404,
          contentType: "application/json",
          body: JSON.stringify({ error: "service: embedding provider not found: openai" }),
        });
      }
      return route.fallback();
    });
    await gotoEmbeddings(page);

    await expect(page.getByTestId("embeddings-models-error")).toContainText(
      "embedding provider not found",
      { timeout: LOAD_TIMEOUT },
    );
    await expect(page.getByTestId("embeddings-absent")).toHaveCount(0);
    await expect(page.getByTestId("embeddings-form")).toBeVisible();

    await page.getByTestId("embeddings-models-provider").fill("local");
    await page.getByTestId("embeddings-models-refresh").click();
    await expect(page.getByTestId("embeddings-model")).toHaveCount(2);
  });

  webTest("a 404 for a named provider says the provider is unknown", async ({ page }) => {
    await gotoEmbeddings(page);
    await expect(page.getByTestId("embeddings-model")).toHaveCount(2, { timeout: LOAD_TIMEOUT });
    await answer(page, MODELS, 404, "unknown provider");

    await page.getByTestId("embeddings-models-provider").fill("nope");
    await page.getByTestId("embeddings-models-refresh").click();
    await expect(page.getByTestId("embeddings-models-error")).toContainText(
      'Provider "nope" was not found on this server.',
    );
    await expect(page.getByTestId("embeddings-absent")).toHaveCount(0);
  });

  webTest("a 403 names the permission the caller lacks", async ({ page }) => {
    await answer(page, MODELS, 403, "forbidden");
    await answer(page, EMBED, 403, "forbidden");
    await gotoEmbeddings(page);

    await expect(page.getByTestId("embeddings-models-error")).toContainText(
      "Permission denied: this needs embedding:list_models.",
      { timeout: LOAD_TIMEOUT },
    );
    await page.getByTestId("embeddings-texts").fill("secret");
    await page.getByTestId("embeddings-submit").click();
    await expect(page.getByTestId("embeddings-error")).toContainText(
      "Permission denied: this needs embedding:embed.",
    );
    await expect(page.getByTestId("embeddings-result")).toHaveCount(0);
  });

  webTest("a 503 says the provider is unreachable and keeps no result", async ({ page }) => {
    let calls = 0;
    await page.route(EMBED, async (route) => {
      calls++;
      if (calls === 1) return route.fallback();
      return route.fulfill({
        status: 503,
        contentType: "application/json",
        body: JSON.stringify({ error: "provider unreachable" }),
      });
    });
    await gotoEmbeddings(page);

    await page.getByTestId("embeddings-texts").fill("first");
    await page.getByTestId("embeddings-submit").click();
    await expect(page.getByTestId("embeddings-result-text")).toHaveText(["first"]);

    await page.getByTestId("embeddings-texts").fill("second");
    await page.getByTestId("embeddings-submit").click();
    await expect(page.getByTestId("embeddings-error")).toContainText(
      "The embedding provider is unreachable; no results were kept.",
    );
    await expect(page.getByTestId("embeddings-result")).toHaveCount(0);
  });
});

webTest.describe("Embeddings as a delegated admin view (web mode)", () => {
  webTest.use({ webMockState: webState });

  const otherAdminRoutes = [
    "**/admin/topology",
    "**/v1/tenants/list",
    "**/peers",
    "**/v1/rebalance/report",
    "**/users/list**",
    "**/roles/list**",
    "**/groups/list**",
    "**/v1/abac/policies**",
    "**/v1/volume-pools/list",
    "**/certs/list**",
    "**/v1/credentials",
    "**/v1/dek/status**",
    "**/v1/backups/list",
    "**/v1/audit/events**",
  ];

  async function refuseOthers(page: Page): Promise<void> {
    for (const pattern of otherAdminRoutes) await answer(page, pattern, 403, "forbidden");
  }

  webTest("a user who may only list models sees Embeddings", async ({ page }) => {
    await refuseOthers(page);
    await page.goto("/");

    const aside = page.locator("aside");
    await expect(aside.getByText("Embeddings", { exact: true })).toBeVisible({ timeout: LOAD_TIMEOUT });
    await expect(aside.getByText("Users", { exact: true })).toHaveCount(0);
  });

  webTest("a server with no embedding service grants no admin section", async ({ page }) => {
    await refuseOthers(page);
    await answer(page, MODELS, 404, "404 page not found");
    await page.goto("/");

    const aside = page.locator("aside");
    await expect(aside.getByRole("group", { name: "Data", exact: true })).toBeVisible({ timeout: LOAD_TIMEOUT });
    await expect(aside.getByText("Embeddings", { exact: true })).toHaveCount(0);
    await expect(aside.getByText("Users", { exact: true })).toHaveCount(0);
  });

  webTest("an admin on a server with no embedding service still sees Embeddings", async ({ page }) => {
    await answer(page, MODELS, 404, "404 page not found");
    await page.goto("/");

    const aside = page.locator("aside");
    await expect(aside.getByText("Users", { exact: true })).toBeVisible({ timeout: LOAD_TIMEOUT });
    await aside.getByText("Embeddings", { exact: true }).click();
    await expect(page.getByTestId("embeddings-absent")).toBeVisible({ timeout: LOAD_TIMEOUT });
  });
});
