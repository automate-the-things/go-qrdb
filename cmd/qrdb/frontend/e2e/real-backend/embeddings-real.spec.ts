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
 * Operations > Embeddings against a real qrdbd, once per server mode
 * (standalone and raft, ruling 1350).
 *
 * Each mode starts two daemons: one whose --config names a provider backed by
 * the fake OpenAI-compatible server (fixtures/fake-embedding-provider.ts), and
 * one with no `embedding` section. The built web UI (dist/, from
 * `npm run build`) is served on a page-only origin; every request under an API
 * prefix (api-routes.ts) is forwarded to the daemon under test, so the page
 * runs the real RestClient against the real REST handlers and the real
 * pkg/embedding service, cache included.
 */

import { test, expect, type Page } from "@playwright/test";
import { existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "fs";
import { tmpdir } from "os";
import { dirname, extname, join, normalize } from "path";
import { fileURLToPath } from "url";
import { isApiPath } from "../../api-routes.ts";
import { findFreePort, spawnDaemon, stopDaemon, type RunningDaemon } from "./fixtures/daemon.ts";
import {
  FAKE_MODEL,
  fakeVector,
  startFakeEmbeddingProvider,
  type FakeEmbeddingProvider,
} from "./fixtures/fake-embedding-provider.ts";

const __dirname = dirname(fileURLToPath(import.meta.url));
const DIST = join(__dirname, "..", "..", "dist");
const UI_ORIGIN = "http://qrdb-ui.test";
const LOAD_TIMEOUT = 15_000;

const CONTENT_TYPES: Record<string, string> = {
  ".html": "text/html; charset=utf-8",
  ".js": "text/javascript; charset=utf-8",
  ".css": "text/css; charset=utf-8",
  ".svg": "image/svg+xml",
  ".png": "image/png",
  ".ico": "image/x-icon",
  ".json": "application/json",
  ".woff2": "font/woff2",
  ".wasm": "application/wasm",
};

/**
 * Serves dist/ on UI_ORIGIN and forwards API paths to the daemon, so the UI's
 * same-origin built-in profile talks to that daemon.
 */
async function serveUI(page: Page, daemon: RunningDaemon): Promise<void> {
  await page.route(`${UI_ORIGIN}/**`, async (route) => {
    const url = new URL(route.request().url());
    if (isApiPath(url.pathname)) {
      const response = await route.fetch({ url: `${daemon.info.adminUrl}${url.pathname}${url.search}` });
      await route.fulfill({ response });
      return;
    }
    let file = join(DIST, normalize(url.pathname));
    if (!file.startsWith(DIST) || !existsSync(file) || url.pathname === "/") {
      file = join(DIST, "index.html"); // SPA fallback.
    }
    await route.fulfill({
      status: 200,
      contentType: CONTENT_TYPES[extname(file)] ?? "application/octet-stream",
      body: readFileSync(file),
    });
  });
}

async function gotoEmbeddings(page: Page, daemon: RunningDaemon): Promise<void> {
  await serveUI(page, daemon);
  await page.goto(`${UI_ORIGIN}/#/ops/embeddings`);
  await page.getByTestId("embeddings-page").waitFor({ state: "visible", timeout: LOAD_TIMEOUT });
}

function previewOf(v: number[]): string {
  return `[${v.map((x) => x.toFixed(4)).join(", ")}]`;
}

for (const mode of ["standalone", "raft"] as const) {
  test.describe(`Embeddings page (real backend, ${mode})`, () => {
    test.describe.configure({ mode: "serial" });

    let fake: FakeEmbeddingProvider;
    let configDir: string;
    let withProvider: RunningDaemon;
    let without: RunningDaemon;

    test.beforeAll(async () => {
      // A missing bundle fails setup: a skip would drop every real-backend
      // assertion here without a sign. make _test-e2e-real builds it.
      if (!existsSync(join(DIST, "index.html"))) {
        throw new Error(`${DIST}/index.html is missing; run npm run build (make build-frontend) first`);
      }
      fake = await startFakeEmbeddingProvider();
      configDir = mkdtempSync(join(tmpdir(), "qrdb-e2e-embedding-"));
      const configPath = join(configDir, "qrdbd.yaml");
      // Both daemons start at once; each would bind the Noise bootstrap
      // server on the fixed default 63006, so this one takes its own port.
      const noisePort = await findFreePort();
      writeFileSync(
        configPath,
        [
          // A --config file defaults auth and the seal on (sealed window
          // until unseal); the fixture runs auth off, so both go off here.
          "auth:",
          "  enabled: false",
          "seal:",
          "  enabled: false",
          "bootstrap:",
          `  noise_port: ${noisePort}`,
          "embedding:",
          "  default_provider: fake",
          // The cache is off at the default capacity 0; the cache-hit test
          // needs it on.
          "  cache_capacity: 64",
          "  providers:",
          "    - name: fake",
          `      base_url: ${fake.baseUrl}`,
          `      model: ${FAKE_MODEL}`,
          "",
        ].join("\n"),
        { mode: 0o600 },
      );
      [withProvider, without] = await Promise.all([
        spawnDaemon(["--mode", mode, "--config", configPath]),
        spawnDaemon(["--mode", mode]),
      ]);
    });

    test.afterAll(async () => {
      await Promise.all([withProvider && stopDaemon(withProvider), without && stopDaemon(without)]);
      if (fake) await fake.close();
      if (configDir) rmSync(configDir, { recursive: true, force: true });
    });

    test("lists the provider's models", async ({ page }) => {
      await gotoEmbeddings(page, withProvider);

      const models = page.getByTestId("embeddings-model");
      await expect(models).toHaveCount(1, { timeout: LOAD_TIMEOUT });
      await expect(models.first()).toHaveAttribute("data-model", FAKE_MODEL);
    });

    test("embeds text, then answers the same text from the cache", async ({ page }) => {
      const text = `the ${mode} node embeds this`;
      const want = previewOf(fakeVector(text));
      await gotoEmbeddings(page, withProvider);

      const before = fake.embedCalls();
      await page.getByTestId("embeddings-texts").fill(text);
      await page.getByTestId("embeddings-submit").click();

      await expect(page.getByTestId("embeddings-result-preview")).toHaveText([want], {
        timeout: LOAD_TIMEOUT,
      });
      await expect(page.getByTestId("embeddings-result-dims")).toHaveText(["3"]);
      await expect(page.getByTestId("embeddings-result-model")).toHaveText(FAKE_MODEL);
      await expect(page.getByTestId("embeddings-result-cached")).toHaveText("no");
      expect(fake.embedCalls()).toBe(before + 1);

      // The same text again: the server answers from its cache, so the
      // provider sees no call and the page shows cached as the API returns it.
      await page.getByTestId("embeddings-submit").click();
      await expect(page.getByTestId("embeddings-result-cached")).toHaveText("yes", {
        timeout: LOAD_TIMEOUT,
      });
      await expect(page.getByTestId("embeddings-result-preview")).toHaveText([want]);
      expect(fake.embedCalls()).toBe(before + 1);
    });

    test("batch embeds two texts in order", async ({ page }) => {
      const texts = [`${mode} batch one`, `${mode} batch number two`];
      await gotoEmbeddings(page, withProvider);

      await page.getByTestId("embeddings-texts").fill(texts.join("\n"));
      await page.getByTestId("embeddings-batch").click();
      await page.getByTestId("embeddings-submit").click();

      await expect(page.getByTestId("embeddings-result-text")).toHaveText(texts, {
        timeout: LOAD_TIMEOUT,
      });
      await expect(page.getByTestId("embeddings-result-preview")).toHaveText(
        texts.map((t) => previewOf(fakeVector(t))),
      );
    });

    test("a server with no embedding section shows the empty state", async ({ page }) => {
      await gotoEmbeddings(page, without);

      await expect(page.getByTestId("embeddings-absent")).toContainText(
        "No embedding provider is configured",
        { timeout: LOAD_TIMEOUT },
      );
      await expect(page.getByTestId("embeddings-form")).toHaveCount(0);
    });
  });
}
