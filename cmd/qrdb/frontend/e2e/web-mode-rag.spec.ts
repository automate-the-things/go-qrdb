/**
 * Copyright 2026 Jeremy Hahn
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 *
 * RAG tab in the browser (RestClient). The /v1/rag/* routes are mocked with
 * page.route(): the tests assert the exact snake_case wire requests, the
 * order query results render in, server paging, the not-configured state a
 * 404 on the documents route produces, and the typed toast a 413 produces.
 */

import type { Page, Route } from "@playwright/test";
import { webTest as test, expect, type WebMockState } from "./fixtures/web-mode-mock.ts";

const LOAD_TIMEOUT = 15_000;

const webState: WebMockState = {
  sealStatus: {
    sealed: false,
    initialized: true,
    strategy: "none",
    hardware_backed: false,
    initialized_at: "2026-01-01T00:00:00Z",
  },
  databases: [{ name: "rag-db", backend: "pebble", status: "open" }],
};

interface WireDoc {
  id: string;
  namespace: string;
  chunk_count: number;
  metadata?: Record<string, string> | undefined;
}

interface RAGMockOptions {
  /** Documents pre-loaded into namespace "default". */
  docs?: number;
  /** Status the documents route answers with; 404 = RAG routes unregistered. */
  listStatus?: number;
  /** Status the ingest route answers with when >= 400. */
  ingestStatus?: number;
}

interface Captured {
  ingests: Record<string, unknown>[];
  queries: Record<string, unknown>[];
  lists: URLSearchParams[];
}

function json(route: Route, status: number, body: unknown): Promise<void> {
  return route.fulfill({ status, contentType: "application/json", body: JSON.stringify(body) });
}

async function mockRAG(page: Page, opts: RAGMockOptions = {}): Promise<Captured> {
  const captured: Captured = { ingests: [], queries: [], lists: [] };
  const docs: WireDoc[] = [];
  for (let i = 0; i < (opts.docs ?? 0); i++) {
    docs.push({ id: `doc-${String(i).padStart(2, "0")}`, namespace: "default", chunk_count: i + 1 });
  }

  // The database workspace opens on the KV explorer before the RAG tab.
  await page.route("**/kv/scan**", (route) => json(route, 200, { kvs: [], more: false }));
  await page.route("**/kv/revision**", (route) => json(route, 200, { revision: 1 }));

  await page.route("**/v1/rag/documents**", (route) => {
    const url = new URL(route.request().url());
    if (url.pathname !== "/v1/rag/documents") return route.fallback();
    captured.lists.push(url.searchParams);
    if (opts.listStatus && opts.listStatus >= 400) {
      return route.fulfill({ status: opts.listStatus, contentType: "text/plain", body: "404 page not found" });
    }
    const ns = url.searchParams.get("namespace") ?? "";
    const inNs = docs.filter((d) => d.namespace === ns);
    const offset = Number(url.searchParams.get("offset") ?? "0");
    const limit = Number(url.searchParams.get("limit") ?? String(inNs.length));
    return json(route, 200, { documents: inNs.slice(offset, offset + limit), total: inNs.length });
  });

  await page.route("**/v1/rag/ingest", (route) => {
    const body = route.request().postDataJSON() as Record<string, unknown>;
    captured.ingests.push(body);
    if (opts.ingestStatus && opts.ingestStatus >= 400) {
      return json(route, opts.ingestStatus, { error: "document exceeds the size limit" });
    }
    const text = String(body.text ?? "");
    const chunkCount = Math.max(1, Math.ceil(text.length / 10));
    docs.push({
      id: String(body.document_id),
      namespace: String(body.namespace),
      chunk_count: chunkCount,
      metadata: body.metadata as Record<string, string> | undefined,
    });
    return json(route, 200, { document_id: body.document_id, chunk_count: chunkCount, namespace: body.namespace });
  });

  await page.route("**/v1/rag/query", (route) => {
    captured.queries.push(route.request().postDataJSON() as Record<string, unknown>);
    // Deliberately not sorted by score: the page shows the server's order.
    return json(route, 200, {
      results: [
        { chunk_text: "second best", score: 0.42, document_id: "doc-b", chunk_index: 3, metadata: { lang: "en" } },
        { chunk_text: "best match", score: 0.91, document_id: "doc-a", chunk_index: 0 },
      ],
    });
  });

  return captured;
}

async function openRAG(page: Page): Promise<void> {
  await page.goto("/");
  await page.locator("aside").getByText("rag-db").click();
  await expect(page.locator(".breadcrumbs").getByText("rag-db", { exact: false })).toBeVisible({
    timeout: LOAD_TIMEOUT,
  });
  await page.getByRole("tab", { name: "RAG", exact: true }).click();
  await expect(page.getByTestId("rag-view")).toBeVisible({ timeout: LOAD_TIMEOUT });
}

test.describe("RAG tab (web)", () => {
  test.use({ webMockState: webState });

  test("ingest POSTs the exact snake_case body and the table shows the new document", async ({ page }) => {
    const captured = await mockRAG(page);
    await openRAG(page);
    await expect(page.getByTestId("rag-no-documents")).toBeVisible();

    await page.getByTestId("rag-open-ingest").click();
    await page.getByTestId("rag-ingest-id").fill("guide");
    await page.getByTestId("rag-ingest-text").fill("Quantum-resistant databases keep data safe.");
    await page.getByTestId("rag-ingest-metadata").fill('{"lang":"en"}');
    await page.getByTestId("rag-ingest-chunk-size").fill("64");
    await page.getByTestId("rag-ingest-submit").click();

    await expect(page.getByTestId("rag-documents").getByText("guide", { exact: true })).toBeVisible();
    expect(captured.ingests).toEqual([
      {
        document_id: "guide",
        text: "Quantum-resistant databases keep data safe.",
        namespace: "default",
        metadata: { lang: "en" },
        chunk_size: 64,
      },
    ]);
  });

  test("a query POSTs the exact body and renders results in the order received", async ({ page }) => {
    const captured = await mockRAG(page, { docs: 2 });
    await openRAG(page);

    await page.getByTestId("rag-query-text").fill("how is data kept safe");
    await page.getByTestId("rag-query-topk").fill("2");
    await page.getByTestId("rag-query-filter").fill('{"lang":"en"}');
    await page.getByTestId("rag-run-query").click();

    const results = page.getByTestId("rag-result");
    await expect(results).toHaveCount(2);
    await expect(results.nth(0).getByTestId("rag-result-document")).toHaveText("doc-b");
    await expect(results.nth(0).getByTestId("rag-result-score")).toHaveText("0.42");
    await expect(results.nth(1).getByTestId("rag-result-document")).toHaveText("doc-a");
    expect(captured.queries).toEqual([
      { query: "how is data kept safe", namespace: "default", top_k: 2, filter: { lang: "en" } },
    ]);
  });

  test("paging GETs the documents route with limit and offset", async ({ page }) => {
    const captured = await mockRAG(page, { docs: 30 });
    await openRAG(page);
    await expect(page.getByTestId("rag-total")).toHaveText("total 30");
    await expect(page.getByTestId("rag-page-range")).toHaveText("1–25 of 30");

    await page.getByTestId("rag-next-page").click();
    await expect(page.getByTestId("rag-page-range")).toHaveText("26–30 of 30");
    await expect(page.getByTestId("rag-documents").getByText("doc-29", { exact: true })).toBeVisible();

    const first = captured.lists[0];
    const last = captured.lists[captured.lists.length - 1];
    expect([first?.get("namespace"), first?.get("limit"), first?.get("offset")]).toEqual(["default", "25", "0"]);
    expect([last?.get("namespace"), last?.get("limit"), last?.get("offset")]).toEqual(["default", "25", "25"]);
  });

  test("a 404 on the documents route shows the not-configured state and offers no form", async ({ page }) => {
    await mockRAG(page, { listStatus: 404 });
    await openRAG(page);
    await expect(page.getByTestId("rag-not-configured")).toBeVisible();
    await expect(page.getByTestId("rag-open-ingest")).toHaveCount(0);
    await expect(page.getByTestId("rag-query-text")).toHaveCount(0);
  });

  test("a 413 on ingest shows the document-too-large toast and leaves the form filled", async ({ page }) => {
    await mockRAG(page, { ingestStatus: 413 });
    await openRAG(page);
    await page.getByTestId("rag-open-ingest").click();
    await page.getByTestId("rag-ingest-id").fill("big");
    await page.getByTestId("rag-ingest-text").fill("lots of text");
    await page.getByTestId("rag-ingest-submit").click();

    await expect(page.getByText(/Document too large:/)).toBeVisible({ timeout: 5_000 });
    await expect(page.getByTestId("rag-ingest-id")).toHaveValue("big");
    await expect(page.getByTestId("rag-ingest-text")).toHaveValue("lots of text");
    await expect(page.getByTestId("rag-documents").getByText("big", { exact: true })).toHaveCount(0);
  });
});
