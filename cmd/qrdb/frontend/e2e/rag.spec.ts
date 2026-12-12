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
 * RAG tab on the desktop (Wails mock): ingest, query, paging, delete, the
 * not-built state and typed errors. A stateful RAGBinding records every call
 * with the database it was scoped to and the snake_case request it received.
 */

import { test, expect, secondLaunchEmbeddedState, injectError, clearError } from "./fixtures/wails-mock.ts";
import type { Page } from "@playwright/test";

const LOAD_TIMEOUT = 10_000;

const ragDbState = {
  ...secondLaunchEmbeddedState,
  databases: [{ name: "rag-db", backend: "pebble", status: "open" }],
};

interface RecordedCall {
  method: string;
  database: unknown;
  req: Record<string, unknown>;
}

interface Seed {
  /** Documents pre-loaded into namespace "default". */
  docs?: number;
  /** When set, every call rejects with this message (the Go stub's error). */
  rejectAll?: string;
  /** When set, AdminBinding.Capabilities reports this as rag (QR-12b). */
  rag?: boolean;
}

/** Installs a stateful RAGBinding over the shared mock's stateless one. */
async function injectRAGBinding(page: Page, seed: Seed = {}): Promise<void> {
  await page.addInitScript((s: Seed) => {
    const w = window as unknown as Record<string, unknown>;
    type Doc = { id: string; namespace: string; chunk_count: number; metadata?: Record<string, string> | undefined };
    const docs: Doc[] = [];
    for (let i = 0; i < (s.docs ?? 0); i++) {
      docs.push({ id: `doc-${String(i).padStart(2, "0")}`, namespace: "default", chunk_count: i + 1 });
    }
    const calls: unknown[] = [];
    w.__RAG_CALLS__ = calls;

    function maybeReject(method: string): void {
      if (s.rejectAll) throw new Error(s.rejectAll);
      const state = w.__QRDB_MOCK_STATE__ as { errors: Record<string, string> } | undefined;
      const msg = state?.errors[`RAGBinding.${method}`];
      if (msg) throw new Error(msg);
    }
    function record(method: string, database: unknown, req: unknown): void {
      calls.push({ method, database, req: JSON.parse(JSON.stringify(req ?? {})) });
    }

    const go = w.go as { main: Record<string, unknown> };
    go.main.RAGBinding = {
      IngestDocument: async (database: unknown, req: unknown) => {
        record("IngestDocument", database, req);
        maybeReject("IngestDocument");
        const r = req as { document_id: string; namespace: string; text: string; metadata?: Record<string, string> | undefined };
        const chunkCount = Math.max(1, Math.ceil(r.text.length / 10));
        docs.push({ id: r.document_id, namespace: r.namespace, chunk_count: chunkCount, metadata: r.metadata });
        return { document_id: r.document_id, chunk_count: chunkCount, namespace: r.namespace };
      },
      Query: async (database: unknown, req: unknown) => {
        record("Query", database, req);
        maybeReject("Query");
        // Deliberately not sorted by score: the page shows the server's order.
        return {
          results: [
            { chunk_text: "second best", score: 0.42, document_id: "doc-b", chunk_index: 3, metadata: { lang: "en" } },
            { chunk_text: "best match", score: 0.91, document_id: "doc-a", chunk_index: 0 },
          ],
        };
      },
      ListDocuments: async (database: unknown, req: unknown) => {
        record("ListDocuments", database, req);
        maybeReject("ListDocuments");
        const r = req as { namespace: string; limit?: number; offset?: number };
        const inNs = docs.filter((d) => d.namespace === r.namespace);
        const off = r.offset ?? 0;
        const lim = r.limit ?? inNs.length;
        return { documents: inNs.slice(off, off + lim), total: inNs.length };
      },
      DeleteDocument: async (database: unknown, req: unknown) => {
        record("DeleteDocument", database, req);
        maybeReject("DeleteDocument");
        const r = req as { document_id: string; namespace: string };
        const i = docs.findIndex((d) => d.id === r.document_id && d.namespace === r.namespace);
        const removed = i >= 0 ? (docs.splice(i, 1)[0]?.chunk_count ?? 0) : 0;
        return { document_id: r.document_id, chunks_removed: removed };
      },
    };
    if (s.rag !== undefined) {
      // The Go binding returns transport.CapabilitiesResponse, whose rag
      // field the server sets on every transport.
      const admin = go.main.AdminBinding as Record<string, unknown>;
      const capabilities = admin.Capabilities as () => Promise<Record<string, unknown>>;
      const rag = s.rag;
      admin.Capabilities = async () => ({ ...(await capabilities()), rag });
    }
  }, seed);
}

async function ragCalls(page: Page, method: string): Promise<RecordedCall[]> {
  const all = await page.evaluate(() => (window as unknown as { __RAG_CALLS__: RecordedCall[] }).__RAG_CALLS__);
  return all.filter((c) => c.method === method);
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

test.describe("RAG tab (desktop)", () => {
  test.use({ mockState: ragDbState });

  test("ingest sends the exact request and the table shows the new document", async ({ page }) => {
    await injectRAGBinding(page);
    await openRAG(page);
    await expect(page.getByTestId("rag-no-documents")).toBeVisible();

    await page.getByTestId("rag-open-ingest").click();
    await expect(page).toHaveURL(/sheet=ingest/);
    await page.getByTestId("rag-ingest-id").fill("guide");
    await page.getByTestId("rag-ingest-text").fill("Quantum-resistant databases keep data safe.");
    await page.getByTestId("rag-ingest-metadata").fill('{"lang":"en"}');
    await page.getByTestId("rag-ingest-chunk-size").fill("64");
    await page.getByTestId("rag-ingest-submit").click();

    await expect(page.getByTestId("rag-documents").getByText("guide", { exact: true })).toBeVisible();
    const ingests = await ragCalls(page, "IngestDocument");
    expect(ingests).toHaveLength(1);
    expect(ingests[0]?.database).toBe("rag-db");
    expect(ingests[0]?.req).toEqual({
      document_id: "guide",
      text: "Quantum-resistant databases keep data safe.",
      namespace: "default",
      metadata: { lang: "en" },
      chunk_size: 64,
    });
    await expect(page).not.toHaveURL(/sheet=ingest/);
  });

  test("a query renders the results in the order received", async ({ page }) => {
    await injectRAGBinding(page, { docs: 2 });
    await openRAG(page);

    await page.getByTestId("rag-query-text").fill("how is data kept safe");
    await page.getByTestId("rag-query-topk").fill("2");
    await page.getByTestId("rag-query-filter").fill('{"lang":"en"}');
    await page.getByTestId("rag-run-query").click();

    const results = page.getByTestId("rag-result");
    await expect(results).toHaveCount(2);
    await expect(results.nth(0).getByTestId("rag-result-document")).toHaveText("doc-b");
    await expect(results.nth(0).getByTestId("rag-result-score")).toHaveText("0.42");
    await expect(results.nth(0).getByTestId("rag-result-chunk")).toHaveText("3");
    await expect(results.nth(0).getByTestId("rag-result-metadata")).toContainText('"lang":"en"');
    await expect(results.nth(1).getByTestId("rag-result-document")).toHaveText("doc-a");
    await expect(results.nth(1).getByTestId("rag-result-text")).toHaveText("best match");

    const queries = await ragCalls(page, "Query");
    expect(queries[0]?.database).toBe("rag-db");
    expect(queries[0]?.req).toEqual({
      query: "how is data kept safe",
      namespace: "default",
      top_k: 2,
      filter: { lang: "en" },
    });
  });

  test("paging sends limit and offset", async ({ page }) => {
    await injectRAGBinding(page, { docs: 30 });
    await openRAG(page);
    await expect(page.getByTestId("rag-total")).toHaveText("total 30");
    await expect(page.getByTestId("rag-page-range")).toHaveText("1–25 of 30");

    await page.getByTestId("rag-next-page").click();
    await expect(page.getByTestId("rag-page-range")).toHaveText("26–30 of 30");
    await expect(page.getByTestId("rag-documents").getByText("doc-29", { exact: true })).toBeVisible();
    await expect(page.getByTestId("rag-next-page")).toBeDisabled();

    const lists = await ragCalls(page, "ListDocuments");
    expect(lists[0]?.req).toEqual({ namespace: "default", limit: 25, offset: 0 });
    expect(lists[lists.length - 1]?.req).toEqual({ namespace: "default", limit: 25, offset: 25 });
  });

  test("switching namespace lists that namespace", async ({ page }) => {
    await injectRAGBinding(page, { docs: 1 });
    await openRAG(page);
    await page.getByTestId("rag-namespace").fill("other");
    await page.getByTestId("rag-load-namespace").click();
    await expect(page.getByTestId("rag-current-namespace")).toHaveText("other");
    await expect(page.getByTestId("rag-no-documents")).toBeVisible();
    const lists = await ragCalls(page, "ListDocuments");
    expect(lists[lists.length - 1]?.req).toEqual({ namespace: "other", limit: 25, offset: 0 });
  });

  test("a server advertising rag shows the RAG tab", async ({ page }) => {
    await injectRAGBinding(page, { docs: 1, rag: true });
    await openRAG(page);
    await expect(page.getByTestId("rag-open-ingest")).toBeVisible();
  });

  test("a server that does not advertise rag hides the RAG tab and never calls RAG", async ({ page }) => {
    await injectRAGBinding(page, { docs: 1, rag: false });
    await page.goto("/");
    await page.locator("aside").getByText("rag-db").click();
    await expect(page.locator(".breadcrumbs").getByText("rag-db", { exact: false })).toBeVisible({
      timeout: LOAD_TIMEOUT,
    });
    await expect(page.getByRole("tab", { name: "Vectors", exact: true })).toBeVisible();
    await expect(page.getByRole("tab", { name: "RAG", exact: true })).toHaveCount(0);
    expect(await ragCalls(page, "ListDocuments")).toHaveLength(0);
  });

  test("a build without RAG shows the not-built state and offers no form", async ({ page }) => {
    await injectRAGBinding(page, { rejectAll: "qrdb: feature disabled: rag" });
    await openRAG(page);
    await expect(page.getByTestId("rag-not-built")).toBeVisible();
    await expect(page.getByTestId("rag-open-ingest")).toHaveCount(0);
    await expect(page.getByTestId("rag-query-text")).toHaveCount(0);
    await expect(page.getByTestId("rag-namespace")).toHaveCount(0);
  });

  test("an ingest error shows a toast and leaves the form filled", async ({ page }) => {
    await injectRAGBinding(page);
    await openRAG(page);
    await injectError(page, "RAGBinding.IngestDocument", "rag: document too large");
    await page.getByTestId("rag-open-ingest").click();
    await page.getByTestId("rag-ingest-id").fill("big");
    await page.getByTestId("rag-ingest-text").fill("lots of text");
    await page.getByTestId("rag-ingest-submit").click();

    await expect(page.getByText("rag: document too large")).toBeVisible({ timeout: 5_000 });
    await expect(page.getByTestId("rag-ingest-id")).toHaveValue("big");
    await expect(page.getByTestId("rag-ingest-text")).toHaveValue("lots of text");
    await expect(page).toHaveURL(/sheet=ingest/);
    await clearError(page, "RAGBinding.IngestDocument");
  });

  test("a query error shows a toast and leaves the query filled", async ({ page }) => {
    await injectRAGBinding(page, { docs: 1 });
    await openRAG(page);
    await injectError(page, "RAGBinding.Query", "namespace not found: default");
    await page.getByTestId("rag-query-text").fill("anything");
    await page.getByTestId("rag-run-query").click();
    await expect(page.getByText("namespace not found: default")).toBeVisible({ timeout: 5_000 });
    await expect(page.getByTestId("rag-query-text")).toHaveValue("anything");
    await expect(page.getByTestId("rag-not-built")).toHaveCount(0);
    await clearError(page, "RAGBinding.Query");
  });

  test("delete asks for confirmation, then sends the call and the document leaves the table", async ({ page }) => {
    await injectRAGBinding(page, { docs: 2 });
    await openRAG(page);
    const table = page.getByTestId("rag-documents");
    await table.getByText("doc-01", { exact: true }).click();
    await expect(page.getByTestId("rag-selected-id")).toHaveText("doc-01");

    await page.getByTestId("rag-delete-document").click();
    const modal = page.locator(".modal-action");
    await expect(modal).toBeVisible();
    expect(await ragCalls(page, "DeleteDocument")).toHaveLength(0);

    await modal.getByRole("button", { name: "Cancel" }).click();
    expect(await ragCalls(page, "DeleteDocument")).toHaveLength(0);

    await page.getByTestId("rag-delete-document").click();
    await page.locator(".modal-action").getByRole("button", { name: "Delete" }).click();
    await expect(table.getByText("doc-01", { exact: true })).toHaveCount(0);
    await expect(table.getByText("doc-00", { exact: true })).toBeVisible();

    const deletes = await ragCalls(page, "DeleteDocument");
    expect(deletes).toHaveLength(1);
    expect(deletes[0]?.database).toBe("rag-db");
    expect(deletes[0]?.req).toEqual({ document_id: "doc-01", namespace: "default" });
  });
});
