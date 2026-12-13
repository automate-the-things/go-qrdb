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
 * RAG over the real REST wire (row 1885 slice 4). The daemon is the production
 * qrdbd with one embedding provider configured: a loopback stub that answers
 * the OpenAI embeddings route (fixtures/embedding-stub.ts). Everything between
 * the SDK and the provider (handlers, RAG service, vector store) is real.
 */

import { test, expect } from "./fixtures/daemon.ts";
import { RestClient } from "../../../../../sdk/typescript/src/rest.js";
import { RAGDocumentNotFoundError } from "../../../../../sdk/typescript/src/errors.js";
import type { RAGClient } from "../../../../../sdk/typescript/src/interfaces.js";

// The daemon serves a self-signed certificate; the sibling sdk-wire specs do the same.
process.env["NODE_TLS_REJECT_UNAUTHORIZED"] = "0";

async function connect(adminUrl: string): Promise<RestClient> {
  const client = new RestClient(adminUrl);
  await client.connection.connect(adminUrl);
  return client;
}

function ragOf(client: RestClient, database: string): RAGClient {
  const r = client.databaseScoped(database).rag;
  if (!r) throw new Error("rag client unavailable");
  return r;
}

const DOC_TEXT =
  "Quantum-resistant databases keep data safe against future attackers. " +
  "Lattice-based key encapsulation protects every session key.";

test.describe("RAG over the real REST wire", () => {
  test("ingest, list and query a document in one database", async ({ ragDaemon }) => {
    const client = await connect(ragDaemon.adminUrl);
    const dbA = `rag-a-${Date.now()}`;
    await client.database.create({ name: dbA, backend: "memory" });
    const rag = ragOf(client, dbA);

    const ingested = await rag.ingestDocument({
      documentId: "guide",
      text: DOC_TEXT,
      namespace: "docs",
      metadata: { lang: "en" },
    });
    expect(ingested.documentId).toBe("guide");
    expect(ingested.chunkCount).toBeGreaterThan(0);

    const other = await rag.ingestDocument({
      documentId: "recipe",
      text: "Whisk eggs with sugar, fold in flour, bake twenty minutes.",
      namespace: "docs",
    });
    expect(other.chunkCount).toBeGreaterThan(0);

    const listed = await rag.listDocuments({ namespace: "docs" });
    expect(listed.total).toBe(2);
    expect(listed.documents.map((d) => d.id).sort()).toEqual(["guide", "recipe"]);
    const guide = listed.documents.find((d) => d.id === "guide");
    expect(guide?.chunkCount).toBe(ingested.chunkCount);

    // The stub's vectors are byte histograms, so the document's own text is
    // nearest to itself.
    const found = await rag.query({ query: DOC_TEXT, namespace: "docs", topK: 2 });
    expect(found.results.length).toBeGreaterThan(0);
    expect(found.results[0]?.documentId).toBe("guide");
    expect(found.results[0]?.chunkText.length).toBeGreaterThan(0);
  });

  // The vector search answers a namespace this node has no index for with an
  // empty result, not an error: "namespace not available on this node yet,
  // returning empty results" (pkg/service/vector.go, vectorService.SearchSimilar).
  test("a query on an unknown namespace returns no results", async ({ ragDaemon }) => {
    const client = await connect(ragDaemon.adminUrl);
    const db = `rag-ns-${Date.now()}`;
    await client.database.create({ name: db, backend: "memory" });
    const got = await ragOf(client, db).query({ query: "anything", namespace: "no-such-namespace" });
    expect(got.results).toEqual([]);
  });

  // #2016 end to end: the REST client sends the database header, so a scoped
  // list in database B never reads database A's namespace.
  test("a document ingested in database A is not listed in database B (#2016)", async ({ ragDaemon }) => {
    const client = await connect(ragDaemon.adminUrl);
    const stamp = Date.now();
    const dbA = `rag-iso-a-${stamp}`;
    const dbB = `rag-iso-b-${stamp}`;
    await client.database.create({ name: dbA, backend: "memory" });
    await client.database.create({ name: dbB, backend: "memory" });
    await ragOf(client, dbA).ingestDocument({ documentId: "only-in-a", text: DOC_TEXT, namespace: "docs" });
    const inB = await ragOf(client, dbB).listDocuments({ namespace: "docs" });
    expect(inB.documents.map((d) => d.id)).not.toContain("only-in-a");
  });

  // Ruling 1888, QR-12a (a): delete is POST /v1/rag/documents/delete with the
  // JSON body docs/rag/api.md specifies, and the real handler reads that body.
  test("delete removes the document and returns chunks_removed; a second delete is not found", async ({
    ragDaemon,
  }) => {
    const client = await connect(ragDaemon.adminUrl);
    const db = `rag-del-${Date.now()}`;
    await client.database.create({ name: db, backend: "memory" });
    const rag = ragOf(client, db);

    const ingested = await rag.ingestDocument({ documentId: "guide", text: DOC_TEXT, namespace: "docs" });
    await rag.ingestDocument({
      documentId: "recipe",
      text: "Whisk eggs with sugar, fold in flour, bake twenty minutes.",
      namespace: "docs",
    });

    const deleted = await rag.deleteDocument({ documentId: "guide", namespace: "docs" });
    expect(deleted.documentId).toBe("guide");
    expect(deleted.chunksRemoved).toBe(ingested.chunkCount);

    const listed = await rag.listDocuments({ namespace: "docs" });
    expect(listed.documents.map((d) => d.id)).toEqual(["recipe"]);
    expect(listed.total).toBe(1);

    const found = await rag.query({ query: DOC_TEXT, namespace: "docs", topK: 5 });
    expect(found.results.map((r) => r.documentId)).not.toContain("guide");

    await expect(rag.deleteDocument({ documentId: "guide", namespace: "docs" })).rejects.toBeInstanceOf(
      RAGDocumentNotFoundError,
    );
  });
});
