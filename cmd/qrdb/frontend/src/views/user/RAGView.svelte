<!--
  Copyright 2026 Jeremy Hahn

  Licensed under the Apache License, Version 2.0 (the "License");
  you may not use this file except in compliance with the License.
  You may obtain a copy of the License at

      http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing, software
  distributed under the License is distributed on an "AS IS" BASIS,
  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
  See the License for the specific language governing permissions and
  limitations under the License.

  RAG (#/db/<name>/rag): a namespace's documents, page by page; ingest
  (?sheet=ingest); a semantic query whose ranked chunks are shown in the
  server's order; delete behind a confirmation. Every call goes through the
  database-scoped client the workspace passes in.
-->
<script lang="ts">
  import { untrack } from "svelte";
  import {
    DocumentTooLargeError,
    FeatureDisabledError,
    NamespaceNotFoundError,
    NotImplementedError,
    RAGIngestError,
    TransportError,
  } from "@qrdb/sdk";
  import type {
    Client,
    RAGDocumentInfo,
    RAGIngestRequest,
    RAGQueryRequest,
    RAGQueryResult,
  } from "@qrdb/sdk";
  import type { Column, RowClickEvent } from "../../components/core/DataTable/types.ts";
  import { showToast } from "../../stores/toast.svelte.ts";
  import { closeSheet, openSheet, routerStore } from "../../lib/router/router.svelte.ts";
  import PageHeader from "../../components/PageHeader.svelte";
  import EmptyState from "../../components/EmptyState.svelte";
  import DataTable from "../../components/core/DataTable/DataTable.svelte";
  import SlidePanel from "../../components/core/SlidePanel.svelte";
  import ConfirmModal from "../../components/ConfirmModal.svelte";
  import { BookOpen, FileText, Plus, RefreshCw, Search, Trash2 } from "@lucide/svelte";

  let { client }: { client: Client } = $props();

  const accent = "var(--series-2)";
  const PAGE_SIZE = 25;

  /** Why the page offers no forms: RAG absent from the server or the build. */
  type Unavailable = "" | "not-configured" | "not-built";

  let namespaceInput = $state("default");
  let namespace = $state("default");
  let unavailable = $state<Unavailable>("");

  let documents = $state<RAGDocumentInfo[]>([]);
  let total = $state(0);
  let offset = $state(0);
  let loading = $state(false);
  let listed = $state(false);
  let selectedDoc = $state<RAGDocumentInfo | null>(null);

  // A response applies only while its generation is current: switching the
  // database or the namespace bumps it, so a late answer is dropped.
  let generation = 0;

  // Ingest form.
  let ingestId = $state("");
  let ingestText = $state("");
  let ingestMetadata = $state("");
  let ingestModel = $state("");
  let ingestProvider = $state("");
  let ingestStrategy = $state("");
  let ingestChunkSize = $state("");
  let ingestChunkOverlap = $state("");
  let ingesting = $state(false);

  // Query form.
  let queryText = $state("");
  let queryTopK = $state("5");
  let queryFilter = $state("");
  let querying = $state(false);
  let queryResults = $state<RAGQueryResult[] | null>(null);

  let confirmDelete = $state(false);

  const ingestOpen = $derived(routerStore.sheet === "ingest");

  const columns: Column<RAGDocumentInfo>[] = [
    { id: "id", header: "Document", accessor: "id" },
    { id: "chunkCount", header: "Chunks", accessor: "chunkCount", align: "right", width: "120px" },
    {
      id: "metadata",
      header: "Metadata",
      accessor: (row) => row.metadata,
      sortable: false,
      render: (value) =>
        value && Object.keys(value as object).length > 0 ? JSON.stringify(value) : "",
    },
  ];

  /** The page's reading of an error: unavailable, or a toast naming it. */
  function classify(err: unknown): Unavailable {
    if (err instanceof NotImplementedError) return "not-configured";
    if (err instanceof FeatureDisabledError) return "not-built";
    // Desktop bindings reject with the Go error's text.
    if (err instanceof Error && /feature disabled: rag/i.test(err.message)) return "not-built";
    return "";
  }

  function errorText(err: unknown): string {
    if (err instanceof DocumentTooLargeError) return `Document too large: ${err.reason}`;
    if (err instanceof RAGIngestError) return `Ingest refused: ${err.reason}`;
    if (err instanceof NamespaceNotFoundError) return `No such namespace "${err.namespace}".`;
    if (err instanceof TransportError && err.statusCode === 403) {
      return `Permission denied: ${err.message}`;
    }
    if (err instanceof TransportError && err.statusCode === 503) {
      return `Database sealed or closed: ${err.message}`;
    }
    return err instanceof Error ? err.message : String(err);
  }

  /** Reports err; returns true when it marked RAG unavailable. */
  function report(err: unknown): boolean {
    const kind = classify(err);
    if (kind !== "") {
      unavailable = kind;
      return true;
    }
    showToast("error", errorText(err));
    return false;
  }

  function parseObject(text: string, what: string): Record<string, string> | null | undefined {
    if (text.trim() === "") return undefined;
    try {
      const v: unknown = JSON.parse(text);
      if (v !== null && typeof v === "object" && !Array.isArray(v)) {
        return v as Record<string, string>;
      }
    } catch {
      // fall through
    }
    showToast("warning", `${what} must be a JSON object.`);
    return null;
  }

  function parseCount(text: string, what: string): number | null | undefined {
    if (text.trim() === "") return undefined;
    const n = Number(text);
    if (!Number.isSafeInteger(n) || n < 0) {
      showToast("warning", `${what} must be a whole number.`);
      return null;
    }
    return n;
  }

  async function loadDocuments(): Promise<void> {
    const rag = client.rag;
    if (!rag) {
      unavailable = "not-configured";
      return;
    }
    const gen = generation;
    loading = true;
    try {
      const resp = await rag.listDocuments({ namespace, limit: PAGE_SIZE, offset });
      if (gen !== generation) return;
      documents = [...resp.documents];
      total = resp.total;
      listed = true;
      unavailable = "";
    } catch (err) {
      if (gen !== generation) return;
      report(err);
    } finally {
      if (gen === generation) loading = false;
    }
  }

  function switchNamespace(): void {
    const next = namespaceInput.trim();
    if (next === "") {
      showToast("warning", "Namespace is required.");
      return;
    }
    generation++;
    namespace = next;
    offset = 0;
    documents = [];
    total = 0;
    listed = false;
    selectedDoc = null;
    queryResults = null;
    loading = false;
    void loadDocuments();
  }

  // A new database (the workspace passes a new scoped client) starts over.
  $effect(() => {
    void client;
    untrack(() => {
      generation++;
      documents = [];
      total = 0;
      offset = 0;
      listed = false;
      selectedDoc = null;
      queryResults = null;
      unavailable = "";
      loading = false;
      void loadDocuments();
    });
  });

  function page(delta: number): void {
    const next = offset + delta * PAGE_SIZE;
    if (next < 0 || (delta > 0 && next >= total)) return;
    generation++;
    offset = next;
    selectedDoc = null;
    loading = false;
    void loadDocuments();
  }

  async function ingest(): Promise<void> {
    const rag = client.rag;
    if (!rag) {
      unavailable = "not-configured";
      return;
    }
    if (ingestId.trim() === "" || ingestText === "") {
      showToast("warning", "Document ID and text are required.");
      return;
    }
    const metadata = parseObject(ingestMetadata, "Metadata");
    const chunkSize = parseCount(ingestChunkSize, "Chunk size");
    const chunkOverlap = parseCount(ingestChunkOverlap, "Chunk overlap");
    if (metadata === null || chunkSize === null || chunkOverlap === null) return;

    const req: RAGIngestRequest = {
      documentId: ingestId.trim(),
      text: ingestText,
      namespace,
      ...(metadata !== undefined ? { metadata } : {}),
      ...(ingestModel.trim() !== "" ? { model: ingestModel.trim() } : {}),
      ...(ingestProvider.trim() !== "" ? { provider: ingestProvider.trim() } : {}),
      ...(ingestStrategy.trim() !== "" ? { chunkStrategy: ingestStrategy.trim() } : {}),
      ...(chunkSize !== undefined ? { chunkSize } : {}),
      ...(chunkOverlap !== undefined ? { chunkOverlap } : {}),
    };

    const gen = generation;
    ingesting = true;
    try {
      const resp = await rag.ingestDocument(req);
      if (gen !== generation) return;
      showToast(
        "success",
        `Document "${resp.documentId}" ingested: ${resp.chunkCount} chunk${resp.chunkCount === 1 ? "" : "s"}.`,
      );
      ingestId = "";
      ingestText = "";
      ingestMetadata = "";
      closeSheet();
      await loadDocuments();
    } catch (err) {
      if (gen !== generation) return;
      report(err);
    } finally {
      ingesting = false;
    }
  }

  async function runQuery(): Promise<void> {
    const rag = client.rag;
    if (!rag) {
      unavailable = "not-configured";
      return;
    }
    if (queryText.trim() === "") {
      showToast("warning", "Query text is required.");
      return;
    }
    const topK = parseCount(queryTopK, "Top K");
    const filter = parseObject(queryFilter, "Filter");
    if (topK === null || filter === null) return;

    const req: RAGQueryRequest = {
      query: queryText,
      namespace,
      ...(topK !== undefined ? { topK } : {}),
      ...(filter !== undefined ? { filter } : {}),
    };

    const gen = generation;
    querying = true;
    try {
      const resp = await rag.query(req);
      if (gen !== generation) return;
      queryResults = [...resp.results];
    } catch (err) {
      if (gen !== generation) return;
      report(err);
    } finally {
      querying = false;
    }
  }

  async function deleteSelected(): Promise<void> {
    confirmDelete = false;
    const rag = client.rag;
    const doc = selectedDoc;
    if (!rag || !doc) return;
    const gen = generation;
    try {
      const resp = await rag.deleteDocument({ documentId: doc.id, namespace });
      if (gen !== generation) return;
      showToast("success", `Document "${resp.documentId}" deleted (${resp.chunksRemoved} chunks).`);
      selectedDoc = null;
      if (offset > 0 && documents.length === 1) offset = Math.max(0, offset - PAGE_SIZE);
      await loadDocuments();
    } catch (err) {
      if (gen !== generation) return;
      // Delete is never read as "not configured": over REST it is not yet
      // wired (row rag, owner question), and the page says so as a toast.
      showToast("error", errorText(err));
    }
  }

  function onRowClick(event: RowClickEvent<RAGDocumentInfo>): void {
    selectedDoc = event.row;
  }
</script>

<div class="flex flex-col gap-6" data-testid="rag-view">
  <PageHeader
    title="RAG"
    description="Ingest documents and run semantic queries over their chunks."
    accentColor={accent}
  >
    {#snippet actions()}
      {#if unavailable === ""}
        <button
          class="btn btn-primary btn-sm gap-1"
          data-testid="rag-open-ingest"
          onclick={() => openSheet("ingest")}
        >
          <Plus class="h-4 w-4" /> Ingest
        </button>
      {/if}
    {/snippet}
  </PageHeader>

  {#if unavailable === "not-configured"}
    <div data-testid="rag-not-configured">
      <EmptyState
        icon={BookOpen}
        title="RAG is not configured"
        description="This server has no RAG service. Configure an embedding provider on the server to use this page."
      />
    </div>
  {:else if unavailable === "not-built"}
    <div data-testid="rag-not-built">
      <EmptyState
        icon={BookOpen}
        title="RAG is not available in this build"
        description="This build of qrdb was made without vector support, which RAG needs."
      />
    </div>
  {:else}
    <form
      class="flex items-end gap-2"
      onsubmit={(e) => {
        e.preventDefault();
        switchNamespace();
      }}
    >
      <label class="form-control w-64">
        <div class="label"><span class="label-text">Namespace</span></div>
        <input
          class="input input-bordered input-sm"
          aria-label="Namespace"
          data-testid="rag-namespace"
          bind:value={namespaceInput}
        />
      </label>
      <button class="btn btn-sm" type="submit" data-testid="rag-load-namespace">
        <RefreshCw class="h-4 w-4" /> Load
      </button>
    </form>

    <section class="flex flex-col gap-2" aria-label="Documents">
      <div class="flex items-center justify-between">
        <h3 class="text-sm font-semibold">
          Documents in <span data-testid="rag-current-namespace">{namespace}</span>
        </h3>
        <span class="text-base-content/60 text-xs" data-testid="rag-total">total {total}</span>
      </div>

      {#if listed && total === 0 && documents.length === 0}
        <div data-testid="rag-no-documents">
          <EmptyState
            icon={FileText}
            title="No documents"
            description="Ingest a document into this namespace to get started."
            actionLabel="Ingest a document"
            onaction={() => openSheet("ingest")}
          />
        </div>
      {:else}
        <div data-testid="rag-documents">
          <DataTable
            data={documents}
            {columns}
            {loading}
            rowKey="id"
            emptyMessage="No documents"
            compact={true}
            striped={true}
            pageSize={-1}
            pageSizeOptions={[-1]}
            onrowclick={onRowClick}
          />
        </div>
        <div class="flex items-center justify-between">
          <span class="text-base-content/60 text-xs" data-testid="rag-page-range">
            {documents.length === 0 ? 0 : offset + 1}–{offset + documents.length} of {total}
          </span>
          <div class="join">
            <button
              class="btn btn-sm join-item"
              data-testid="rag-prev-page"
              disabled={offset === 0 || loading}
              onclick={() => page(-1)}>Previous</button
            >
            <button
              class="btn btn-sm join-item"
              data-testid="rag-next-page"
              disabled={offset + PAGE_SIZE >= total || loading}
              onclick={() => page(1)}>Next</button
            >
          </div>
        </div>
      {/if}

      {#if selectedDoc}
        <div class="surface-panel flex items-center justify-between rounded-lg p-3 text-sm" data-testid="rag-selected">
          <span>
            Selected: <span class="font-semibold" data-testid="rag-selected-id">{selectedDoc.id}</span>
            ({selectedDoc.chunkCount} chunks)
          </span>
          <button
            class="btn btn-error btn-sm gap-1"
            data-testid="rag-delete-document"
            onclick={() => (confirmDelete = true)}
          >
            <Trash2 class="h-4 w-4" /> Delete
          </button>
        </div>
      {/if}
    </section>

    <section class="surface-panel flex flex-col gap-3 rounded-lg p-4" aria-label="Query">
      <h3 class="text-sm font-semibold">Query</h3>
      <form
        class="flex flex-col gap-3"
        onsubmit={(e) => {
          e.preventDefault();
          void runQuery();
        }}
      >
        <label class="form-control w-full">
          <div class="label"><span class="label-text">Query text</span></div>
          <input
            class="input input-bordered input-sm w-full"
            aria-label="Query text"
            data-testid="rag-query-text"
            bind:value={queryText}
          />
        </label>
        <div class="flex gap-3">
          <label class="form-control w-32">
            <div class="label"><span class="label-text">Top K</span></div>
            <input
              class="input input-bordered input-sm"
              aria-label="Top K"
              data-testid="rag-query-topk"
              inputmode="numeric"
              bind:value={queryTopK}
            />
          </label>
          <label class="form-control flex-1">
            <div class="label"><span class="label-text">Metadata filter (JSON, optional)</span></div>
            <input
              class="input input-bordered input-sm font-mono"
              aria-label="Metadata filter"
              data-testid="rag-query-filter"
              bind:value={queryFilter}
            />
          </label>
        </div>
        <div>
          <button class="btn btn-primary btn-sm gap-1" type="submit" data-testid="rag-run-query" disabled={querying}>
            <Search class="h-4 w-4" /> Run query
          </button>
        </div>
      </form>

      {#if queryResults !== null}
        {#if queryResults.length === 0}
          <div data-testid="rag-no-results">
            <EmptyState icon={Search} title="No results" description="No chunk in this namespace matched the query." />
          </div>
        {:else}
          <ol class="flex flex-col gap-2" data-testid="rag-results">
            {#each queryResults as r, i (i)}
              <li class="border-base-300 rounded-lg border p-3 text-sm" data-testid="rag-result">
                <div class="text-base-content/60 flex flex-wrap gap-4 text-xs">
                  <span>Score <span class="font-mono" data-testid="rag-result-score">{r.score}</span></span>
                  <span>Document <span class="font-semibold" data-testid="rag-result-document">{r.documentId}</span></span>
                  <span>Chunk <span data-testid="rag-result-chunk">{r.chunkIndex}</span></span>
                </div>
                <p class="mt-2 whitespace-pre-wrap" data-testid="rag-result-text">{r.chunkText}</p>
                {#if r.metadata && Object.keys(r.metadata).length > 0}
                  <pre class="text-base-content/60 mt-2 text-xs" data-testid="rag-result-metadata">{JSON.stringify(r.metadata)}</pre>
                {/if}
              </li>
            {/each}
          </ol>
        {/if}
      {/if}
    </section>
  {/if}
</div>

<SlidePanel open={ingestOpen && unavailable === ""} title="Ingest document" width={480} onclose={closeSheet}>
  {#snippet children()}
    <form
      class="flex flex-col gap-4"
      id="rag-ingest-form"
      data-testid="rag-ingest-form"
      onsubmit={(e) => {
        e.preventDefault();
        void ingest();
      }}
    >
      <div class="text-base-content/60 text-xs">
        Namespace: <span class="text-base-content font-semibold">{namespace}</span>
      </div>
      <label class="form-control w-full">
        <div class="label"><span class="label-text">Document ID</span></div>
        <input class="input input-bordered input-sm" aria-label="Document ID" data-testid="rag-ingest-id" bind:value={ingestId} />
      </label>
      <label class="form-control w-full">
        <div class="label"><span class="label-text">Text</span></div>
        <textarea
          class="textarea textarea-bordered h-40 w-full text-sm"
          aria-label="Document text"
          data-testid="rag-ingest-text"
          bind:value={ingestText}
        ></textarea>
      </label>
      <label class="form-control w-full">
        <div class="label"><span class="label-text">Metadata (JSON, optional)</span></div>
        <input
          class="input input-bordered input-sm font-mono"
          aria-label="Metadata"
          data-testid="rag-ingest-metadata"
          bind:value={ingestMetadata}
        />
      </label>
      <div class="grid grid-cols-2 gap-3">
        <label class="form-control">
          <div class="label"><span class="label-text">Chunk strategy</span></div>
          <input class="input input-bordered input-sm" aria-label="Chunk strategy" data-testid="rag-ingest-strategy" bind:value={ingestStrategy} />
        </label>
        <label class="form-control">
          <div class="label"><span class="label-text">Chunk size</span></div>
          <input class="input input-bordered input-sm" aria-label="Chunk size" inputmode="numeric" data-testid="rag-ingest-chunk-size" bind:value={ingestChunkSize} />
        </label>
        <label class="form-control">
          <div class="label"><span class="label-text">Chunk overlap</span></div>
          <input class="input input-bordered input-sm" aria-label="Chunk overlap" inputmode="numeric" data-testid="rag-ingest-chunk-overlap" bind:value={ingestChunkOverlap} />
        </label>
        <label class="form-control">
          <div class="label"><span class="label-text">Model</span></div>
          <input class="input input-bordered input-sm" aria-label="Model" data-testid="rag-ingest-model" bind:value={ingestModel} />
        </label>
        <label class="form-control">
          <div class="label"><span class="label-text">Provider</span></div>
          <input class="input input-bordered input-sm" aria-label="Provider" data-testid="rag-ingest-provider" bind:value={ingestProvider} />
        </label>
      </div>
    </form>
  {/snippet}
  {#snippet footer()}
    <div class="flex justify-end gap-2">
      <button class="btn btn-ghost btn-sm" onclick={closeSheet}>Cancel</button>
      <button
        class="btn btn-primary btn-sm"
        type="submit"
        form="rag-ingest-form"
        data-testid="rag-ingest-submit"
        disabled={ingesting}>Ingest</button
      >
    </div>
  {/snippet}
</SlidePanel>

<ConfirmModal
  open={confirmDelete}
  title="Delete document"
  message={`Delete document "${selectedDoc?.id ?? ""}" and all its chunks from namespace "${namespace}"?`}
  confirmLabel="Delete"
  onconfirm={() => void deleteSelected()}
  oncancel={() => (confirmDelete = false)}
/>
