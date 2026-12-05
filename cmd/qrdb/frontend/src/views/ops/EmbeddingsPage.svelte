<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  Operations > Embeddings (#/ops/embeddings): the models each configured
  embedding provider offers, and a form that embeds one or more texts in one
  call (POST /v1/embeddings, or /v1/embeddings/batch with the batch toggle).
  The service is node-wide, so the page takes no database. A server with no
  embedding provider configured shows an empty state naming the `embedding`
  config section; any other failure shows its own text.
-->
<script lang="ts">
  import type { Client, EmbeddingModelInfo, EmbeddingUsage } from "@qrdb/sdk";
  import { onMount, untrack } from "svelte";
  import { Binary, Copy, RefreshCw } from "@lucide/svelte";
  import { connManagerStore } from "$stores/connection-manager.svelte.ts";
  import { showToast } from "$stores/toast.svelte.ts";
  import {
    Button,
    EmptyState,
    Skeleton,
    Table,
    TextInput,
    Toggle,
    type Column,
  } from "../../components/ui/index.ts";
  import { embeddingErrorText, isEmbeddingServiceAbsent } from "../../lib/embeddingService.ts";

  let { client }: { client: Client } = $props();

  /** How many leading values of a vector the result panel shows. */
  const PREVIEW = 8;

  interface ResultRow {
    readonly index: number;
    readonly text: string;
    readonly dimensions: number;
    readonly preview: string;
  }

  // Models section.
  let models = $state<readonly EmbeddingModelInfo[]>([]);
  let modelsLoaded = $state(false);
  let modelsLoading = $state(false);
  let modelsError = $state("");
  let modelsProvider = $state("");
  /** The provider the shown model list belongs to ("" = the default). */
  let shownProvider = $state("");
  let absent = $state(false);

  // Embed form.
  let input = $state("");
  let model = $state("");
  let provider = $state("");
  let batch = $state(false);
  let batchSize = $state("");
  let embedding = $state(false);
  let embedError = $state("");

  // Result panel. The vectors stay in script state; the DOM holds only the
  // dimension count and a preview (a 3072-float vector per text is no read).
  let vectors: number[][] = [];
  let rows = $state<ResultRow[]>([]);
  let resultModel = $state("");
  let resultCached = $state<boolean | null>(null);
  let resultUsage = $state<EmbeddingUsage | null>(null);

  let texts = $derived(
    input
      .split("\n")
      .map((t) => t.trim())
      .filter((t) => t !== ""),
  );

  const modelColumns: readonly Column<EmbeddingModelInfo>[] = [
    { id: "name", label: "Model", sortable: true, mono: true },
    { id: "dimensions", label: "Dimensions", numeric: true, width: "w-32" },
    { id: "maxTokens", label: "Max tokens", numeric: true, width: "w-32" },
  ];

  const resultColumns: readonly Column<ResultRow>[] = [
    { id: "text", label: "Text" },
    { id: "dimensions", label: "Dimensions", numeric: true, width: "w-28" },
    { id: "preview", label: `First ${PREVIEW} values`, mono: true },
    { id: "copy", label: "", width: "w-36" },
  ];

  function orDash(n: number | undefined): string {
    return n === undefined || n === 0 ? "—" : String(n);
  }

  function previewOf(v: readonly number[]): string {
    const head = v.slice(0, PREVIEW).map((x) => x.toFixed(4));
    return `[${head.join(", ")}${v.length > PREVIEW ? ", …" : ""}]`;
  }

  function clearResult(): void {
    vectors = [];
    rows = [];
    resultModel = "";
    resultCached = null;
    resultUsage = null;
  }

  /** Bumped on a profile switch so a late answer from the old server is dropped. */
  let generation = 0;
  let shownProfileId: string = untrack(() => connManagerStore.activeProfileId);

  $effect(() => {
    const id = connManagerStore.activeProfileId;
    if (id === shownProfileId) return;
    shownProfileId = id;
    untrack(() => {
      generation += 1;
      models = [];
      modelsLoaded = false;
      modelsError = "";
      absent = false;
      embedError = "";
      clearResult();
      void loadModels();
    });
  });

  async function loadModels(): Promise<void> {
    const gen = generation;
    const named = modelsProvider.trim();
    modelsLoading = true;
    try {
      const resp = await client.embedding.listModels(named === "" ? undefined : named);
      if (gen !== generation) return;
      models = resp.models ?? [];
      shownProvider = named;
      modelsError = "";
      absent = false;
      modelsLoaded = true;
    } catch (err: unknown) {
      if (gen !== generation) return;
      // Only a call that names no provider can say the service is absent: a
      // 404 for a named provider means that provider is unknown.
      if (isEmbeddingServiceAbsent(err, named !== "")) {
        absent = true;
      } else {
        models = [];
        modelsLoaded = false;
        modelsError = embeddingErrorText(err, "embedding:list_models", named);
      }
    } finally {
      if (gen === generation) modelsLoading = false;
    }
  }

  async function embed(): Promise<void> {
    if (texts.length === 0) return;
    const gen = generation;
    const sent = [...texts];
    const named = provider.trim();
    const req = {
      texts: sent,
      ...(model.trim() !== "" ? { model: model.trim() } : {}),
      ...(named !== "" ? { provider: named } : {}),
    };
    embedding = true;
    embedError = "";
    try {
      let embeddings: number[][];
      if (batch) {
        const size = Number.parseInt(batchSize, 10);
        const resp = await client.embedding.batchEmbed({
          ...req,
          ...(Number.isFinite(size) && size > 0 ? { batchSize: size } : {}),
        });
        if (gen !== generation) return;
        embeddings = resp.embeddings;
        resultModel = resp.model;
        resultCached = null;
        resultUsage = resp.usage ?? null;
      } else {
        const resp = await client.embedding.embed(req);
        if (gen !== generation) return;
        embeddings = resp.embeddings;
        resultModel = resp.model;
        resultCached = resp.cached;
        resultUsage = resp.usage ?? null;
      }
      vectors = embeddings;
      rows = sent.map((text, index) => {
        const v = embeddings[index] ?? [];
        return { index, text, dimensions: v.length, preview: previewOf(v) };
      });
    } catch (err: unknown) {
      if (gen !== generation) return;
      // A failed run keeps nothing: the panel never shows the previous run
      // as if it were this one's.
      clearResult();
      if (isEmbeddingServiceAbsent(err, named !== "")) {
        absent = true;
      } else {
        embedError = embeddingErrorText(err, "embedding:embed", named);
      }
    } finally {
      if (gen === generation) embedding = false;
    }
  }

  async function copyVector(index: number): Promise<void> {
    const v = vectors[index];
    if (v === undefined) return;
    try {
      await navigator.clipboard.writeText(JSON.stringify(v));
      showToast("success", `Vector ${index + 1} copied as JSON`);
    } catch {
      showToast("error", "The clipboard refused the copy");
    }
  }

  onMount(() => {
    void loadModels();
  });
</script>

<div class="flex flex-col gap-6" data-testid="embeddings-page">
  <header class="flex items-start justify-between gap-4">
    <div>
      <h1 class="text-2xl font-semibold">Embeddings</h1>
      <p class="text-sm text-lichen">
        Turn text into vectors with the node's embedding providers, and see the models they offer.
      </p>
    </div>
  </header>

  {#if absent}
    <EmptyState
      icon={Binary}
      title="No embedding provider is configured"
      description="This server has no embedding service. Add a provider under the `embedding` section of the server configuration (embedding.providers), then restart the server."
      data-testid="embeddings-absent"
    />
  {:else}
    <section class="flex flex-col gap-3" aria-labelledby="embeddings-models-title">
      <div class="flex flex-wrap items-end justify-between gap-3">
        <h2 id="embeddings-models-title" class="text-lg font-medium">Models</h2>
        <form
          class="flex items-center gap-2"
          onsubmit={(e) => {
            e.preventDefault();
            void loadModels();
          }}
        >
          <TextInput
            bind:value={modelsProvider}
            placeholder="Provider (default)"
            aria-label="Provider whose models to list"
            class="w-56"
            data-testid="embeddings-models-provider"
          />
          <Button
            type="submit"
            icon={RefreshCw}
            busy={modelsLoading}
            data-testid="embeddings-models-refresh"
          >
            List models
          </Button>
        </form>
      </div>

      {#if modelsError !== ""}
        <p role="alert" class="text-sm text-wax" data-testid="embeddings-models-error">
          {modelsError}
        </p>
      {:else if !modelsLoaded}
        <Skeleton lines={3} label="Loading models" />
      {:else if models.length === 0}
        <EmptyState
          icon={Binary}
          title="This provider offers no models"
          description={shownProvider === ""
            ? "The default provider reported no models."
            : `Provider "${shownProvider}" reported no models.`}
          data-testid="embeddings-no-models"
        />
      {:else}
        <div class="rounded-lg border border-pewter bg-felt">
          <Table
            columns={modelColumns}
            rows={[...models]}
            rowkey={(m) => m.name}
            caption="Embedding models"
            data-testid="embeddings-models-table"
          >
            {#snippet cell(m, col)}
              {#if col.id === "name"}
                <span data-testid="embeddings-model" data-model={m.name}>{m.name}</span>
              {:else if col.id === "dimensions"}
                {orDash(m.dimensions)}
              {:else}
                {orDash(m.maxTokens)}
              {/if}
            {/snippet}
          </Table>
        </div>
      {/if}
    </section>

    <section class="flex flex-col gap-3" aria-labelledby="embeddings-embed-title">
      <h2 id="embeddings-embed-title" class="text-lg font-medium">Embed</h2>
      <form
        class="flex flex-col gap-3"
        onsubmit={(e) => {
          e.preventDefault();
          void embed();
        }}
        data-testid="embeddings-form"
      >
        <label class="flex flex-col gap-1 text-sm font-medium text-bone">
          Texts, one per line
          <textarea
            bind:value={input}
            rows="5"
            class="w-full rounded-sm border border-outline bg-basalt px-3 py-2 font-normal text-bone placeholder:text-lichen focus-visible:border-verdigris"
            placeholder="The quick brown fox"
            data-testid="embeddings-texts"
          ></textarea>
        </label>
        <div class="flex flex-wrap items-center gap-3">
          <TextInput
            bind:value={model}
            placeholder="Model (provider default)"
            aria-label="Model"
            class="w-56"
            data-testid="embeddings-model-input"
          />
          <TextInput
            bind:value={provider}
            placeholder="Provider (default)"
            aria-label="Provider"
            class="w-56"
            data-testid="embeddings-provider-input"
          />
          <Toggle
            bind:checked={batch}
            label="Batch"
            hint="Split the texts into provider-sized calls"
            data-testid="embeddings-batch"
          />
          {#if batch}
            <TextInput
              type="number"
              bind:value={batchSize}
              placeholder="Batch size (server default)"
              aria-label="Batch size"
              min="1"
              class="w-48"
              data-testid="embeddings-batch-size"
            />
          {/if}
        </div>
        <div>
          <Button
            type="submit"
            variant="primary"
            icon={Binary}
            busy={embedding}
            disabled={texts.length === 0}
            data-testid="embeddings-submit"
          >
            Embed
          </Button>
        </div>
      </form>

      {#if embedError !== ""}
        <p role="alert" class="text-sm text-wax" data-testid="embeddings-error">{embedError}</p>
      {/if}

      {#if rows.length === 0}
        {#if embedError === ""}
          <EmptyState
            icon={Binary}
            title="No result yet"
            description="Enter one or more texts and choose Embed. Each line is one text."
            data-testid="embeddings-no-result"
          />
        {/if}
      {:else}
        <div class="flex flex-col gap-2" data-testid="embeddings-result">
          <dl class="flex flex-wrap gap-x-6 gap-y-1 text-sm">
            <div class="flex gap-2">
              <dt class="text-lichen">Model</dt>
              <dd class="font-mono" data-testid="embeddings-result-model">{resultModel}</dd>
            </div>
            {#if resultCached !== null}
              <div class="flex gap-2">
                <dt class="text-lichen">Cached</dt>
                <dd data-testid="embeddings-result-cached">{resultCached ? "yes" : "no"}</dd>
              </div>
            {/if}
            {#if resultUsage !== null}
              <div class="flex gap-2">
                <dt class="text-lichen">Tokens</dt>
                <dd data-testid="embeddings-result-usage">
                  {resultUsage.promptTokens} prompt, {resultUsage.totalTokens} total
                </dd>
              </div>
            {/if}
          </dl>
          <div class="rounded-lg border border-pewter bg-felt">
            <Table
              columns={resultColumns}
              {rows}
              rowkey={(r) => String(r.index)}
              caption="Embedding results"
              data-testid="embeddings-result-table"
            >
              {#snippet cell(r, col)}
                {#if col.id === "text"}
                  <span data-testid="embeddings-result-text">{r.text}</span>
                {:else if col.id === "dimensions"}
                  <span data-testid="embeddings-result-dims">{r.dimensions}</span>
                {:else if col.id === "preview"}
                  <span data-testid="embeddings-result-preview">{r.preview}</span>
                {:else}
                  <Button
                    size="sm"
                    variant="ghost"
                    icon={Copy}
                    onclick={() => void copyVector(r.index)}
                    data-testid="embeddings-copy"
                  >
                    Copy as JSON
                  </Button>
                {/if}
              {/snippet}
            </Table>
          </div>
        </div>
      {/if}
    </section>
  {/if}
</div>
