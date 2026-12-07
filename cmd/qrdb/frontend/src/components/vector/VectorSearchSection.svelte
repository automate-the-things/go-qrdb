<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  Licensed under the Apache License, Version 2.0 (the "License");
  you may not use this file except in compliance with the License.
  You may obtain a copy of the License at

      http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing, software
  distributed under the License is distributed on an "AS IS" BASIS,
  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
  See the License for the specific language governing permissions and
  limitations under the License.

  The search section: similarity search by vector, by a stored vector's id
  or by metadata, the hybrid search, and one results table. The page keys
  it by namespace, so results never outlive the namespace they came from.
-->
<script lang="ts">
  import { Search } from "@lucide/svelte";
  import { Button, EmptyState, Field, SegmentedControl, Table, TextInput } from "../ui/index.ts";
  import type { Column } from "../ui/index.ts";
  import { showToast } from "../../stores/toast.svelte.ts";
  import {
    errMessage,
    parseJsonObject,
    parseVectorStrict,
    parseVectorValues,
    resultRows,
    type ResultRow,
    type VectorClient,
  } from "./vector.ts";

  let { vector, namespace }: { vector: VectorClient; namespace: string } = $props();

  const METHODS = [
    { value: "vector", label: "By vector" },
    { value: "id", label: "By ID" },
    { value: "metadata", label: "By metadata" },
  ];

  const TEXTAREA =
    "w-full rounded-sm border border-outline bg-basalt p-2 font-mono text-sm text-bone placeholder:text-lichen hover:border-lichen focus-visible:border-verdigris aria-invalid:border-wax";

  let method = $state("vector");
  let query = $state("");
  let byId = $state("");
  let filter = $state("");
  let topK = $state("10");

  let hybridVector = $state("");
  let hybridFilter = $state("{}");
  let hybridK = $state("10");

  let results: ResultRow[] = $state([]);
  let searched = $state(false);
  let loading = $state(false);
  let live = true;

  const parsedQuery = $derived(parseVectorStrict(query));
  const queryHint = $derived(
    parsedQuery.value !== null ? `${parsedQuery.value.length} dimensions` : "Comma-separated numbers.",
  );

  const columns: Column<ResultRow>[] = [
    { id: "index", label: "#", numeric: true, mono: true, width: "w-12", value: (r) => r.index },
    { id: "id", label: "ID", sortable: true, mono: true, value: (r) => r.id },
    { id: "score", label: "Score", sortable: true, numeric: true, mono: true, value: (r) => r.score },
    { id: "metadata", label: "Metadata", mono: true, value: (r) => r.metadata },
  ];

  function positiveInt(raw: string, what: string): number | null {
    const n = Number(raw);
    if (!Number.isInteger(n) || n <= 0) {
      showToast("warning", `${what} must be a positive integer.`);
      return null;
    }
    return n;
  }

  async function run(call: () => Promise<{ results: readonly unknown[] }>): Promise<void> {
    loading = true;
    try {
      const resp = await call();
      if (!live) return;
      results = resultRows(resp.results);
      searched = true;
      if (results.length === 0) showToast("info", "No matching vectors found.");
    } catch (err: unknown) {
      if (!live) return;
      showToast("error", errMessage(err));
    } finally {
      if (live) loading = false;
    }
  }

  async function search(): Promise<void> {
    if (namespace === "") {
      showToast("warning", "Select a namespace first.");
      return;
    }
    const k = positiveInt(topK, "Top K");
    if (k === null) return;
    if (method === "vector") {
      const v = parsedQuery.value;
      if (parsedQuery.error !== "") {
        showToast("warning", parsedQuery.error);
        return;
      }
      if (v === null || v.length === 0) {
        showToast("warning", "Vector values are required for similarity search.");
        return;
      }
      await run(() => vector.searchSimilar({ namespace, vector: v, k }));
    } else if (method === "id") {
      const id = byId.trim();
      if (id === "") {
        showToast("warning", "Vector ID is required for ID-based search.");
        return;
      }
      await run(() => vector.searchByID({ namespace, id, k }));
    } else {
      if (filter.trim() === "") {
        showToast("warning", "Metadata filter is required.");
        return;
      }
      const filters = parseJsonObject(filter, "Metadata filter");
      if (typeof filters === "string") {
        showToast("warning", filters);
        return;
      }
      await run(() => vector.searchByMetadata({ namespace, filters, limit: k }));
    }
  }

  async function hybrid(): Promise<void> {
    if (namespace === "") {
      showToast("warning", "Select a namespace first.");
      return;
    }
    const v = parseVectorValues(hybridVector);
    if (v.length === 0) {
      showToast("warning", "Vector values are required for hybrid search.");
      return;
    }
    const metadataFilters = parseJsonObject(hybridFilter, "Metadata filter");
    if (typeof metadataFilters === "string") {
      showToast("warning", metadataFilters);
      return;
    }
    const k = positiveInt(hybridK, "K");
    if (k === null) return;
    await run(() => vector.hybridSearch({ namespace, vector: v, metadataFilters, k }));
  }

  function clear(): void {
    query = "";
    byId = "";
    filter = "";
    topK = "10";
    results = [];
    searched = false;
  }

  $effect(() => () => {
    live = false;
  });
</script>

<div class="flex flex-col gap-6">
  <section class="flex flex-col gap-4 rounded-lg border border-pewter bg-felt p-4" aria-labelledby="vec-search-h" data-testid="vector-search-card">
    <h2 id="vec-search-h" class="text-sm font-semibold text-bone">Similarity search</h2>
    <SegmentedControl label="Search by" options={METHODS} bind:value={method} data-testid="vector-search-method" />
    <form
      id="vec-search-form"
      class="flex flex-col gap-3"
      onsubmit={(e) => {
        e.preventDefault();
        void search();
      }}
    >
      {#if method === "vector"}
        <Field label="Query vector" hint={parsedQuery.error === "" ? queryHint : ""} error={parsedQuery.error}>
          {#snippet control(a)}
            <textarea
              {...a}
              rows="3"
              class={TEXTAREA}
              placeholder="0.1, 0.5, -0.3, 0.8"
              bind:value={query}
              data-testid="vector-search-query"
            ></textarea>
          {/snippet}
        </Field>
      {:else if method === "id"}
        <Field label="Vector ID" hint="Finds the vectors nearest to a stored one.">
          {#snippet control(a)}<TextInput {...a} mono placeholder="Stored vector ID" bind:value={byId} data-testid="vector-search-id" />{/snippet}
        </Field>
      {:else}
        <Field label="Metadata filter" hint="A JSON object; every key must match.">
          {#snippet control(a)}
            <textarea
              {...a}
              rows="3"
              class={TEXTAREA}
              placeholder={'{"label": "example"}'}
              bind:value={filter}
              data-testid="vector-search-filter"
            ></textarea>
          {/snippet}
        </Field>
      {/if}
      <div class="w-40">
        <Field label={method === "metadata" ? "Limit" : "Top K"}>
          {#snippet control(a)}<TextInput {...a} mono inputmode="numeric" bind:value={topK} data-testid="vector-search-k" />{/snippet}
        </Field>
      </div>
    </form>
    <div class="flex items-center gap-2">
      <Button variant="primary" icon={Search} type="submit" form="vec-search-form" busy={loading}>Search</Button>
      <Button variant="ghost" disabled={loading} onclick={clear}>Clear</Button>
    </div>
  </section>

  <section class="flex flex-col gap-4 rounded-lg border border-pewter bg-felt p-4" aria-labelledby="vec-hybrid-h" data-testid="hybrid-search-card">
    <div>
      <h2 id="vec-hybrid-h" class="text-sm font-semibold text-bone">Hybrid search</h2>
      <p class="mt-1 text-xs text-lichen">The nearest vectors whose metadata matches the filter.</p>
    </div>
    <form
      id="vec-hybrid-form"
      class="grid grid-cols-1 gap-3 md:grid-cols-[2fr_2fr_8rem]"
      onsubmit={(e) => {
        e.preventDefault();
        void hybrid();
      }}
    >
      <Field label="Vector">
        {#snippet control(a)}<TextInput {...a} mono placeholder="0.1, 0.5, -0.3" bind:value={hybridVector} data-testid="hybrid-vector" />{/snippet}
      </Field>
      <Field label="Metadata filter">
        {#snippet control(a)}<TextInput {...a} mono placeholder={'{"label": "example"}'} bind:value={hybridFilter} data-testid="hybrid-filter" />{/snippet}
      </Field>
      <Field label="K">
        {#snippet control(a)}<TextInput {...a} mono inputmode="numeric" bind:value={hybridK} data-testid="hybrid-k" />{/snippet}
      </Field>
    </form>
    <div>
      <Button variant="primary" type="submit" form="vec-hybrid-form" busy={loading}>Hybrid search</Button>
    </div>
  </section>

  <section class="flex flex-col gap-3" aria-labelledby="vec-results-h">
    <h2 id="vec-results-h" class="text-sm font-semibold text-bone">Search results</h2>
    <Table caption="Search results" {columns} rows={results} rowkey={(r) => `${r.index}-${r.id}`} pageSize={25} data-testid="vector-search-results">
      {#snippet empty()}
        <EmptyState
          icon={Search}
          title={searched ? "No matching vectors" : "No search yet"}
          description="Search above to find similar vectors."
        />
      {/snippet}
    </Table>
  </section>
</div>
