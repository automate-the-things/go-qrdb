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

  One collection's secondary indexes: list, create and drop them, query an
  index for one value and scan it over a [start, end) range. Index names
  are "{database}.{collection}.{field}".
-->
<script lang="ts">
  import type { Client, IndexQueryResponse, IndexScanResponse } from "@qrdb/sdk";
  import { untrack } from "svelte";
  import { Plus, RefreshCw } from "@lucide/svelte";
  import {
    Button,
    ConfirmDialog,
    Field,
    SegmentedControl,
    Select,
    Sheet,
    Skeleton,
    Table,
    TextInput,
    Toggle,
  } from "../ui/index.ts";
  import type { Column, Option } from "../ui/index.ts";
  import { showToast } from "../../stores/toast.svelte.ts";
  import { closeSheet, openSheet, routerStore } from "../../lib/router/index.ts";
  import { CREATE_INDEX_SHEET, extractDocId } from "./types.ts";

  let {
    client,
    database,
    collection,
    count = $bindable(0),
  }: {
    client: Client;
    database: string;
    collection: string;
    /** The number of indexes on the collection, for the tab badge. */
    count?: number;
  } = $props();

  interface IndexRow {
    name: string;
    field: string;
  }

  const VIEWS: Option[] = [
    { value: "manage", label: "Manage" },
    { value: "query", label: "Query" },
    { value: "scan", label: "Scan" },
  ];
  const VALUE_TYPES: Option[] = [
    { value: "string", label: "String (lexicographic)" },
    { value: "numeric", label: "Numeric (integer ordering)" },
  ];

  let view = $state("manage");
  let indexes: string[] = $state([]);
  let loading = $state(false);

  const prefix = $derived(`${database}.${collection}.`);
  const rows = $derived<IndexRow[]>(
    indexes.map((name) => ({ name, field: name.startsWith(prefix) ? name.slice(prefix.length) : name })),
  );
  const indexOptions = $derived<Option[]>(rows.map((r) => ({ value: r.name, label: r.field })));

  const showCreate = $derived(routerStore.sheet === CREATE_INDEX_SHEET);
  let newField = $state("");
  let newType = $state("string");
  let newUnique = $state(false);
  let newSparse = $state(false);
  let creating = $state(false);

  let dropTarget: string | null = $state(null);

  let queryIndex = $state("");
  let queryValue = $state("");
  let querying = $state(false);
  let queryResults: IndexQueryResponse | null = $state(null);

  let scanIndex = $state("");
  let scanStart = $state("");
  let scanEnd = $state("");
  let scanning = $state(false);
  let scanResults: IndexScanResponse | null = $state(null);

  const indexColumns: Column<IndexRow>[] = [
    { id: "field", label: "Field name", mono: true, value: (r) => r.field },
    { id: "name", label: "Index name", mono: true, value: (r) => r.name },
    { id: "actions", label: "Actions", value: () => "", width: "w-20" },
  ];
  const queryColumns: Column<{ n: number; id: string }>[] = [
    { id: "n", label: "#", numeric: true, value: (r) => r.n },
    { id: "id", label: "Document ID", mono: true, value: (r) => r.id },
  ];
  const scanColumns: Column<{ value: string; ids: string }>[] = [
    { id: "value", label: "Value", mono: true, value: (r) => r.value },
    { id: "ids", label: "Document IDs", mono: true, value: (r) => r.ids },
  ];

  async function refresh(): Promise<void> {
    loading = true;
    try {
      const result = await client.index.list();
      indexes = (result.names ?? []).filter((n) => n.startsWith(prefix));
      if (!indexes.includes(queryIndex)) queryIndex = "";
      if (!indexes.includes(scanIndex)) scanIndex = "";
    } catch (err: unknown) {
      showToast("error", err instanceof Error ? err.message : String(err));
      indexes = [];
    } finally {
      loading = false;
      count = indexes.length;
    }
  }

  function openCreate(): void {
    openSheet(CREATE_INDEX_SHEET);
  }

  $effect(() => {
    if (!showCreate) return;
    untrack(() => {
      newField = "";
      newType = "string";
      newUnique = false;
      newSparse = false;
    });
  });

  async function create(e: SubmitEvent): Promise<void> {
    e.preventDefault();
    const field = newField.trim();
    if (field === "") {
      showToast("warning", "Field name is required.");
      return;
    }
    const name = `${prefix}${field}`;
    creating = true;
    try {
      await client.index.create({
        name,
        fieldName: field,
        unique: newUnique,
        sparse: newSparse,
        numeric: newType === "numeric",
      });
      showToast("success", `Index "${name}" created.`);
      closeSheet();
      await refresh();
    } catch (err: unknown) {
      showToast("error", err instanceof Error ? err.message : String(err));
    } finally {
      creating = false;
    }
  }

  async function drop(): Promise<void> {
    if (dropTarget === null) return;
    const name = dropTarget;
    dropTarget = null;
    loading = true;
    try {
      await client.index.drop(name);
      showToast("success", `Index "${name}" dropped.`);
      await refresh();
    } catch (err: unknown) {
      showToast("error", err instanceof Error ? err.message : String(err));
    } finally {
      loading = false;
    }
  }

  async function query(e: SubmitEvent): Promise<void> {
    e.preventDefault();
    if (queryIndex === "" || queryValue.trim() === "") {
      showToast("warning", "Select an index and provide a value to query.");
      return;
    }
    querying = true;
    queryResults = null;
    try {
      queryResults = await client.index.query(queryIndex, queryValue.trim());
    } catch (err: unknown) {
      showToast("error", err instanceof Error ? err.message : String(err));
    } finally {
      querying = false;
    }
  }

  async function scan(e: SubmitEvent): Promise<void> {
    e.preventDefault();
    if (scanIndex === "" || scanStart.trim() === "" || scanEnd.trim() === "") {
      showToast("warning", "Select an index and provide start and end values.");
      return;
    }
    scanning = true;
    scanResults = null;
    try {
      scanResults = await client.index.scan(scanIndex, scanStart.trim(), scanEnd.trim());
    } catch (err: unknown) {
      showToast("error", err instanceof Error ? err.message : String(err));
    } finally {
      scanning = false;
    }
  }

  // Another collection starts with its own index list and empty results.
  $effect(() => {
    void prefix;
    untrack(() => {
      queryResults = null;
      scanResults = null;
      void refresh();
    });
  });
</script>

<div class="flex flex-col gap-4" data-testid="collection-indexes">
  <SegmentedControl label="Index view" options={VIEWS} bind:value={view} />

  {#if view === "manage"}
    <div class="flex items-center justify-between gap-2">
      <h3 class="text-sm font-semibold text-bone">Collection indexes</h3>
      <div class="flex items-center gap-2">
        <Button size="sm" icon={RefreshCw} busy={loading} onclick={refresh} aria-label="Refresh indexes">Refresh</Button>
        <Button size="sm" variant="primary" icon={Plus} onclick={openCreate}>Create index</Button>
      </div>
    </div>
    {#if loading && indexes.length === 0}
      <Skeleton lines={3} label="Loading indexes" />
    {:else}
      <Table caption="Collection indexes" columns={indexColumns} {rows} rowkey={(r) => r.name} data-testid="collection-index-table">
        {#snippet cell(row, column)}
          {#if column.id === "actions"}
            <Button size="sm" variant="danger" title="Drop index {row.name}" onclick={() => (dropTarget = row.name)}>Drop</Button>
          {:else if column.id === "field"}
            <span class="font-medium">{row.field}</span>
          {:else}
            <span class="text-lichen">{row.name}</span>
          {/if}
        {/snippet}
        {#snippet empty()}
          No indexes defined. Create an index on a frequently queried field to speed up lookups.
        {/snippet}
      </Table>
    {/if}
  {:else if view === "query"}
    <form class="flex flex-wrap items-end gap-3" novalidate onsubmit={query}>
      <div class="w-full max-w-xs">
        <Field label="Index" hint="Each index corresponds to a field in your documents.">
          {#snippet control(a)}
            <Select {...a} options={indexOptions} placeholder="Select an index" bind:value={queryIndex} />
          {/snippet}
        </Field>
      </div>
      <div class="w-full max-w-xs">
        <Field label="Value" hint="The exact field value to search for.">
          {#snippet control(a)}
            <TextInput {...a} placeholder="Value to match" bind:value={queryValue} />
          {/snippet}
        </Field>
      </div>
      <Button type="submit" variant="primary" busy={querying}>Query</Button>
    </form>
    <h3 class="text-sm font-semibold text-bone">Results</h3>
    {#if queryResults === null}
      <p class="text-sm text-lichen">No results</p>
    {:else if queryResults.keys.length === 0}
      <p class="text-sm text-lichen">No matching entries found.</p>
    {:else}
      <Table
        caption="Query results"
        columns={queryColumns}
        rows={queryResults.keys.map((k, i) => ({ n: i + 1, id: extractDocId(k) }))}
        rowkey={(r) => String(r.n)}
        data-testid="collection-index-query-results"
      />
    {/if}
  {:else}
    <form class="flex flex-wrap items-end gap-3" novalidate onsubmit={scan}>
      <p class="w-full text-xs text-lichen">
        Scan index range: every document whose indexed value falls in [start, end), in lexicographic order.
      </p>
      <div class="w-full max-w-xs">
        <Field label="Index">
          {#snippet control(a)}
            <Select {...a} options={indexOptions} placeholder="Select an index" bind:value={scanIndex} />
          {/snippet}
        </Field>
      </div>
      <div class="w-full max-w-xs">
        <Field label="Start value" hint="Inclusive">
          {#snippet control(a)}
            <TextInput {...a} placeholder="Start value" bind:value={scanStart} />
          {/snippet}
        </Field>
      </div>
      <div class="w-full max-w-xs">
        <Field label="End value" hint="Exclusive">
          {#snippet control(a)}
            <TextInput {...a} placeholder="End value" bind:value={scanEnd} />
          {/snippet}
        </Field>
      </div>
      <Button type="submit" variant="primary" busy={scanning}>Scan</Button>
    </form>
    {#if scanResults !== null && scanResults.entries.length > 0}
      <Table
        caption="Scan results"
        columns={scanColumns}
        rows={scanResults.entries.map((e) => ({ value: e.value, ids: e.keys.map(extractDocId).join(", ") }))}
        rowkey={(r) => r.value}
        data-testid="collection-index-scan-results"
      />
    {:else}
      <p class="text-sm text-lichen">No entries in range</p>
    {/if}
  {/if}
</div>

<Sheet open={showCreate} title="Create index" onclose={() => closeSheet()} data-testid="collection-index-create-sheet">
  <form id="collection-index-form" class="flex flex-col gap-4" novalidate onsubmit={create}>
    <p class="rounded-sm bg-basalt px-3 py-2 text-xs text-lichen">
      Index name: <span class="font-mono text-bone">{prefix}<em>fieldName</em>{newType === "numeric" ? " (numeric)" : ""}</span>
    </p>
    <Field label="Field name" hint="The JSON field in your documents to index, such as email." required>
      {#snippet control(a)}
        <TextInput {...a} placeholder="Field name" bind:value={newField} />
      {/snippet}
    </Field>
    <Field label="Value type" hint="Numeric indexes order integers, so a range [1, 222) excludes 1234.">
      {#snippet control(a)}
        <Select {...a} options={VALUE_TYPES} bind:value={newType} />
      {/snippet}
    </Field>
    <Toggle label="Unique" hint="No two documents may share a value for this field" bind:checked={newUnique} />
    <Toggle label="Sparse" hint="Only index documents that contain this field" bind:checked={newSparse} />
  </form>
  {#snippet footer()}
    <Button onclick={() => closeSheet()} disabled={creating}>Cancel</Button>
    <Button variant="primary" type="submit" form="collection-index-form" busy={creating}>Create</Button>
  {/snippet}
</Sheet>

<ConfirmDialog
  open={dropTarget !== null}
  title="Drop index"
  message={`Drop index "${dropTarget ?? ""}"? This cannot be undone.`}
  confirmLabel="Drop"
  danger
  onconfirm={drop}
  oncancel={() => (dropTarget = null)}
  data-testid="collection-index-drop-confirm"
/>
