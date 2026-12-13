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

  Indexes: the database's secondary indexes, a sheet per index
  (?sheet=index-<name>) to drop it, the create sheet (?sheet=create-index)
  and the query and range scan panels.
-->
<script lang="ts">
  import type { Client, IndexQueryResponse, IndexScanResponse } from "@qrdb/sdk";
  import { ListTree, Plus, RefreshCw, ScanLine, Search } from "@lucide/svelte";
  import { Button, EmptyState, Field, Select, Sheet, Table, TextInput, Toggle } from "../../components/ui/index.ts";
  import type { Column, Option } from "../../components/ui/index.ts";
  import { closeSheet, openSheet, routerStore } from "../../lib/router/index.ts";
  import { showToast } from "../../stores/toast.svelte.ts";

  let { client }: { client: Client } = $props();

  const CREATE_SHEET = "create-index";
  const INDEX_SHEET = "index-";

  interface IndexRow {
    readonly name: string;
  }

  interface ScanRow {
    readonly value: string;
    readonly keys: string;
  }

  let indexes: IndexRow[] = $state([]);
  let loading = $state(false);

  let createName = $state("");
  let createFieldName = $state("");
  let createUnique = $state(false);
  let createSparse = $state(false);
  let createNumeric = $state(false);
  let createCaseInsensitive = $state(false);
  let nameError = $state("");
  let fieldError = $state("");
  let createLoading = $state(false);

  let confirmDrop = $state(false);
  let dropLoading = $state(false);

  let queryIndexName = $state("");
  let queryValue = $state("");
  let queryLoading = $state(false);
  let queryResult = $state<IndexQueryResponse | null>(null);

  let scanIndexName = $state("");
  let scanStart = $state("");
  let scanEnd = $state("");
  let scanLoading = $state(false);
  let scanResult = $state<IndexScanResponse | null>(null);

  const createOpen = $derived(routerStore.sheet === CREATE_SHEET);
  const selectedName = $derived.by((): string | null => {
    const s = routerStore.sheet;
    if (!s.startsWith(INDEX_SHEET) || s.length === INDEX_SHEET.length) return null;
    return s.slice(INDEX_SHEET.length);
  });

  const indexOptions: Option[] = $derived(indexes.map((i) => ({ value: i.name, label: i.name })));
  const queryRows: IndexRow[] = $derived(queryResult === null ? [] : queryResult.keys.map((k) => ({ name: k })));
  const scanRows: ScanRow[] = $derived(
    scanResult === null ? [] : scanResult.entries.map((e) => ({ value: e.value, keys: e.keys.join(", ") })),
  );

  const columns: Column<IndexRow>[] = [{ id: "name", label: "Name", sortable: true, mono: true, value: (r) => r.name }];
  const keyColumns: Column<IndexRow>[] = [{ id: "key", label: "Key", sortable: true, mono: true, value: (r) => r.name }];
  const scanColumns: Column<ScanRow>[] = [
    { id: "value", label: "Value", sortable: true, mono: true, value: (r) => r.value },
    { id: "keys", label: "Keys", mono: true, value: (r) => r.keys },
  ];

  function message(err: unknown): string {
    return err instanceof Error ? err.message : String(err);
  }

  async function loadIndexes(): Promise<void> {
    loading = true;
    try {
      const resp = await client.index.list();
      indexes = resp.names.map((n) => ({ name: n }));
    } catch (err: unknown) {
      showToast("error", message(err));
    } finally {
      loading = false;
    }
  }

  function openCreate(): void {
    createName = "";
    createFieldName = "";
    createUnique = false;
    createSparse = false;
    createNumeric = false;
    createCaseInsensitive = false;
    nameError = "";
    fieldError = "";
    openSheet(CREATE_SHEET);
  }

  async function create(): Promise<void> {
    const name = createName.trim();
    const fieldName = createFieldName.trim();
    nameError = name === "" ? "Enter the index name." : "";
    fieldError = fieldName === "" ? "Enter the field to index." : "";
    if (nameError !== "" || fieldError !== "") return;
    createLoading = true;
    try {
      await client.index.create({
        name,
        fieldName,
        unique: createUnique,
        sparse: createSparse,
        numeric: createNumeric,
        caseInsensitive: createCaseInsensitive,
      });
      showToast(
        "success",
        createCaseInsensitive ? `Index "${name}" created; lookups on it ignore case.` : `Index "${name}" created.`,
      );
      closeSheet();
      await loadIndexes();
    } catch (err: unknown) {
      showToast("error", message(err));
    } finally {
      createLoading = false;
    }
  }

  async function drop(name: string): Promise<void> {
    dropLoading = true;
    try {
      await client.index.drop(name);
      if (queryIndexName === name) queryIndexName = "";
      if (scanIndexName === name) scanIndexName = "";
      showToast("success", `Index "${name}" dropped.`);
      closeSheet();
      await loadIndexes();
    } catch (err: unknown) {
      showToast("error", message(err));
    } finally {
      dropLoading = false;
    }
  }

  async function query(): Promise<void> {
    const idxName = queryIndexName.trim();
    const val = queryValue.trim();
    if (idxName === "" || val === "") {
      showToast("warning", "Index name and value are required for query.");
      return;
    }
    queryLoading = true;
    queryResult = null;
    try {
      queryResult = await client.index.query(idxName, val);
    } catch (err: unknown) {
      showToast("error", message(err));
    } finally {
      queryLoading = false;
    }
  }

  async function scan(): Promise<void> {
    const idxName = scanIndexName.trim();
    const start = scanStart.trim();
    const end = scanEnd.trim();
    if (idxName === "" || start === "" || end === "") {
      showToast("warning", "Index name, start, and end are required for scan.");
      return;
    }
    scanLoading = true;
    scanResult = null;
    try {
      scanResult = await client.index.scan(idxName, start, end);
    } catch (err: unknown) {
      showToast("error", message(err));
    } finally {
      scanLoading = false;
    }
  }

  // Opening an index sheet resets the drop confirmation and points the
  // query and scan panels at that index.
  $effect(() => {
    const name = selectedName;
    confirmDrop = false;
    if (name === null) return;
    queryIndexName = name;
    scanIndexName = name;
    queryResult = null;
    scanResult = null;
  });

  $effect(() => {
    void loadIndexes();
  });
</script>

<div class="flex flex-col gap-6">
  <header class="flex flex-wrap items-start justify-between gap-4">
    <div>
      <h1 class="text-2xl font-semibold text-bone">Indexes</h1>
      <p class="mt-1 text-sm text-lichen">Manage the secondary indexes of this database and look keys up through them.</p>
    </div>
    <div class="flex items-center gap-3">
      <Button icon={RefreshCw} busy={loading} onclick={() => void loadIndexes()}>Refresh</Button>
      <Button variant="primary" icon={Plus} onclick={openCreate}>Create index</Button>
    </div>
  </header>

  <div class="grid gap-6 lg:grid-cols-[1fr_20rem]">
    <Table
      caption="Secondary indexes"
      {columns}
      rows={indexes}
      rowkey={(r) => r.name}
      pageSize={10}
      onrowclick={(r) => openSheet(`${INDEX_SHEET}${r.name}`)}
      data-testid="index-table"
    >
      {#snippet empty()}
        <EmptyState
          icon={ListTree}
          title="No secondary indexes"
          description="Create an index to look keys up by a field value."
          actionLabel="Create index"
          onaction={openCreate}
        />
      {/snippet}
    </Table>

    <div class="flex flex-col gap-4">
      <section class="rounded-lg border border-pewter bg-felt p-4" aria-labelledby="idx-query-h" data-testid="index-query">
        <h2 id="idx-query-h" class="flex items-center gap-2 text-base font-semibold text-bone">
          <Search class="h-4 w-4" aria-hidden="true" />Query
        </h2>
        <form
          class="mt-3 flex flex-col gap-3"
          onsubmit={(e) => {
            e.preventDefault();
            void query();
          }}
        >
          <Field label="Index">
            {#snippet control(a)}
              <Select {...a} size="sm" placeholder="Select an index" options={indexOptions} bind:value={queryIndexName} />
            {/snippet}
          </Field>
          <Field label="Value">
            {#snippet control(a)}<TextInput {...a} size="sm" mono placeholder="exact value" bind:value={queryValue} />{/snippet}
          </Field>
          <Button type="submit" size="sm" variant="primary" busy={queryLoading}>Query</Button>
        </form>
        {#if queryResult !== null}
          <div class="mt-4">
            <Table caption="Matching keys" columns={keyColumns} rows={queryRows} rowkey={(r) => r.name} pageSize={10}>
              {#snippet empty()}<p class="p-4 text-sm text-lichen">No matching keys.</p>{/snippet}
            </Table>
          </div>
        {/if}
      </section>

      <section class="rounded-lg border border-pewter bg-felt p-4" aria-labelledby="idx-scan-h" data-testid="index-scan">
        <h2 id="idx-scan-h" class="flex items-center gap-2 text-base font-semibold text-bone">
          <ScanLine class="h-4 w-4" aria-hidden="true" />Scan range
        </h2>
        <form
          class="mt-3 flex flex-col gap-3"
          onsubmit={(e) => {
            e.preventDefault();
            void scan();
          }}
        >
          <Field label="Index">
            {#snippet control(a)}
              <Select {...a} size="sm" placeholder="Select an index" options={indexOptions} bind:value={scanIndexName} />
            {/snippet}
          </Field>
          <Field label="Start, inclusive">
            {#snippet control(a)}<TextInput {...a} size="sm" mono placeholder="start value" bind:value={scanStart} />{/snippet}
          </Field>
          <Field label="End, exclusive">
            {#snippet control(a)}<TextInput {...a} size="sm" mono placeholder="end value" bind:value={scanEnd} />{/snippet}
          </Field>
          <Button type="submit" size="sm" variant="primary" busy={scanLoading}>Scan</Button>
        </form>
        {#if scanResult !== null}
          <div class="mt-4">
            <Table caption="Entries in range" columns={scanColumns} rows={scanRows} rowkey={(r) => r.value} pageSize={10}>
              {#snippet empty()}<p class="p-4 text-sm text-lichen">No entries in range.</p>{/snippet}
            </Table>
          </div>
        {/if}
      </section>
    </div>
  </div>
</div>

<Sheet
  open={createOpen}
  title="Create index"
  description="Index a field of the stored values so keys can be found by it."
  onclose={closeSheet}
  data-testid="create-index-sheet"
>
  <form
    id="create-index-form"
    class="flex flex-col gap-4"
    onsubmit={(e) => {
      e.preventDefault();
      void create();
    }}
  >
    <Field label="Index name" error={nameError} required>
      {#snippet control(a)}<TextInput {...a} mono placeholder="e.g. idx-email" bind:value={createName} />{/snippet}
    </Field>
    <Field label="Field name" error={fieldError} required>
      {#snippet control(a)}<TextInput {...a} mono placeholder="e.g. email" bind:value={createFieldName} />{/snippet}
    </Field>
    <Toggle label="Unique" hint="Refuse a second key with the same value." bind:checked={createUnique} />
    <Toggle label="Sparse" hint="Skip values that lack the field." bind:checked={createSparse} />
    <Toggle label="Numeric" hint="Order values as fixed-width integers." bind:checked={createNumeric} />
    <Toggle
      label="Case-insensitive"
      hint="Match string values regardless of case."
      data-testid="index-create-case-insensitive"
      bind:checked={createCaseInsensitive}
    />
  </form>
  {#snippet footer()}
    <Button onclick={closeSheet}>Cancel</Button>
    <Button variant="primary" type="submit" form="create-index-form" busy={createLoading}>Create</Button>
  {/snippet}
</Sheet>

<Sheet
  open={selectedName !== null}
  title={selectedName !== null ? `Index ${selectedName}` : "Index"}
  onclose={closeSheet}
  data-testid="index-sheet"
>
  {#if confirmDrop}
    <p class="text-sm text-bone">Drop index "{selectedName}"? This cannot be undone.</p>
  {:else}
    <p class="text-sm text-lichen">The query and scan panels now use this index.</p>
  {/if}
  {#snippet footer()}
    {#if selectedName !== null}
      {@const name = selectedName}
      {#if confirmDrop}
        <Button onclick={() => (confirmDrop = false)}>Keep</Button>
        <Button variant="danger" busy={dropLoading} onclick={() => void drop(name)}>Drop</Button>
      {:else}
        <Button onclick={closeSheet}>Close</Button>
        <Button variant="danger" onclick={() => (confirmDrop = true)}>Drop index</Button>
      {/if}
    {/if}
  {/snippet}
</Sheet>
