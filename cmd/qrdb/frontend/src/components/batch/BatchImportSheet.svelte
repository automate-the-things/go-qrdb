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

  The import wizard, the one import of the web UI: source (a file, or a
  path in the desktop app), mapping (key and value fields), target (raw KV
  or a collection) and the result. A browser cannot name a path on the
  server, so outside the desktop app the file is streamed over the server's
  chunked import session (batch.importContent).
-->
<script lang="ts">
  import type { Client, ImportError, ImportResult } from "@qrdb/sdk";
  import { isDesktop } from "@qrdb/sdk";
  import { untrack } from "svelte";
  import { Button, EmptyState, Field, SegmentedControl, Select, Sheet, Table, TextInput, Toggle } from "../ui/index.ts";
  import type { Column } from "../ui/index.ts";
  import { showToast } from "../../stores/toast.svelte.ts";

  let { client, open, onclose }: { client: Client; open: boolean; onclose: () => void } = $props();

  const STEPS = ["Source", "Mapping", "Target", "Result"] as const;
  const VALUE_MODES = [
    { value: "row", label: "Entire row" },
    { value: "field", label: "Specific field" },
  ];
  const TARGETS = [
    { value: "kv", label: "Raw KV" },
    { value: "collection", label: "Collection" },
  ];
  const errorColumns: Column<ImportError>[] = [
    { id: "row", label: "Row", numeric: true, width: "w-20", sortable: true },
    { id: "key", label: "Key", mono: true, sortable: true },
    { id: "message", label: "Error" },
  ];

  const browserImport = !isDesktop();

  let step = $state(0);
  let filePath = $state("");
  let file: File | null = $state(null);
  let fileInput: HTMLInputElement | null = $state(null);
  let format = $state("auto");
  let formats: readonly string[] = $state([]);
  let keyField = $state("");
  let valueMode = $state("row");
  let valueField = $state("");
  let target = $state("kv");
  let database = $state("");
  let collection = $state("");
  let skipHeader = $state(true);
  let transactional = $state(false);
  let busy = $state(false);
  let result: ImportResult | null = $state(null);

  const formatOptions = $derived((formats.length === 0 ? ["auto"] : formats).map((f) => ({ value: f, label: f })));
  const hasSource = $derived(browserImport ? file !== null : filePath.trim() !== "");

  async function loadFormats(): Promise<void> {
    try {
      formats = await client.batch.availableImportFormats();
    } catch (err: unknown) {
      showToast("error", err instanceof Error ? err.message : String(err));
    }
  }

  function next(): void {
    if (step === 0 && !hasSource) {
      showToast("warning", browserImport ? "Choose a file to import." : "Enter a file path to import.");
      return;
    }
    if (step === 1 && keyField.trim() === "") {
      showToast("warning", "Key field is required.");
      return;
    }
    step += 1;
  }

  async function runImport(): Promise<void> {
    if (target === "collection" && collection.trim() === "") {
      showToast("warning", "Collection is required for a collection import.");
      return;
    }
    busy = true;
    try {
      const opts = {
        format,
        key_field: keyField,
        value_mode: valueMode as "row" | "field",
        ...(valueMode === "field" ? { value_field: valueField } : {}),
        skip_header: skipHeader,
        transactional,
        ...(target === "collection" ? { database, collection: collection.trim() } : {}),
      };
      const r =
        browserImport && file !== null
          ? await client.batch.importContent(file, { ...opts, filename: file.name })
          : await client.batch.importFile(filePath.trim(), opts);
      result = r;
      step = 3;
      const summary = `Imported ${String(r.succeeded)} of ${String(r.total)} records`;
      if (r.failed === 0) showToast("success", `${summary}.`);
      else showToast("warning", `${summary} (${String(r.failed)} failed).`);
    } catch (err: unknown) {
      showToast("error", err instanceof Error ? err.message : String(err));
    } finally {
      busy = false;
    }
  }

  function reset(): void {
    step = 0;
    filePath = "";
    file = null;
    if (fileInput !== null) fileInput.value = "";
    format = "auto";
    keyField = "";
    valueMode = "row";
    valueField = "";
    target = "kv";
    database = "";
    collection = "";
    skipHeader = true;
    transactional = false;
    result = null;
  }

  $effect(() => {
    if (open && formats.length === 0) untrack(() => void loadFormats());
  });
</script>

<Sheet {open} title="Import data" description="Import records from a CSV, JSON, NDJSON, YAML or archive file." {onclose} data-testid="batch-import-sheet">
  <ol class="mb-4 flex gap-3 text-xs" aria-label="Import steps" data-testid="import-steps">
    {#each STEPS as name, i (name)}
      <li class={i === step ? "font-semibold text-bone" : "text-lichen"} aria-current={i === step ? "step" : undefined}>{i + 1}. {name}</li>
    {/each}
  </ol>

  {#if step === 0}
    <div class="flex flex-col gap-4" data-testid="import-step-source">
      {#if browserImport}
        <label class="flex flex-col gap-1 text-sm text-lichen" for="import-file">
          <span>File</span>
          <input
            id="import-file"
            type="file"
            class="text-sm text-bone file:mr-3 file:rounded-sm file:border file:border-outline file:bg-transparent file:px-3 file:py-1 file:text-bone"
            data-testid="import-file-input"
            bind:this={fileInput}
            onchange={(e) => (file = e.currentTarget.files?.[0] ?? null)}
          />
        </label>
      {:else}
        <Field label="File path" id="import-file-path">
          {#snippet control(a)}<TextInput {...a} mono placeholder="/path/to/data.csv" bind:value={filePath} />{/snippet}
        </Field>
      {/if}
      <Field label="Format" id="import-format" hint="Auto-detect reads the format from the file extension.">
        {#snippet control(a)}<Select {...a} options={formatOptions} bind:value={format} />{/snippet}
      </Field>
    </div>
  {:else if step === 1}
    <div class="flex flex-col gap-4" data-testid="import-step-mapping">
      <Field label="Key field" id="import-key-field" required hint="The column or property each record's key comes from.">
        {#snippet control(a)}<TextInput {...a} mono placeholder="e.g. id" bind:value={keyField} />{/snippet}
      </Field>
      <div class="flex flex-col gap-1 text-sm text-lichen">
        <span>Value</span>
        <SegmentedControl label="Value mode" options={VALUE_MODES} bind:value={valueMode} data-testid="import-value-mode" />
      </div>
      {#if valueMode === "field"}
        <Field label="Value field" id="import-value-field" hint="The field whose value is stored.">
          {#snippet control(a)}<TextInput {...a} mono placeholder="e.g. name" bind:value={valueField} />{/snippet}
        </Field>
      {/if}
    </div>
  {:else if step === 2}
    <div class="flex flex-col gap-4" data-testid="import-step-target">
      <div class="flex flex-col gap-1 text-sm text-lichen">
        <span>Target</span>
        <SegmentedControl label="Import target" options={TARGETS} bind:value={target} data-testid="import-target" />
      </div>
      {#if target === "collection"}
        <Field label="Database" id="import-database">
          {#snippet control(a)}<TextInput {...a} placeholder="Database name" bind:value={database} />{/snippet}
        </Field>
        <Field label="Collection" id="import-collection" required>
          {#snippet control(a)}<TextInput {...a} placeholder="Collection name" bind:value={collection} />{/snippet}
        </Field>
      {/if}
      <Toggle label="Skip header" hint="Skip the first CSV row. JSON and YAML have none." bind:checked={skipHeader} data-testid="import-skip-header" />
      <Toggle
        label="Transactional"
        hint="Fail the whole import if one record fails; otherwise import the rest and report the failures."
        bind:checked={transactional}
        data-testid="import-transactional"
      />
    </div>
  {:else if result !== null}
    <div class="flex flex-col gap-4" data-testid="import-result">
      <h3 class="text-sm font-semibold text-bone">Import results</h3>
      <p class="text-sm text-bone" data-testid="import-result-summary">
        Imported <span class="font-semibold">{result.succeeded}</span> of <span class="font-semibold">{result.total}</span> records{#if result.failed > 0}
          (<span class="font-semibold text-wax-fg">{result.failed} failed</span>){/if}.
      </p>
      {#if (result.errors ?? []).length > 0}
        <h3 class="text-sm font-semibold text-bone">Import errors</h3>
        <Table caption="Import errors" columns={errorColumns} rows={result.errors ?? []} rowkey={(r) => `${r.row}:${r.key}`} pageSize={10} data-testid="import-error-table">
          {#snippet empty()}<EmptyState title="No errors" />{/snippet}
        </Table>
      {/if}
    </div>
  {/if}

  {#snippet footer()}
    {#if step === 3}
      <Button variant="ghost" onclick={reset}>Import another file</Button>
      <Button variant="primary" onclick={onclose}>Done</Button>
    {:else}
      <Button variant="ghost" onclick={reset}>Reset</Button>
      {#if step > 0}
        <Button onclick={() => (step -= 1)}>Back</Button>
      {/if}
      {#if step < 2}
        <Button variant="primary" onclick={next} data-testid="import-next">Next</Button>
      {:else}
        <Button variant="primary" {busy} disabled={!hasSource} onclick={() => void runImport()} data-testid="import-run">Import</Button>
      {/if}
    {/if}
  {/snippet}
</Sheet>
