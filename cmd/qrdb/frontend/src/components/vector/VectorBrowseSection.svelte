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

  The browse section: one namespace's vectors, selection and bulk delete.
  The page keys it by namespace and opens the vector sheet on a row click.
-->
<script lang="ts">
  import { untrack } from "svelte";
  import { Hexagon, Layers, Plus, Trash2 } from "@lucide/svelte";
  import { Button, ConfirmDialog, EmptyState, Table } from "../ui/index.ts";
  import type { Column } from "../ui/index.ts";
  import { showToast } from "../../stores/toast.svelte.ts";
  import { errMessage, type VectorClient } from "./vector.ts";

  let {
    vector,
    namespace,
    dimension,
    onopen,
    onupsert,
    onbatch,
    onlisted,
  }: {
    vector: VectorClient;
    namespace: string;
    /** The namespace width; the list route omits the values. */
    dimension: number;
    /** A row click, with the id exactly as the list sent it. */
    onopen: (rawId: unknown) => void;
    onupsert: () => void;
    onbatch: () => void;
    /** After every list, so the page re-reads the namespace info. */
    onlisted: () => void;
  } = $props();

  interface VectorRow {
    index: number;
    id: string;
    rawId: unknown;
    dimensions: number;
    metadata: string;
  }

  const SELECT_COLUMN = "select";

  let rows: VectorRow[] = $state([]);
  let loading = $state(false);
  let selected = $state(new Set<string>());
  let bulkDeleteOpen = $state(false);
  let live = true;

  const allSelected = $derived(rows.length > 0 && rows.every((r) => selected.has(r.id)));

  const columns: Column<VectorRow>[] = [
    { id: SELECT_COLUMN, label: "Select", width: "w-10", value: () => "" },
    { id: "index", label: "#", numeric: true, mono: true, width: "w-12", sortable: true, value: (r) => r.index },
    { id: "id", label: "ID", sortable: true, mono: true, value: (r) => r.id },
    { id: "dimensions", label: "Dimensions", numeric: true, sortable: true, value: (r) => r.dimensions },
    { id: "metadata", label: "Metadata", mono: true, value: (r) => r.metadata },
  ];

  export async function load(): Promise<void> {
    loading = true;
    try {
      const resp = await vector.listVectors({ namespace });
      if (!live) return;
      rows = resp.vectors.map((raw, i) => {
        const v = raw as unknown as Record<string, unknown>;
        const values = v.vector as number[] | null | undefined;
        return {
          index: i + 1,
          id: String(v.id ?? ""),
          rawId: v.id,
          dimensions: values?.length || dimension || 0,
          metadata: JSON.stringify(v.metadata ?? {}),
        };
      });
      const ids = new Set(rows.map((r) => r.id));
      selected = new Set([...selected].filter((id) => ids.has(id)));
    } catch (err: unknown) {
      if (!live) return;
      showToast("error", errMessage(err));
    } finally {
      if (live) loading = false;
    }
    if (live) onlisted();
  }

  async function confirmBulkDelete(): Promise<void> {
    bulkDeleteOpen = false;
    const ids = [...selected];
    if (ids.length === 0) return;
    loading = true;
    try {
      const resp = await vector.batchDeleteVectors({ namespace, ids });
      if (!live) return;
      if (resp.failed > 0) {
        const detail = (resp.errors ?? []).map((e) => `${e.id}: ${e.error}`).join("; ");
        showToast("warning", `Deleted ${resp.deleted}, failed ${resp.failed}${detail ? ` (${detail})` : ""}`);
      } else {
        showToast("success", `Deleted ${resp.deleted} vector${resp.deleted !== 1 ? "s" : ""}`);
      }
      selected = new Set();
    } catch (err: unknown) {
      if (!live) return;
      showToast("error", errMessage(err));
    } finally {
      if (live) loading = false;
    }
    if (live) await load();
  }

  function toggle(id: string, on: boolean): void {
    const next = new Set(selected);
    if (on) next.add(id);
    else next.delete(id);
    selected = next;
  }

  // The page keys this section by namespace: one list on mount.
  $effect(() => {
    untrack(() => void load());
    return () => {
      live = false;
    };
  });
</script>

<div class="flex flex-col gap-3">
  <div class="flex min-h-8 flex-wrap items-center gap-3 text-sm text-lichen" data-testid="vector-selection">
    {#if rows.length > 0}
      <label class="flex items-center gap-2">
        <input
          type="checkbox"
          class="size-4 accent-verdigris"
          aria-label="Select all rows"
          checked={allSelected}
          indeterminate={selected.size > 0 && !allSelected}
          onchange={(ev) => (selected = ev.currentTarget.checked ? new Set(rows.map((r) => r.id)) : new Set())}
        />
        <span>Select all</span>
      </label>
    {/if}
    {#if selected.size > 0}
      <span class="tabular-nums">{selected.size} selected</span>
      <Button variant="danger" size="sm" icon={Trash2} onclick={() => (bulkDeleteOpen = true)}>Delete {selected.size} selected</Button>
      <Button variant="ghost" size="sm" onclick={() => (selected = new Set())}>Clear selection</Button>
    {/if}
    <div class="ml-auto flex items-center gap-2">
      <Button size="sm" icon={Layers} onclick={onbatch}>Batch upsert</Button>
      <Button size="sm" variant="primary" icon={Plus} onclick={onupsert}>Upsert vector</Button>
    </div>
  </div>

  <Table
    caption="Vectors"
    {columns}
    {rows}
    rowkey={(r) => r.id}
    filterable
    pageSize={25}
    onrowclick={(r) => onopen(r.rawId)}
    data-testid="vector-table"
  >
    {#snippet cell(r, col)}
      {#if col.id === SELECT_COLUMN}
        <input
          type="checkbox"
          class="size-4 accent-verdigris"
          aria-label="Select {r.id}"
          checked={selected.has(r.id)}
          onclick={(ev) => ev.stopPropagation()}
          onchange={(ev) => toggle(r.id, ev.currentTarget.checked)}
        />
      {:else}
        <span class="line-clamp-2 break-all">{col.value?.(r)}</span>
      {/if}
    {/snippet}
    {#snippet empty()}
      {#if !loading}
        <EmptyState
          icon={Hexagon}
          title="No vectors"
          description="No vectors found. Upsert a vector to get started."
          actionLabel="Upsert vector"
          actionIcon={Plus}
          onaction={onupsert}
        />
      {/if}
    {/snippet}
  </Table>
</div>

<ConfirmDialog
  open={bulkDeleteOpen}
  title="Delete selected vectors"
  message={`Delete ${selected.size} selected vectors from namespace "${namespace}"? This cannot be undone.`}
  confirmLabel="Delete"
  danger
  onconfirm={confirmBulkDelete}
  oncancel={() => (bulkDeleteOpen = false)}
  data-testid="vector-bulk-delete-confirm"
/>
