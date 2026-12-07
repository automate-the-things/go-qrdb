<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  Table: the list of a page. A sticky header, sortable columns (aria-sort),
  an optional filter, pagination, tabular figures in numeric columns and the
  data face in mono ones. A row click opens the item (in the Sheet). With no
  rows it shows the empty snippet, or "No rows" / "Nothing matches".
-->
<script lang="ts" generics="R">
  import { ChevronDown, ChevronUp, ChevronLeft, ChevronRight, Search } from "@lucide/svelte";
  import type { Snippet } from "svelte";
  import IconButton from "./IconButton.svelte";
  import type { Column } from "./types.ts";

  let {
    columns,
    rows,
    rowkey,
    caption,
    filterable = false,
    filterLabel = "Filter",
    pageSize = 0,
    onrowclick,
    cell,
    empty,
    "data-testid": testid = "table",
  }: {
    columns: readonly Column<R>[];
    rows: readonly R[];
    rowkey: (row: R) => string;
    /** The table's accessible name. */
    caption: string;
    filterable?: boolean;
    filterLabel?: string;
    /** Rows per page; 0 shows every row. */
    pageSize?: number;
    onrowclick?: (row: R) => void;
    /** Custom cell rendering for every column; without it a cell shows its value. */
    cell?: Snippet<[R, Column<R>]>;
    empty?: Snippet;
    "data-testid"?: string;
  } = $props();

  let sortId = $state("");
  let sortDir: "ascending" | "descending" = $state("ascending");
  let filter = $state("");
  let page = $state(0);

  function valueOf(row: R, col: Column<R>): string | number | boolean | null | undefined {
    if (col.value) return col.value(row);
    const v = (row as Record<string, unknown>)[col.id];
    return typeof v === "string" || typeof v === "number" || typeof v === "boolean"
      ? v
      : v == null
        ? v
        : String(v);
  }

  const filtered = $derived.by(() => {
    const q = filter.trim().toLowerCase();
    if (!q) return rows;
    return rows.filter((r) =>
      columns.some((c) =>
        String(valueOf(r, c) ?? "")
          .toLowerCase()
          .includes(q),
      ),
    );
  });

  const sorted = $derived.by(() => {
    const col = columns.find((c) => c.id === sortId);
    if (!col) return filtered;
    const sign = sortDir === "ascending" ? 1 : -1;
    return [...filtered].sort((a, b) => {
      const x = valueOf(a, col);
      const y = valueOf(b, col);
      if (x == null && y == null) return 0;
      if (x == null) return 1;
      if (y == null) return -1;
      if (typeof x === "number" && typeof y === "number") return (x - y) * sign;
      return String(x).localeCompare(String(y), undefined, { numeric: true }) * sign;
    });
  });

  const pages = $derived(pageSize > 0 ? Math.max(1, Math.ceil(sorted.length / pageSize)) : 1);
  const current = $derived(Math.min(page, pages - 1));
  const visible = $derived(
    pageSize > 0 ? sorted.slice(current * pageSize, (current + 1) * pageSize) : sorted,
  );

  function toggleSort(col: Column<R>): void {
    if (sortId === col.id) sortDir = sortDir === "ascending" ? "descending" : "ascending";
    else {
      sortId = col.id;
      sortDir = "ascending";
    }
    page = 0;
  }

  const INTERACTIVE = "button,a,input,select,textarea,[role=button]";

  /** True when the event came from a control inside the row, not the row itself. */
  function fromControl(event: Event): boolean {
    const row = event.currentTarget as Element;
    const target = event.target as Element | null;
    const control = target?.closest(INTERACTIVE);
    return control !== null && control !== undefined && control !== row && row.contains(control);
  }

  function onRowClick(event: MouseEvent, row: R): void {
    if (fromControl(event)) return;
    onrowclick?.(row);
  }

  function onRowKey(event: KeyboardEvent, row: R): void {
    // A key pressed on a focused control inside the row belongs to that control.
    if (event.target !== event.currentTarget) return;
    if (event.key === "Enter" || event.key === " ") {
      event.preventDefault();
      onrowclick?.(row);
    }
  }
</script>

<div class="flex flex-col gap-3" data-testid={testid}>
  {#if filterable}
    <div class="relative w-full max-w-xs">
      <Search
        class="pointer-events-none absolute top-1/2 left-2.5 size-4 -translate-y-1/2 text-lichen"
        aria-hidden="true"
      />
      <input
        type="search"
        aria-label={filterLabel}
        placeholder={filterLabel}
        bind:value={filter}
        oninput={() => (page = 0)}
        data-testid="{testid}-filter"
        class="h-8 w-full rounded-sm border border-outline bg-basalt pr-2 pl-8 text-sm text-bone placeholder:text-lichen"
      />
    </div>
  {/if}

  <div class="overflow-auto rounded-lg border border-pewter">
    <table class="w-full border-collapse text-sm">
      <caption class="sr-only">{caption}</caption>
      <thead class="sticky top-0 z-10 bg-felt">
        <tr>
          {#each columns as col (col.id)}
            <th
              scope="col"
              aria-sort={col.sortable ? (sortId === col.id ? sortDir : "none") : undefined}
              class="border-b border-pewter px-3 py-2 font-medium text-lichen {col.numeric
                ? 'text-right'
                : 'text-left'} {col.width ?? ''}"
            >
              {#if col.sortable}
                <button
                  type="button"
                  class="inline-flex items-center gap-1 rounded-sm hover:text-bone {col.numeric
                    ? 'flex-row-reverse'
                    : ''}"
                  onclick={() => toggleSort(col)}
                >
                  {col.label}
                  {#if sortId === col.id}
                    {#if sortDir === "ascending"}
                      <ChevronUp class="size-3.5" aria-hidden="true" />
                    {:else}
                      <ChevronDown class="size-3.5" aria-hidden="true" />
                    {/if}
                  {:else}
                    <span class="inline-block size-3.5" aria-hidden="true"></span>
                  {/if}
                </button>
              {:else}
                {col.label}
              {/if}
            </th>
          {/each}
        </tr>
      </thead>
      <tbody>
        {#each visible as row (rowkey(row))}
          <tr
            class="border-b border-pewter last:border-b-0 {onrowclick
              ? 'cursor-pointer transition-colors duration-(--motion-state) hover:bg-bone/5 focus-visible:bg-bone/5'
              : ''}"
            tabindex={onrowclick ? 0 : undefined}
            onclick={onrowclick ? (e) => onRowClick(e, row) : undefined}
            onkeydown={onrowclick ? (e) => onRowKey(e, row) : undefined}
            data-testid="{testid}-row"
            data-key={rowkey(row)}
          >
            {#each columns as col (col.id)}
              <td
                class="px-3 py-2 text-bone {col.numeric ? 'text-right tabular' : ''} {col.mono
                  ? 'font-mono text-xs'
                  : ''}"
              >
                {#if cell}
                  {@render cell(row, col)}
                {:else}
                  {valueOf(row, col) ?? ""}
                {/if}
              </td>
            {/each}
          </tr>
        {:else}
          <tr>
            <td
              colspan={columns.length}
              class="px-3 py-8 text-center text-lichen"
              data-testid="{testid}-empty"
            >
              {#if empty && rows.length === 0}
                {@render empty()}
              {:else}
                {rows.length === 0 ? "No rows" : "Nothing matches"}
              {/if}
            </td>
          </tr>
        {/each}
      </tbody>
    </table>
  </div>

  {#if pageSize > 0 && pages > 1}
    <nav
      class="flex items-center justify-end gap-2 text-sm text-lichen"
      aria-label="{caption} pages"
    >
      <span class="tabular" data-testid="{testid}-page">Page {current + 1} of {pages}</span>
      <IconButton
        icon={ChevronLeft}
        label="Previous page"
        size="sm"
        disabled={current === 0}
        onclick={() => (page = current - 1)}
      />
      <IconButton
        icon={ChevronRight}
        label="Next page"
        size="sm"
        disabled={current >= pages - 1}
        onclick={() => (page = current + 1)}
      />
    </nav>
  {/if}
</div>
