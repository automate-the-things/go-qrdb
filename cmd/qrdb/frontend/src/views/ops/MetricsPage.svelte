<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  Operations > Metrics (#/ops/metrics): the node's Prometheus families from
  GET /metrics. The page scrapes every 15 seconds while open and keeps up
  to an hour of history, so a family's sheet (?sheet=<family>) charts it
  over the chosen time range.
-->
<script lang="ts">
  import type { Client, MetricFamily } from "@qrdb/sdk";
  import { onMount, untrack } from "svelte";
  import { connManagerStore } from "$stores/connection-manager.svelte.ts";
  import { ChartLine, RefreshCw } from "@lucide/svelte";
  import {
    Button,
    EmptyState,
    SegmentedControl,
    Sheet,
    Skeleton,
    Table,
    TextInput,
    type Column,
  } from "../../components/ui/index.ts";
  import { closeSheet, openSheet, routerStore } from "../../lib/router/index.ts";
  import MetricChart from "./MetricChart.svelte";

  let { client }: { client: Client } = $props();

  const HOUR = 60 * 60 * 1000;
  const RANGES = [
    { value: "300000", label: "5 min" },
    { value: "900000", label: "15 min" },
    { value: "3600000", label: "1 hour" },
  ] as const;

  let families = $state<MetricFamily[]>([]);
  let loaded = $state(false);
  let loading = $state(false);
  let unavailable = $state(false);
  let error = $state("");
  let filter = $state("");
  let range = $state("900000");
  /** Scrape history per family: (time, value) points, at most an hour old. */
  let history = $state<Record<string, { t: number; v: number }[]>>({});

  let shown = $derived.by(() => {
    const q = filter.trim().toLowerCase();
    if (q === "") return families;
    return families.filter(
      (f) =>
        f.name.toLowerCase().includes(q) ||
        f.type.toLowerCase().includes(q) ||
        f.help.toLowerCase().includes(q),
    );
  });

  let selected = $derived(families.find((f) => f.name === routerStore.sheet) ?? null);
  let points = $derived.by(() => {
    if (selected === null) return [];
    const since = Date.now() - Number(range);
    return (history[selected.name] ?? []).filter((p) => p.t >= since);
  });

  const columns: readonly Column<MetricFamily>[] = [
    { id: "name", label: "Family", sortable: true, mono: true },
    { id: "type", label: "Type", sortable: true, width: "w-28" },
    {
      id: "samples",
      label: "Samples",
      numeric: true,
      width: "w-24",
      value: (f) => f.samples.length,
    },
    { id: "help", label: "Description" },
  ];

  const sampleColumns: readonly Column<MetricFamily["samples"][number]>[] = [
    { id: "name", label: "Sample", mono: true },
    { id: "labels", label: "Labels", mono: true, value: (s) => labelText(s.labels) },
    { id: "value", label: "Value", numeric: true, value: (s) => valueText(s.value) },
  ];

  /** The number a family charts: its plain samples summed, else its _count. */
  function familyValue(f: MetricFamily): number {
    let own = f.samples.filter((s) => s.name === f.name);
    if (own.length === 0) own = f.samples.filter((s) => s.name === `${f.name}_count`);
    return own.reduce((sum, s) => sum + s.value, 0);
  }

  function labelText(labels: Record<string, string>): string {
    // Escaped as the exposition format writes them: \\, \" and \n.
    const esc = (v: string) => v.replace(/\\/g, "\\\\").replace(/"/g, '\\"').replace(/\n/g, "\\n");
    const parts = Object.entries(labels).map(([k, v]) => `${k}="${esc(v)}"`);
    return parts.length === 0 ? "" : `{${parts.join(", ")}}`;
  }

  function valueText(v: number): string {
    if (Number.isNaN(v)) return "NaN";
    if (v === Number.POSITIVE_INFINITY) return "+Inf";
    if (v === Number.NEGATIVE_INFINITY) return "-Inf";
    return String(v);
  }

  function record(fetched: MetricFamily[]): void {
    const now = Date.now();
    const next: Record<string, { t: number; v: number }[]> = {};
    for (const f of fetched) {
      const kept = (history[f.name] ?? []).filter((p) => p.t >= now - HOUR);
      kept.push({ t: now, v: familyValue(f) });
      next[f.name] = kept;
    }
    history = next;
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
      families = [];
      history = {};
      loaded = false;
      error = "";
      unavailable = false;
      void scrape();
    });
  });

  async function scrape(): Promise<void> {
    const gen = generation;
    loading = true;
    try {
      const fetched = await client.admin.metrics();
      if (gen !== generation) return;
      families = fetched;
      record(fetched);
      error = "";
      unavailable = false;
      loaded = true;
    } catch (err: unknown) {
      if (gen !== generation) return;
      if (err instanceof Error && err.name === "NotImplementedError") {
        unavailable = true;
      } else {
        const msg = err instanceof Error ? err.message : String(err);
        error = `Metrics did not load: ${msg}. Check that the node serves /metrics, then refresh.`;
      }
    } finally {
      if (gen === generation) loading = false;
    }
  }

  onMount(() => {
    void scrape();
    const timer = setInterval(() => void scrape(), 15000);
    return () => clearInterval(timer);
  });
</script>

<div class="flex flex-col gap-4" data-testid="metrics-page">
  <header class="flex items-start justify-between gap-4">
    <div>
      <h1 class="text-2xl font-semibold">Metrics</h1>
      <p class="text-sm text-lichen">
        The node's Prometheus metrics, scraped every 15 seconds while this page is open.
      </p>
    </div>
    {#if !unavailable}
      <Button
        icon={RefreshCw}
        busy={loading}
        onclick={() => void scrape()}
        data-testid="metrics-refresh"
      >
        Refresh
      </Button>
    {/if}
  </header>

  {#if unavailable}
    <EmptyState
      icon={ChartLine}
      title="Metrics are not available here"
      description="The desktop app has no /metrics endpoint. Connect to a server to see its metrics."
      data-testid="metrics-unavailable"
    />
  {:else}
    <div class="flex flex-wrap items-center gap-3">
      <TextInput
        type="search"
        bind:value={filter}
        placeholder="Filter by name, type or description"
        aria-label="Filter metrics"
        class="w-80"
        data-testid="metrics-filter"
      />
      <SegmentedControl
        bind:value={range}
        options={RANGES}
        label="Chart time range"
        size="sm"
        data-testid="metrics-range"
      />
    </div>

    {#if error !== ""}
      <!-- A failed scrape shows even after a good one: the table keeps the
           last good data, and the alert says it is stale. -->
      <p role="alert" class="text-sm text-wax" data-testid="metrics-error">
        {error}{loaded ? " The table shows the last successful scrape." : ""}
      </p>
    {/if}
    {#if error !== "" && !loaded}
      <!-- Nothing loaded yet: the alert above is the page. -->
    {:else if !loaded}
      <Skeleton lines={6} label="Loading metrics" />
    {:else if shown.length === 0}
      <p class="py-4 text-sm text-lichen" data-testid="metrics-empty">
        No metrics match the filter.
      </p>
    {:else}
      <div class="rounded-lg border border-pewter bg-felt">
        <Table
          {columns}
          rows={shown}
          rowkey={(f) => f.name}
          caption="Metric families"
          onrowclick={(f) => openSheet(f.name)}
          data-testid="metrics-table"
        >
          {#snippet cell(f, col)}
            {#if col.id === "name"}
              <span data-testid="metrics-family" data-family={f.name}>{f.name}</span>
            {:else if col.id === "samples"}
              {f.samples.length}
            {:else if col.id === "type"}
              {f.type}
            {:else}
              {f.help}
            {/if}
          {/snippet}
        </Table>
      </div>
    {/if}
  {/if}
</div>

<Sheet
  open={selected !== null}
  title={selected?.name ?? ""}
  description={selected?.help ?? ""}
  onclose={closeSheet}
  data-testid="metrics-sheet"
>
  {#if selected !== null}
    <div class="flex flex-col gap-4">
      <MetricChart
        {points}
        label="{selected.name} over the last {RANGES.find((r) => r.value === range)?.label}"
      />
      <Table
        columns={sampleColumns}
        rows={selected.samples}
        rowkey={(s) => s.name + labelText(s.labels)}
        caption="Samples of {selected.name}"
        data-testid="metrics-samples"
      />
    </div>
  {/if}
</Sheet>
