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

  Time series: the database's metrics, then one metric's points over a time
  range with its aggregate, rich query and retention sections. The metric
  is at ?sheet=ts-metric-<metric>, a point at ?sheet=ts-point-<metric>/<ns>
  and the write sheet at ?sheet=ts-write.
-->
<script lang="ts">
  import type { Client } from "@qrdb/sdk";
  import { untrack } from "svelte";
  import { AreaChart, ArrowLeft, LineChart, Plus, RefreshCw, ScatterChart, Trash2, TrendingUp } from "@lucide/svelte";
  import {
    Button,
    ConfirmDialog,
    EmptyState,
    Field,
    IconButton,
    Sheet,
    Table,
    TextInput,
    Toggle,
  } from "../../components/ui/index.ts";
  import type { Column } from "../../components/ui/index.ts";
  import { closeSheet, openSheet, routerStore } from "../../lib/router/index.ts";
  import { showToast } from "../../stores/toast.svelte.ts";
  import TimeSeriesChart from "../../components/timeseries/TimeSeriesChart.svelte";
  import TimeSeriesAggregateSection from "../../components/timeseries/TimeSeriesAggregateSection.svelte";
  import TimeSeriesRichQuerySection from "../../components/timeseries/TimeSeriesRichQuerySection.svelte";
  import TimeSeriesRetentionSection from "../../components/timeseries/TimeSeriesRetentionSection.svelte";
  import TimeSeriesWriteSheet from "../../components/timeseries/TimeSeriesWriteSheet.svelte";
  import {
    METRIC_SHEET,
    POINT_SHEET,
    WRITE_SHEET,
    errMessage,
    formatTags,
    formatTimestamp,
    fromDateTimeLocal,
    toDateTimeLocal,
    type TimeSeriesRow,
  } from "../../components/timeseries/ts.ts";

  let { client }: { client: Client } = $props();

  const timeSeries = $derived(client.timeSeries);

  const PRESETS = [
    { label: "1h", ms: 3_600_000 },
    { label: "6h", ms: 21_600_000 },
    { label: "24h", ms: 86_400_000 },
    { label: "7d", ms: 604_800_000 },
    { label: "30d", ms: 2_592_000_000 },
  ];
  const CHART_TYPES = [
    { value: "line", label: "Line chart", icon: LineChart },
    { value: "area", label: "Area chart", icon: AreaChart },
    { value: "scatter", label: "Scatter chart", icon: ScatterChart },
  ] as const;

  interface MetricRow {
    name: string;
  }

  let metrics: string[] = $state([]);
  let loading = $state(false);
  let prefix = $state("");

  let selected: string | null = $state(null);
  let points: TimeSeriesRow[] = $state([]);
  let pointsLoading = $state(false);
  let pointsGen = 0;

  let rangeStartMs = $state(Date.now() - 3_600_000);
  let rangeEndMs = $state(Date.now());
  let rangeStartInput = $state("");
  let rangeEndInput = $state("");

  let showChart = $state(true);
  let chartType: "line" | "area" | "scatter" = $state("line");

  let deleteTarget: string | null = $state(null);

  const metricRows = $derived(metrics.map((name): MetricRow => ({ name })));
  const chartData = $derived(points.map((p) => ({ timestamp: Math.round(p.timestampNs / 1_000_000), value: p.value })));
  const startNs = $derived(rangeStartMs * 1_000_000);
  const endNs = $derived(rangeEndMs * 1_000_000);

  // The point sheet names its metric and timestamp: ts-point-<metric>/<ns>.
  const pointRef = $derived.by((): { metric: string; ns: number } | null => {
    const s = routerStore.sheet;
    if (!s.startsWith(POINT_SHEET)) return null;
    const rest = s.slice(POINT_SHEET.length);
    const at = rest.lastIndexOf("/");
    if (at <= 0) return null;
    const ns = Number(rest.slice(at + 1));
    // Nanosecond timestamps pass 2^53, so not isSafeInteger: the sheet holds
    // the same double's decimal form, which reads back to that double.
    return Number.isInteger(ns) ? { metric: rest.slice(0, at), ns } : null;
  });
  const selectedPoint = $derived(
    pointRef === null ? null : (points.find((p) => p.metric === pointRef.metric && p.timestampNs === pointRef.ns) ?? null),
  );

  const metricColumns: Column<MetricRow>[] = [
    { id: "name", label: "Metric", sortable: true, mono: true, value: (r) => r.name },
    { id: "actions", label: "Actions", width: "w-16" },
  ];
  const pointColumns: Column<TimeSeriesRow>[] = [
    { id: "metric", label: "Metric", sortable: true, mono: true, value: (r) => r.metric },
    { id: "timestamp", label: "Timestamp", sortable: true, value: (r) => r.timestampNs },
    { id: "value", label: "Value", sortable: true, numeric: true, mono: true, value: (r) => r.value },
    { id: "tags", label: "Tags", mono: true, value: (r) => formatTags(r.tags) },
  ];

  function metricSheet(metric: string): string {
    return `${METRIC_SHEET}${metric}`;
  }

  async function loadMetrics(): Promise<void> {
    const ts = timeSeries;
    if (ts === null) return;
    loading = true;
    try {
      const resp = await ts.listMetrics({ prefix });
      metrics = resp?.metrics ? [...resp.metrics] : [];
    } catch (err: unknown) {
      showToast("error", errMessage(err));
      metrics = [];
    } finally {
      loading = false;
    }
  }

  async function loadPoints(metric: string): Promise<void> {
    const ts = timeSeries;
    if (ts === null) return;
    const gen = ++pointsGen;
    pointsLoading = true;
    try {
      const resp = await ts.query({ metric, startNs, endNs });
      if (gen !== pointsGen) return;
      points = (resp?.points ?? []).map((p) => ({
        metric: p.metric,
        timestampNs: p.timestampNs,
        value: p.value,
        tags: p.tags ?? [],
      }));
    } catch (err: unknown) {
      if (gen !== pointsGen) return;
      showToast("error", errMessage(err));
      points = [];
    } finally {
      if (gen === pointsGen) pointsLoading = false;
    }
  }

  function setRange(startMs: number, endMs: number): void {
    rangeStartMs = startMs;
    rangeEndMs = endMs;
    rangeStartInput = toDateTimeLocal(startMs);
    rangeEndInput = toDateTimeLocal(endMs);
  }

  function setPreset(ms: number): void {
    const now = Date.now();
    setRange(now - ms, now);
    if (selected !== null) void loadPoints(selected);
  }

  function applyCustomRange(): void {
    setRange(fromDateTimeLocal(rangeStartInput), fromDateTimeLocal(rangeEndInput));
    if (selected !== null) void loadPoints(selected);
  }

  // Show a metric: the last hour of its points.
  function show(metric: string): void {
    selected = metric;
    points = [];
    const now = Date.now();
    setRange(now - 3_600_000, now);
    void loadPoints(metric);
  }

  function clearSelection(): void {
    selected = null;
    points = [];
    pointsGen++;
    pointsLoading = false;
  }

  // The route says which metric is shown: a metric or point sheet names
  // it, no sheet is the list, and the write sheet keeps what is shown.
  function followSheet(sheet: string): void {
    if (sheet === WRITE_SHEET) return;
    let metric: string | null = null;
    if (sheet.startsWith(METRIC_SHEET)) metric = sheet.slice(METRIC_SHEET.length);
    else if (sheet.startsWith(POINT_SHEET)) metric = pointRef?.metric ?? null;
    if (metric === null || metric === "") {
      if (selected !== null) clearSelection();
      return;
    }
    if (metric !== selected) show(metric);
  }

  async function refresh(): Promise<void> {
    await loadMetrics();
    if (selected !== null) await loadPoints(selected);
  }

  async function written(metric: string): Promise<void> {
    if (selected !== null) openSheet(metricSheet(selected));
    else closeSheet();
    await loadMetrics();
    if (selected === metric) await loadPoints(metric);
  }

  async function confirmDelete(): Promise<void> {
    const ts = timeSeries;
    if (deleteTarget === null || ts === null) return;
    const metric = deleteTarget;
    deleteTarget = null;
    loading = true;
    try {
      await ts.deleteSeries({ metric });
      showToast("success", `Deleted metric "${metric}"`);
      if (selected === metric) closeSheet();
      await loadMetrics();
    } catch (err: unknown) {
      showToast("error", errMessage(err));
    } finally {
      loading = false;
    }
  }

  $effect(() => {
    void client;
    untrack(() => void loadMetrics());
  });

  $effect(() => {
    const sheet = routerStore.sheet;
    untrack(() => followSheet(sheet));
  });
</script>

<div class="flex flex-col gap-6">
  <header class="flex flex-wrap items-start justify-between gap-4">
    <div>
      <h1 class="text-2xl font-semibold text-bone">Time series</h1>
      <p class="mt-1 text-sm text-lichen">
        {selected !== null ? `Browsing data points for "${selected}".` : "Browse, write and manage time series data."}
      </p>
    </div>
    <div class="flex items-center gap-2">
      {#if selected !== null}
        <Button variant="ghost" icon={ArrowLeft} onclick={closeSheet}>Back to metrics</Button>
      {/if}
      <Button icon={RefreshCw} busy={loading || pointsLoading} onclick={() => void refresh()}>Refresh</Button>
      <Button variant="primary" icon={Plus} disabled={timeSeries === null} onclick={() => openSheet(WRITE_SHEET)}>Write</Button>
    </div>
  </header>

  {#if timeSeries === null}
    <EmptyState icon={TrendingUp} title="No time series API" description="This connection's SDK has no time series client." />
  {:else if selected === null}
    <form
      class="flex flex-wrap items-end gap-3"
      onsubmit={(e) => {
        e.preventDefault();
        void loadMetrics();
      }}
    >
      <div class="w-full max-w-md">
        <Field label="Metric prefix">
          {#snippet control(a)}<TextInput {...a} mono placeholder="Filter by metric prefix" bind:value={prefix} />{/snippet}
        </Field>
      </div>
      <Button type="submit" busy={loading}>Search</Button>
      <span class="ml-auto text-sm text-lichen tabular-nums">{metrics.length} metrics</span>
    </form>

    <Table
      caption="Metrics"
      columns={metricColumns}
      rows={metricRows}
      rowkey={(r) => r.name}
      pageSize={25}
      onrowclick={(r) => openSheet(metricSheet(r.name))}
      data-testid="ts-metrics"
    >
      {#snippet cell(r, col)}
        {#if col.id === "actions"}
          <IconButton
            icon={Trash2}
            size="sm"
            variant="danger"
            label="Delete metric {r.name}"
            onclick={(e: MouseEvent) => {
              e.stopPropagation();
              deleteTarget = r.name;
            }}
          />
        {:else}
          {r.name}
        {/if}
      {/snippet}
      {#snippet empty()}
        <EmptyState
          icon={TrendingUp}
          title="No metrics found"
          description="Write your first data point to get started."
          actionLabel="Write"
          onaction={() => openSheet(WRITE_SHEET)}
        />
      {/snippet}
    </Table>
  {:else}
    <section class="flex flex-wrap items-end gap-3 rounded-lg border border-pewter bg-felt p-4" aria-label="Time range">
      <div class="flex items-center gap-1" role="group" aria-label="Range presets">
        {#each PRESETS as preset (preset.label)}
          <Button
            size="sm"
            variant={rangeEndMs - rangeStartMs === preset.ms ? "primary" : "ghost"}
            onclick={() => setPreset(preset.ms)}>{preset.label}</Button
          >
        {/each}
      </div>
      <form
        class="flex flex-wrap items-end gap-2"
        onsubmit={(e) => {
          e.preventDefault();
          applyCustomRange();
        }}
      >
        <Field label="From">
          {#snippet control(a)}<TextInput {...a} type="datetime-local" mono size="sm" bind:value={rangeStartInput} />{/snippet}
        </Field>
        <Field label="To">
          {#snippet control(a)}<TextInput {...a} type="datetime-local" mono size="sm" bind:value={rangeEndInput} />{/snippet}
        </Field>
        <Button type="submit" variant="primary" size="sm" busy={pointsLoading}>Query</Button>
      </form>
    </section>

    {#if points.length > 0}
      <div class="flex flex-wrap items-center gap-3">
        <Toggle label="Chart" bind:checked={showChart} />
        {#if showChart}
          <div class="flex items-center gap-1" role="group" aria-label="Chart type">
            {#each CHART_TYPES as t (t.value)}
              <IconButton icon={t.icon} label={t.label} pressed={chartType === t.value} onclick={() => (chartType = t.value)} />
            {/each}
          </div>
        {/if}
        <span class="ml-auto text-sm text-lichen tabular-nums">{points.length} data points</span>
      </div>
      {#if showChart}
        <div class="rounded-lg border border-pewter bg-felt p-4">
          <TimeSeriesChart data={chartData} {chartType} loading={pointsLoading} label="{selected} over the time range" />
        </div>
      {/if}
    {/if}

    <Table
      caption="Data points"
      columns={pointColumns}
      rows={points}
      rowkey={(r) => `${r.metric}-${r.timestampNs}`}
      pageSize={10}
      onrowclick={(r) => openSheet(`${POINT_SHEET}${r.metric}/${r.timestampNs}`)}
      data-testid="ts-points"
    >
      {#snippet cell(r, col)}
        {#if col.id === "timestamp"}
          {formatTimestamp(r.timestampNs / 1_000_000)}
        {:else if col.id === "metric"}
          {r.metric}
        {:else if col.id === "value"}
          {r.value}
        {:else}
          {formatTags(r.tags)}
        {/if}
      {/snippet}
      {#snippet empty()}
        <EmptyState icon={TrendingUp} title="No data points found" description="Nothing in this time range. Widen it or write a point." />
      {/snippet}
    </Table>

    {#key selected}
      <TimeSeriesAggregateSection {timeSeries} metric={selected} {startNs} {endNs} />
      <TimeSeriesRichQuerySection {timeSeries} metric={selected} {startNs} {endNs} />
      <TimeSeriesRetentionSection {timeSeries} metric={selected} />
    {/key}
  {/if}
</div>

{#if timeSeries !== null}
  <TimeSeriesWriteSheet
    open={routerStore.sheet === WRITE_SHEET}
    {timeSeries}
    onclose={() => (selected !== null ? openSheet(metricSheet(selected)) : closeSheet())}
    onwritten={(m) => void written(m)}
  />
{/if}

<Sheet
  open={pointRef !== null}
  title="Data point"
  onclose={() => (pointRef !== null ? openSheet(metricSheet(pointRef.metric)) : closeSheet())}
  data-testid="ts-point-sheet"
>
  {#if selectedPoint !== null}
    <dl class="grid grid-cols-[auto_1fr] gap-x-6 gap-y-3 text-sm">
      <dt class="text-lichen">Metric</dt>
      <dd class="font-mono text-bone">{selectedPoint.metric}</dd>
      <dt class="text-lichen">Value</dt>
      <dd class="font-mono text-bone tabular-nums">{selectedPoint.value}</dd>
      <dt class="text-lichen">Timestamp</dt>
      <dd class="text-bone">
        {formatTimestamp(selectedPoint.timestampNs / 1_000_000)}
        <span class="block font-mono text-xs text-lichen">{selectedPoint.timestampNs} ns</span>
      </dd>
      {#if selectedPoint.tags.length > 0}
        <dt class="text-lichen">Tags</dt>
        <dd>
          <ul class="flex flex-wrap gap-1">
            {#each selectedPoint.tags as tag, i (i)}
              <li class="rounded-sm border border-outline px-1.5 font-mono text-xs text-bone">{tag.key}={tag.value}</li>
            {/each}
          </ul>
        </dd>
      {/if}
    </dl>
  {:else if pointsLoading}
    <p class="text-sm text-lichen">Reading the point…</p>
  {:else}
    <p class="text-sm text-lichen">This point is not in the selected time range.</p>
  {/if}
</Sheet>

<ConfirmDialog
  open={deleteTarget !== null}
  title="Delete metric"
  message={`Delete all data for "${deleteTarget ?? ""}"? This cannot be undone.`}
  confirmLabel="Delete"
  danger
  onconfirm={confirmDelete}
  oncancel={() => (deleteTarget = null)}
  data-testid="ts-delete-confirm"
/>
