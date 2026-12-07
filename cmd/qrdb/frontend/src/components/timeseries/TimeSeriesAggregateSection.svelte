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

  The aggregate section: one function over the metric in buckets of an
  interval, across the page's time range. The page keys it by metric, so a
  new metric starts it afresh.
-->
<script lang="ts">
  import type { AggFunc } from "@qrdb/sdk";
  import { Button, Field, Select, Table, TextInput } from "../ui/index.ts";
  import type { Column } from "../ui/index.ts";
  import { showToast } from "../../stores/toast.svelte.ts";
  import TimeSeriesChart from "./TimeSeriesChart.svelte";
  import {
    AGG_OPTIONS,
    aggName,
    durationHint,
    errMessage,
    formatTimestamp,
    parseDurationNs,
    type TimeSeriesClient,
  } from "./ts.ts";

  let {
    timeSeries,
    metric,
    startNs,
    endNs,
  }: { timeSeries: TimeSeriesClient; metric: string; startNs: number; endNs: number } = $props();

  interface Bucket {
    timestampNs: number;
    value: number;
    count: number;
  }

  let fn = $state("1");
  let interval = $state("1m");
  let results: Bucket[] = $state([]);
  let ran = $state(false);
  let loading = $state(false);
  let live = true;

  const columns: Column<Bucket>[] = [
    { id: "bucket", label: "Bucket", mono: true, value: (b) => b.timestampNs },
    { id: "value", label: "Value", numeric: true, mono: true, value: (b) => b.value },
    { id: "count", label: "Count", numeric: true, mono: true, value: (b) => b.count },
  ];

  const chartData = $derived(results.map((b) => ({ timestamp: Math.round(b.timestampNs / 1_000_000), value: b.value })));

  async function run(): Promise<void> {
    const intervalNs = parseDurationNs(interval);
    if (interval.trim() !== "" && intervalNs === null) {
      showToast("warning", "Interval must be a duration like 30s, 5m, 1h or 1d.");
      return;
    }
    loading = true;
    try {
      const resp = await timeSeries.aggregate({
        metric,
        startNs,
        endNs,
        function: Number(fn) as AggFunc,
        ...(intervalNs !== null ? { intervalNs } : {}),
      });
      if (!live) return;
      results = (resp?.results ?? []).map((r) => ({ timestampNs: r.timestampNs, value: r.value, count: r.count }));
      ran = true;
    } catch (err: unknown) {
      if (!live) return;
      showToast("error", errMessage(err));
      results = [];
    } finally {
      if (live) loading = false;
    }
  }

  $effect(() => () => {
    live = false;
  });
</script>

<section class="flex flex-col gap-3 rounded-lg border border-pewter bg-felt p-4" aria-labelledby="ts-agg-h" data-testid="ts-aggregate-card">
  <h2 id="ts-agg-h" class="text-sm font-semibold text-bone">Aggregate</h2>
  <form
    class="flex flex-wrap items-end gap-3"
    onsubmit={(e) => {
      e.preventDefault();
      void run();
    }}
  >
    <div class="w-40">
      <Field label="Function">
        {#snippet control(a)}<Select {...a} options={AGG_OPTIONS} bind:value={fn} data-testid="ts-agg-function" />{/snippet}
      </Field>
    </div>
    <div class="w-56">
      <Field label="Interval" hint={durationHint(interval)}>
        {#snippet control(a)}<TextInput {...a} mono placeholder="1m" bind:value={interval} data-testid="ts-agg-interval" />{/snippet}
      </Field>
    </div>
    <Button variant="primary" type="submit" busy={loading} data-testid="ts-agg-run">Aggregate</Button>
  </form>
  <p class="text-xs text-lichen">Uses the selected time range.</p>

  {#if ran}
    {#if results.length === 0}
      <p class="text-sm text-lichen" data-testid="ts-agg-empty">No buckets.</p>
    {:else}
      <TimeSeriesChart data={chartData} size="sm" series={2} label="{metric} {aggName(Number(fn))} by bucket" />
      <Table caption="Aggregate buckets" {columns} rows={results} rowkey={(b) => String(b.timestampNs)} data-testid="ts-agg-results">
        {#snippet cell(b, col)}
          {#if col.id === "bucket"}
            <span class="text-bone">{formatTimestamp(b.timestampNs / 1_000_000)}</span>
            <span class="block text-lichen">{b.timestampNs} ns</span>
          {:else if col.id === "value"}
            <span data-testid="ts-agg-value">{b.value}</span>
          {:else}
            {b.count}
          {/if}
        {/snippet}
      </Table>
    {/if}
  {/if}
</section>
