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

  The rich query section: tag filters, an optional aggregation, interval,
  group by and limit over the page's time range. The page keys it by
  metric.
-->
<script lang="ts">
  import type { AggFunc, TSDataPoint, TSTag } from "@qrdb/sdk";
  import { Button, Field, Select, Table, TextInput } from "../ui/index.ts";
  import type { Column } from "../ui/index.ts";
  import { showToast } from "../../stores/toast.svelte.ts";
  import { OPTIONAL_AGG_OPTIONS, errMessage, formatTags, parseDurationNs, parseTags, type TimeSeriesClient } from "./ts.ts";

  let {
    timeSeries,
    metric,
    startNs,
    endNs,
  }: { timeSeries: TimeSeriesClient; metric: string; startNs: number; endNs: number } = $props();

  interface RichGroup {
    id: number;
    tags: readonly TSTag[];
    points: readonly TSDataPoint[];
    aggregatedValue?: number;
  }
  interface RichPoint extends TSDataPoint {
    id: number;
  }
  interface RichResult {
    points: RichPoint[];
    aggregatedValue?: number;
    groups: RichGroup[];
  }

  let tags = $state("");
  let aggregation = $state("0");
  let interval = $state("");
  let groupBy = $state("");
  let limit = $state("");
  let percentile = $state("95");
  let result: RichResult | null = $state(null);
  let loading = $state(false);
  let live = true;

  const pointColumns: Column<RichPoint>[] = [
    { id: "ts", label: "Timestamp", mono: true, value: (p) => p.timestampNs },
    { id: "value", label: "Value", numeric: true, mono: true, value: (p) => p.value },
    { id: "tags", label: "Tags", mono: true, value: (p) => formatTags(p.tags) },
  ];
  const groupColumns: Column<RichGroup>[] = [
    { id: "group", label: "Group", mono: true, value: (g) => formatTags(g.tags) },
    { id: "points", label: "Points", numeric: true, mono: true, value: (g) => g.points.length },
    { id: "aggregated", label: "Aggregated", numeric: true, mono: true, value: (g) => g.aggregatedValue ?? "" },
  ];

  async function run(): Promise<void> {
    const intervalNs = parseDurationNs(interval);
    if (interval.trim() !== "" && intervalNs === null) {
      showToast("warning", "Interval must be a duration like 30s, 5m, 1h or 1d.");
      return;
    }
    const lim = limit.trim() === "" ? null : parseInt(limit, 10);
    if (lim !== null && (Number.isNaN(lim) || lim < 0)) {
      showToast("warning", "Limit must be a non-negative integer.");
      return;
    }
    const agg = Number(aggregation);
    const pct = agg === 6 ? parseFloat(percentile) : null;
    if (pct !== null && (Number.isNaN(pct) || pct < 0 || pct > 100)) {
      showToast("warning", "Percentile must be between 0 and 100.");
      return;
    }
    const filters = parseTags(tags);
    const groups = groupBy
      .split(",")
      .map((s) => s.trim())
      .filter((s) => s !== "");
    loading = true;
    try {
      const resp = await timeSeries.richQuery({
        metric,
        startNs,
        endNs,
        ...(filters.length > 0 ? { tags: filters } : {}),
        ...(agg !== 0 ? { aggregation: agg as AggFunc } : {}),
        ...(intervalNs !== null ? { intervalNs } : {}),
        ...(groups.length > 0 ? { groupBy: groups } : {}),
        ...(lim !== null ? { limit: lim } : {}),
        ...(pct !== null ? { percentile: pct } : {}),
      });
      if (!live) return;
      result = {
        points: (resp?.points ?? []).map((p, id) => ({ ...p, id })),
        ...(resp?.aggregatedValue !== undefined ? { aggregatedValue: resp.aggregatedValue } : {}),
        groups: (resp?.groupedResults ?? []).map((g, id) => ({
          id,
          tags: g.tags ?? [],
          points: g.points ?? [],
          ...(g.aggregatedValue !== undefined ? { aggregatedValue: g.aggregatedValue } : {}),
        })),
      };
    } catch (err: unknown) {
      if (!live) return;
      showToast("error", errMessage(err));
      result = null;
    } finally {
      if (live) loading = false;
    }
  }

  $effect(() => () => {
    live = false;
  });
</script>

<section class="flex flex-col gap-3 rounded-lg border border-pewter bg-felt p-4" aria-labelledby="ts-rich-h" data-testid="ts-rich-card">
  <h2 id="ts-rich-h" class="text-sm font-semibold text-bone">Rich query</h2>
  <form
    id="ts-rich-form"
    class="grid grid-cols-1 gap-3 md:grid-cols-3"
    onsubmit={(e) => {
      e.preventDefault();
      void run();
    }}
  >
    <Field label="Tag filters">
      {#snippet control(a)}<TextInput {...a} mono placeholder="host=node1,region=us-east" bind:value={tags} data-testid="ts-rich-tags" />{/snippet}
    </Field>
    <Field label="Aggregation">
      {#snippet control(a)}<Select {...a} options={OPTIONAL_AGG_OPTIONS} bind:value={aggregation} data-testid="ts-rich-aggregation" />{/snippet}
    </Field>
    <Field label="Interval">
      {#snippet control(a)}<TextInput {...a} mono placeholder="5m" bind:value={interval} data-testid="ts-rich-interval" />{/snippet}
    </Field>
    <Field label="Group by tags">
      {#snippet control(a)}<TextInput {...a} mono placeholder="host,region" bind:value={groupBy} data-testid="ts-rich-groupby" />{/snippet}
    </Field>
    <Field label="Limit">
      {#snippet control(a)}<TextInput {...a} mono placeholder="No limit" bind:value={limit} data-testid="ts-rich-limit" />{/snippet}
    </Field>
    {#if aggregation === "6"}
      <Field label="Percentile">
        {#snippet control(a)}<TextInput {...a} mono placeholder="95" bind:value={percentile} data-testid="ts-rich-percentile" />{/snippet}
      </Field>
    {/if}
  </form>
  <div class="flex items-center gap-3">
    <Button variant="primary" type="submit" form="ts-rich-form" busy={loading} data-testid="ts-rich-run">Run rich query</Button>
    <span class="text-xs text-lichen">Uses the selected time range.</span>
  </div>

  {#if result}
    <div class="flex flex-col gap-3" data-testid="ts-rich-result">
      {#if result.aggregatedValue !== undefined}
        <p class="text-sm text-bone">
          Aggregated value:
          <span class="font-mono" data-testid="ts-rich-aggregated">{result.aggregatedValue}</span>
        </p>
      {/if}
      <p class="text-sm text-bone" data-testid="ts-rich-point-count">{result.points.length} points</p>
      {#if result.points.length > 0}
        <Table caption="Rich query points" columns={pointColumns} rows={result.points} rowkey={(p) => String(p.id)} pageSize={20} data-testid="ts-rich-points" />
      {/if}
      {#if result.groups.length > 0}
        <Table caption="Rich query groups" columns={groupColumns} rows={result.groups} rowkey={(g) => String(g.id)} data-testid="ts-rich-groups" />
      {/if}
    </div>
  {/if}
</section>
