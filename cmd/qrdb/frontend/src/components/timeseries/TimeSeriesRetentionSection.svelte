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

  The retention section: the metric's current retention policy and a form
  to set one. The page keys it by metric, so a response for an earlier
  metric never lands here.
-->
<script lang="ts">
  import type { AggFunc } from "@qrdb/sdk";
  import { untrack } from "svelte";
  import { Button, Field, Select, Skeleton, TextInput } from "../ui/index.ts";
  import { showToast } from "../../stores/toast.svelte.ts";
  import {
    OPTIONAL_AGG_OPTIONS,
    aggName,
    durationHint,
    errMessage,
    formatDurationNs,
    parseDurationNs,
    type TimeSeriesClient,
  } from "./ts.ts";

  let { timeSeries, metric }: { timeSeries: TimeSeriesClient; metric: string } = $props();

  interface RetentionView {
    durationNs: number;
    resolutionNs?: number;
    aggregation?: number;
  }

  let retention: RetentionView | null = $state(null);
  let loaded = $state(false);
  let loading = $state(false);
  // The last lookup's failure; "" once one succeeds. Distinct from
  // retention === null, which means the server has no policy.
  let error = $state("");
  let duration = $state("7d");
  let resolution = $state("");
  let aggregation = $state("0");
  let live = true;

  async function load(): Promise<void> {
    loading = true;
    loaded = false;
    error = "";
    try {
      const resp = await timeSeries.getRetention({ metric });
      if (!live) return;
      // The engine answers an unset policy with an empty one (duration 0),
      // which the embedded transport and the Wails binding pass through; REST
      // already reports none. A zero or absent duration is no policy.
      const raw = resp?.policy ?? null;
      const p = raw !== null && (raw.durationNs ?? 0) > 0 ? raw : null;
      retention =
        p === null
          ? null
          : {
              durationNs: p.durationNs,
              ...(p.resolutionNs !== undefined ? { resolutionNs: p.resolutionNs } : {}),
              ...(p.aggregation !== undefined ? { aggregation: p.aggregation as number } : {}),
            };
      loaded = true;
    } catch (err: unknown) {
      if (!live) return;
      // Not "no policy": the server may well have one the client could not
      // read. The section shows the failure with a retry.
      showToast("error", errMessage(err));
      retention = null;
      error = errMessage(err);
    } finally {
      if (live) loading = false;
    }
  }

  async function save(): Promise<void> {
    const durationNs = parseDurationNs(duration);
    if (durationNs === null || durationNs <= 0) {
      showToast("warning", "Duration must be a positive duration like 12h or 30d.");
      return;
    }
    const resolutionNs = parseDurationNs(resolution);
    if (resolution.trim() !== "" && resolutionNs === null) {
      showToast("warning", "Resolution must be a duration like 1m or 1h.");
      return;
    }
    const agg = Number(aggregation);
    loading = true;
    try {
      await timeSeries.setRetention({
        metric,
        policy: {
          durationNs,
          ...(resolutionNs !== null ? { resolutionNs } : {}),
          ...(agg !== 0 ? { aggregation: agg as AggFunc } : {}),
        },
      });
      showToast("success", `Retention set for "${metric}".`);
    } catch (err: unknown) {
      showToast("error", errMessage(err));
      if (live) loading = false;
      return;
    }
    if (live) await load();
  }

  $effect(() => {
    untrack(() => void load());
    return () => {
      live = false;
    };
  });
</script>

<section class="flex flex-col gap-3 rounded-lg border border-pewter bg-felt p-4" aria-labelledby="ts-ret-h" data-testid="ts-retention-card">
  <h2 id="ts-ret-h" class="text-sm font-semibold text-bone">Retention</h2>
  <div class="text-sm text-bone" data-testid="ts-retention-current">
    {#if loading && !loaded}
      <Skeleton lines={1} label="Reading the retention policy" />
    {:else if error !== ""}
      <div class="flex items-center gap-2 text-wax-fg" data-testid="ts-retention-error">
        <span>Current policy unavailable: {error}</span>
        <Button variant="ghost" size="sm" onclick={() => void load()} data-testid="ts-retention-retry">Retry</Button>
      </div>
    {:else if retention === null}
      <span data-testid="ts-retention-none">Current policy: none</span>
    {:else}
      <dl class="grid grid-cols-[auto_1fr] gap-x-6 gap-y-1">
        <dt class="text-lichen">Duration</dt>
        <dd>
          <span data-testid="ts-retention-duration">{formatDurationNs(retention.durationNs)}</span>
          <span class="font-mono text-xs text-lichen">{retention.durationNs} ns</span>
        </dd>
        {#if retention.resolutionNs !== undefined && retention.resolutionNs > 0}
          <dt class="text-lichen">Resolution</dt>
          <dd>
            <span data-testid="ts-retention-resolution">{formatDurationNs(retention.resolutionNs)}</span>
            <span class="font-mono text-xs text-lichen">{retention.resolutionNs} ns</span>
          </dd>
        {/if}
        {#if retention.aggregation !== undefined && retention.aggregation !== 0}
          <dt class="text-lichen">Downsample aggregation</dt>
          <dd data-testid="ts-retention-aggregation">{aggName(retention.aggregation)}</dd>
        {/if}
      </dl>
    {/if}
  </div>
  <form
    class="flex flex-wrap items-end gap-3"
    onsubmit={(e) => {
      e.preventDefault();
      void save();
    }}
  >
    <div class="w-56">
      <Field label="Duration" hint={durationHint(duration)}>
        {#snippet control(a)}<TextInput {...a} mono placeholder="7d" bind:value={duration} data-testid="ts-retention-duration-input" />{/snippet}
      </Field>
    </div>
    <div class="w-56">
      <Field label="Resolution" hint={durationHint(resolution)}>
        {#snippet control(a)}<TextInput {...a} mono placeholder="Optional, like 1h" bind:value={resolution} data-testid="ts-retention-resolution-input" />{/snippet}
      </Field>
    </div>
    <div class="w-40">
      <Field label="Aggregation">
        {#snippet control(a)}<Select {...a} options={OPTIONAL_AGG_OPTIONS} bind:value={aggregation} data-testid="ts-retention-aggregation-input" />{/snippet}
      </Field>
    </div>
    <Button variant="primary" type="submit" busy={loading} data-testid="ts-retention-save">Set retention</Button>
  </form>
</section>
