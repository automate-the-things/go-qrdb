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

  The maintenance section: rebuild the index, compact the namespace, follow
  each job, and read the index statistics. The page keys it by namespace,
  so a job id never outlives the namespace that started it.
-->
<script lang="ts">
  import { BarChart3, Box, RefreshCw } from "@lucide/svelte";
  import { Button } from "../ui/index.ts";
  import { showToast } from "../../stores/toast.svelte.ts";
  import { errMessage, indexStatsView, type VectorClient } from "./vector.ts";

  let { vector, namespace }: { vector: VectorClient; namespace: string } = $props();

  let rebuildJobId = $state("");
  let rebuildProgress: unknown = $state(null);
  let compactJobId = $state("");
  let compactProgress: unknown = $state(null);
  let stats: unknown = $state(null);
  let busy = $state("");
  let live = true;

  const parsedStats = $derived(stats === null ? null : indexStatsView(stats));

  async function act(what: string, call: () => Promise<void>): Promise<void> {
    busy = what;
    try {
      await call();
    } catch (err: unknown) {
      if (live) showToast("error", errMessage(err));
    } finally {
      if (live) busy = "";
    }
  }

  const rebuild = (): Promise<void> =>
    act("rebuild", async () => {
      const r = await vector.rebuildIndex({ namespace });
      if (!live) return;
      rebuildJobId = r.jobId;
      rebuildProgress = null;
      showToast("success", `Index rebuild started for namespace "${namespace}" (job: ${r.jobId}).`);
    });

  const rebuildStatus = (): Promise<void> =>
    act("rebuild-progress", async () => {
      const p = await vector.getRebuildProgress({ namespace, jobId: rebuildJobId });
      if (live) rebuildProgress = p;
    });

  const compact = (): Promise<void> =>
    act("compact", async () => {
      const r = await vector.compactNamespace({ namespace });
      if (!live) return;
      compactJobId = r.jobId;
      compactProgress = null;
      showToast("success", `Compaction started for namespace "${namespace}" (job: ${r.jobId}).`);
    });

  const compactStatus = (): Promise<void> =>
    act("compact-progress", async () => {
      const p = await vector.getCompactionProgress({ namespace, jobId: compactJobId });
      if (live) compactProgress = p;
    });

  const loadStats = (): Promise<void> =>
    act("stats", async () => {
      const s = await vector.getIndexStats({ namespace });
      if (live) stats = s;
    });

  $effect(() => () => {
    live = false;
  });
</script>

{#snippet raw(label: string, value: unknown, testid: string)}
  <details class="text-xs text-lichen">
    <summary class="cursor-pointer">{label}</summary>
    <pre class="mt-2 max-h-64 overflow-auto rounded-sm bg-basalt p-2 font-mono whitespace-pre-wrap text-bone" data-testid={testid}>{JSON.stringify(value, null, 2)}</pre>
  </details>
{/snippet}

<div class="grid grid-cols-1 gap-4 lg:grid-cols-2">
  <section class="flex flex-col gap-3 rounded-lg border border-pewter bg-felt p-4" aria-labelledby="vec-rebuild-h" data-testid="vector-rebuild">
    <div>
      <h2 id="vec-rebuild-h" class="text-sm font-semibold text-bone">Rebuild index</h2>
      <p class="mt-1 text-xs text-lichen">Rebuilds the namespace index from its stored vectors.</p>
    </div>
    <div class="flex flex-wrap items-center gap-2">
      <Button variant="primary" size="sm" icon={RefreshCw} busy={busy === "rebuild"} disabled={busy !== ""} onclick={rebuild}>Rebuild</Button>
      {#if rebuildJobId !== ""}
        <Button size="sm" busy={busy === "rebuild-progress"} disabled={busy !== ""} onclick={rebuildStatus}>Get progress</Button>
        <span class="font-mono text-xs text-lichen" data-testid="vector-rebuild-job">Job {rebuildJobId}</span>
      {/if}
    </div>
    {#if rebuildProgress !== null}
      {@render raw("Rebuild progress (raw)", rebuildProgress, "vector-rebuild-progress")}
    {/if}
  </section>

  <section class="flex flex-col gap-3 rounded-lg border border-pewter bg-felt p-4" aria-labelledby="vec-compact-h" data-testid="vector-compact">
    <div>
      <h2 id="vec-compact-h" class="text-sm font-semibold text-bone">Compact</h2>
      <p class="mt-1 text-xs text-lichen">Reclaims the space of deleted vectors.</p>
    </div>
    <div class="flex flex-wrap items-center gap-2">
      <Button variant="primary" size="sm" icon={Box} busy={busy === "compact"} disabled={busy !== ""} onclick={compact}>Compact</Button>
      {#if compactJobId !== ""}
        <Button size="sm" busy={busy === "compact-progress"} disabled={busy !== ""} onclick={compactStatus}>Get progress</Button>
        <span class="font-mono text-xs text-lichen" data-testid="vector-compact-job">Job {compactJobId}</span>
      {/if}
    </div>
    {#if compactProgress !== null}
      {@render raw("Compaction progress (raw)", compactProgress, "vector-compact-progress")}
    {/if}
  </section>

  <section class="flex flex-col gap-3 rounded-lg border border-pewter bg-felt p-4 lg:col-span-2" aria-labelledby="vec-stats-h" data-testid="vector-stats">
    <div class="flex items-center gap-2">
      <h2 id="vec-stats-h" class="text-sm font-semibold text-bone">Index statistics</h2>
      <div class="ml-auto">
        <Button size="sm" icon={BarChart3} busy={busy === "stats"} disabled={busy !== ""} onclick={loadStats}>Load stats</Button>
      </div>
    </div>
    {#if parsedStats}
      <dl class="grid grid-cols-[auto_1fr] gap-x-6 gap-y-2 text-sm" data-testid="vector-stats-list">
        <dt class="text-lichen">Total vectors</dt>
        <dd class="font-mono text-bone tabular-nums" data-testid="vector-stats-total">{parsedStats.totalVectors}</dd>
        <dt class="text-lichen">Dimensions</dt>
        <dd class="font-mono text-bone tabular-nums" data-testid="vector-stats-dimensions">{parsedStats.dimensions}</dd>
        <dt class="text-lichen">Index type</dt>
        <dd class="text-bone" data-testid="vector-stats-index">{parsedStats.indexType}</dd>
        <dt class="text-lichen">Distance metric</dt>
        <dd class="text-bone" data-testid="vector-stats-metric">{parsedStats.distanceMetric}</dd>
        <dt class="text-lichen">Last rebuilt</dt>
        <dd class="font-mono text-bone" data-testid="vector-stats-rebuilt">{parsedStats.lastRebuilt}</dd>
      </dl>
      {@render raw("Raw JSON", stats, "vector-stats-raw")}
    {:else}
      <p class="text-sm text-lichen">Load the statistics to see the index state.</p>
    {/if}
  </section>
</div>
