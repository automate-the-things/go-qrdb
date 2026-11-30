<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  Rebalance (#/rebalance): how evenly the shards are spread over the nodes, a
  dry-run plan of shard moves, executing that plan, and the statistics of any
  shard (?sheet=shard-stats-<id>).
-->
<script lang="ts">
  import type {
    Client,
    ImbalanceReport,
    NodeLoad,
    RebalanceMove,
    RebalancePlan,
    RebalanceResult,
    ShardStatsResponse,
  } from "@qrdb/sdk";
  import { onMount } from "svelte";
  import { BarChart3, Play, RefreshCw, Route } from "@lucide/svelte";
  import { showToast } from "$stores/toast.svelte.ts";
  import { Button, ConfirmDialog, Field, Sheet, Skeleton, Table, TextInput } from "../../components/ui/index.ts";
  import type { Column } from "../../components/ui/index.ts";
  import { closeSheet, openSheet, routerStore } from "../../lib/router/index.ts";
  import { errorText, parseId } from "./cluster-form.ts";

  let { client }: { client: Client } = $props();

  let report = $state<ImbalanceReport | null>(null);
  let reportError = $state("");
  let reportBusy = $state(false);

  let plan = $state<RebalancePlan | null>(null);
  let maxMoves = $state("10");
  let targetBalance = $state("0.1");
  let planError = $state("");
  let planBusy = $state(false);

  let confirmExecute = $state(false);
  let executeBusy = $state(false);
  let lastResult = $state<RebalanceResult | null>(null);

  let shardIdInput = $state("");
  let shardIdError = $state("");
  let stats = $state<ShardStatsResponse | null>(null);
  let statsError = $state("");
  let statsLoading = $state(false);
  // Identity of the latest stats lookup: closing the sheet or opening another
  // shard bumps it, so a response that settles afterwards changes nothing.
  let statsRequest = 0;

  let statsShard = $derived.by(() => {
    const m = /^shard-stats-(\d+)$/.exec(routerStore.sheet ?? "");
    return m === null ? null : parseId(m[1]);
  });

  const nodeColumns: Column<NodeLoad>[] = [
    { id: "nodeId", label: "Node", mono: true, sortable: true },
    { id: "address", label: "Address", mono: true },
    { id: "shardCount", label: "Shards", numeric: true, sortable: true },
    { id: "leaderCount", label: "Leaders", numeric: true, sortable: true },
    { id: "totalKeys", label: "Keys", numeric: true, sortable: true },
    { id: "totalBytes", label: "Size", numeric: true, sortable: true, value: (r) => formatBytes(r.totalBytes) },
  ];

  const moveColumns: Column<RebalanceMove>[] = [
    { id: "shardId", label: "Shard", numeric: true, sortable: true },
    { id: "fromNode", label: "From", mono: true },
    { id: "toNode", label: "To", mono: true },
    { id: "estimatedBytes", label: "Estimated size", numeric: true, value: (r) => formatBytes(r.estimatedBytes) },
  ];

  function formatBytes(bytes: number): string {
    if (bytes < 1024) return `${bytes} B`;
    const units = ["KB", "MB", "GB", "TB"];
    let value = bytes / 1024;
    let i = 0;
    while (value >= 1024 && i < units.length - 1) {
      value /= 1024;
      i += 1;
    }
    return `${value.toFixed(1)} ${units[i]}`;
  }

  async function loadReport(): Promise<void> {
    reportBusy = true;
    try {
      report = await client.rebalance.getImbalanceReport();
      reportError = "";
    } catch (err: unknown) {
      reportError = `The node did not return its load report: ${errorText(err)}. Check the connection, then refresh.`;
      showToast("error", `${errorText(err)}.`);
    } finally {
      reportBusy = false;
    }
  }

  async function generatePlan(event: SubmitEvent): Promise<void> {
    event.preventDefault();
    const moves = parseId(maxMoves);
    const balance = Number(String(targetBalance ?? "").trim());
    if (moves === null || String(targetBalance ?? "").trim() === "" || !(balance >= 0 && balance <= 1)) {
      planError = "Enter at least 1 move, and a target balance from 0 to 1.";
      return;
    }
    planError = "";
    planBusy = true;
    try {
      plan = await client.rebalance.createPlan({ maxMoves: moves, targetBalance: balance, dryRun: true });
      lastResult = null;
      showToast("success", `Plan generated: ${plan.moves.length} move(s), about ${plan.estimatedDuration}`);
    } catch (err: unknown) {
      showToast("error", `${errorText(err)}.`);
    } finally {
      planBusy = false;
    }
  }

  async function executePlan(): Promise<void> {
    if (plan === null) return;
    executeBusy = true;
    try {
      lastResult = await client.rebalance.execute(plan);
      showToast(
        lastResult.movesFailed === 0 ? "success" : "warning",
        `Plan executed: ${lastResult.movesCompleted} moved, ${lastResult.movesFailed} failed, in ${lastResult.duration}`,
      );
      plan = null;
      confirmExecute = false;
      await loadReport();
    } catch (err: unknown) {
      showToast("error", `${errorText(err)}.`);
    } finally {
      executeBusy = false;
    }
  }

  function showStats(event: SubmitEvent): void {
    event.preventDefault();
    const id = parseId(shardIdInput);
    if (id === null) {
      shardIdError = "Enter a shard id, 1 or more.";
      return;
    }
    shardIdError = "";
    openSheet(`shard-stats-${id}`);
  }

  async function loadStats(shardId: number): Promise<void> {
    const request = ++statsRequest;
    stats = null;
    statsError = "";
    statsLoading = true;
    try {
      const s = await client.rebalance.getShardStats(shardId);
      if (request === statsRequest) stats = s;
    } catch (err: unknown) {
      if (request === statsRequest) statsError = `The node did not return the shard's statistics: ${errorText(err)}.`;
    } finally {
      if (request === statsRequest) statsLoading = false;
    }
  }

  $effect(() => {
    const id = statsShard;
    if (id === null) {
      statsRequest++;
      statsLoading = false;
      return;
    }
    void loadStats(id);
  });

  onMount(() => {
    void loadReport();
  });
</script>

<div class="flex flex-col gap-8" data-testid="rebalance-page">
  <header class="flex flex-wrap items-start justify-between gap-3">
    <div>
      <h1 class="text-2xl font-semibold">Rebalance</h1>
      <p class="text-sm text-lichen">How evenly the shards are spread over the nodes, and the moves that even them out.</p>
    </div>
    <Button icon={RefreshCw} busy={reportBusy} onclick={() => void loadReport()} data-testid="rebalance-refresh"
      >Refresh report</Button
    >
  </header>

  <section aria-labelledby="rebalance-load-title" class="flex flex-col gap-4" data-testid="rebalance-report">
    <h2 id="rebalance-load-title" class="text-base font-medium">Node load</h2>
    {#if reportError !== "" && report === null}
      <p role="alert" class="text-sm" data-testid="rebalance-report-error">{reportError}</p>
    {:else if report === null}
      <Skeleton lines={3} label="Loading the load report" />
    {:else}
      <dl class="grid grid-cols-1 gap-4 sm:grid-cols-3">
        <div class="rounded-lg border border-pewter bg-felt px-4 py-3">
          <dt class="text-sm text-lichen">Imbalance score</dt>
          <dd class="font-mono text-xl" data-testid="rebalance-score">{report.imbalanceScore.toFixed(3)}</dd>
        </div>
        <div class="rounded-lg border border-pewter bg-felt px-4 py-3">
          <dt class="text-sm text-lichen">Nodes</dt>
          <dd class="font-mono text-xl">{report.nodes.length}</dd>
        </div>
        <div class="rounded-lg border border-pewter bg-felt px-4 py-3">
          <dt class="text-sm text-lichen">Hotspots</dt>
          <dd class="font-mono text-xl">{(report.hotspots ?? []).length}</dd>
        </div>
      </dl>
      {#if (report.hotspots ?? []).length > 0}
        <p role="status" class="text-sm" data-testid="rebalance-hotspots">
          Hotspots: {(report.hotspots ?? []).join(", ")}
        </p>
      {/if}
      <Table columns={nodeColumns} rows={report.nodes} rowkey={(r) => r.nodeId} caption="Node load" data-testid="rebalance-node">
        {#snippet empty()}The node reported no load data.{/snippet}
      </Table>
    {/if}
  </section>

  <section aria-labelledby="rebalance-plan-title" class="flex flex-col gap-4" data-testid="rebalance-plan">
    <h2 id="rebalance-plan-title" class="text-base font-medium">Plan</h2>
    <form class="flex flex-col gap-4 sm:flex-row sm:items-end" onsubmit={(e) => void generatePlan(e)} novalidate>
      <Field label="Max moves" required error={planError}>
        {#snippet control(c)}<TextInput {...c} type="number" bind:value={maxMoves} data-testid="rebalance-max-moves" />{/snippet}
      </Field>
      <Field label="Target balance" hint="From 0 (perfectly even) to 1." required>
        {#snippet control(c)}<TextInput {...c} type="number" bind:value={targetBalance} data-testid="rebalance-target" />{/snippet}
      </Field>
      <Button variant="primary" type="submit" icon={Route} busy={planBusy} data-testid="rebalance-generate"
        >Generate plan</Button
      >
    </form>

    {#if plan !== null}
      <p class="text-sm" data-testid="rebalance-plan-summary">
        Current imbalance {plan.currentImbalance.toFixed(3)}, {plan.moves.length} move(s), about {plan.estimatedDuration}.
      </p>
      <Table
        columns={moveColumns}
        rows={plan.moves}
        rowkey={(r) => `${r.shardId}-${r.fromNode}-${r.toNode}`}
        caption="Planned moves"
        onrowclick={(r) => {
          shardIdInput = String(r.shardId);
          openSheet(`shard-stats-${r.shardId}`);
        }}
        data-testid="rebalance-move"
      >
        {#snippet empty()}The cluster is already balanced. No moves are needed.{/snippet}
      </Table>
      {#if plan.moves.length > 0}
        <div>
          <Button variant="primary" icon={Play} onclick={() => (confirmExecute = true)} data-testid="rebalance-execute"
            >Execute plan</Button
          >
        </div>
      {/if}
    {/if}

    {#if lastResult !== null}
      <dl class="grid grid-cols-2 gap-3 text-sm sm:grid-cols-4" data-testid="rebalance-result">
        <div><dt class="text-lichen">Moves completed</dt><dd class="font-mono">{lastResult.movesCompleted}</dd></div>
        <div><dt class="text-lichen">Moves failed</dt><dd class="font-mono">{lastResult.movesFailed}</dd></div>
        <div><dt class="text-lichen">Duration</dt><dd class="font-mono">{lastResult.duration}</dd></div>
        <div><dt class="text-lichen">Final imbalance</dt><dd class="font-mono">{lastResult.finalImbalance.toFixed(3)}</dd></div>
      </dl>
    {/if}
  </section>

  <section aria-labelledby="rebalance-stats-title" class="flex flex-col gap-4" data-testid="shard-stats-card">
    <h2 id="rebalance-stats-title" class="text-base font-medium">Shard statistics</h2>
    <form class="flex flex-col gap-4 sm:flex-row sm:items-end" onsubmit={showStats} novalidate>
      <Field label="Shard id" required error={shardIdError}>
        {#snippet control(c)}<TextInput {...c} type="number" bind:value={shardIdInput} data-testid="shard-stats-id" />{/snippet}
      </Field>
      <Button type="submit" icon={BarChart3} data-testid="shard-stats-show">Show shard statistics</Button>
    </form>
  </section>
</div>

<Sheet
  open={statsShard !== null}
  title={statsShard === null ? "" : `Shard ${statsShard} statistics`}
  description="Size and replicas of the shard, as its leader reports them."
  onclose={closeSheet}
  data-testid="shard-stats-panel"
>
  {#if statsLoading}
    <div data-testid="shard-stats-loading"><Skeleton lines={4} label="Loading shard statistics" /></div>
  {:else if statsError !== ""}
    <p role="alert" class="text-sm" data-testid="shard-stats-error">{statsError}</p>
  {:else if stats !== null}
    <dl class="flex flex-col gap-3 text-sm" data-testid="shard-stats-fields">
      <div><dt class="text-lichen">Shard id</dt><dd class="font-mono">{stats.shardId}</dd></div>
      <div><dt class="text-lichen">Keys</dt><dd class="font-mono">{stats.keyCount}</dd></div>
      <div><dt class="text-lichen">Size</dt><dd class="font-mono">{formatBytes(stats.byteCount)} ({stats.byteCount} bytes)</dd></div>
      <div><dt class="text-lichen">Leader replica</dt><dd class="font-mono">{stats.leaderId}</dd></div>
      <div><dt class="text-lichen">Replicas</dt><dd class="font-mono">{stats.replicaCount}</dd></div>
    </dl>
  {/if}
</Sheet>

<ConfirmDialog
  bind:open={confirmExecute}
  title="Execute plan"
  message={plan === null ? "" : `Execute ${plan.moves.length} shard move(s). Live data moves between nodes.`}
  confirmLabel="Execute plan"
  busy={executeBusy}
  onconfirm={executePlan}
  data-testid="rebalance-execute-confirm"
/>
