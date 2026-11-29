<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  The node barrier's cluster seal record and any cluster migration in
  flight. A sealed record is cleared once, from any unsealed node, after
  each node has unsealed with its own credential.
-->
<script lang="ts">
  import type { ClusterMigration, ClusterSeal } from "@qrdb/sdk";
  import { Button, Table } from "../../../components/ui/index.ts";
  import type { Column } from "../../../components/ui/types.ts";
  import KeysNotice from "./KeysNotice.svelte";

  type MigrationNode = NonNullable<ClusterMigration["nodes"]>[number];

  let {
    clusterSeal,
    clusterMigration,
    clusterHeld,
    busy,
    onclear,
  }: {
    clusterSeal: ClusterSeal | null;
    clusterMigration: ClusterMigration | null;
    clusterHeld: boolean;
    busy: boolean;
    onclear: () => void;
  } = $props();

  const nodeColumns: Column<MigrationNode>[] = [
    { id: "nodeId", label: "Node", mono: true },
    { id: "step", label: "Step", value: (n) => n.step ?? "—" },
    { id: "phase", label: "Phase", value: (n) => n.phase ?? "—" },
    { id: "attempts", label: "Attempts", numeric: true, value: (n) => n.attempts ?? 0 },
    { id: "detail", label: "Detail", value: (n) => n.detail ?? "" },
  ];
</script>

{#if clusterSeal?.active}
  <div class="flex flex-col gap-2 border-t border-pewter pt-3" data-testid="cluster-seal-status">
    <h3 class="text-sm font-semibold text-bone">Cluster seal</h3>
    {#if clusterHeld}
      <p class="max-w-[80ch] text-sm text-bone" data-testid="cluster-seal-held">
        Cluster seal: this node is unsealed but not serving. A cluster seal holds it, or it cannot
        confirm the seal records; read the record from a serving node.
      </p>
    {:else}
      <p class="max-w-[80ch] text-sm text-bone">
        Cluster seal: record {clusterSeal.sealed ? "sealed" : "clear"}
        (epoch <span class="tabular-nums">{clusterSeal.epoch}</span>); this node is {clusterSeal.local ?? "unknown"}.
      </p>
    {/if}
    {#if clusterSeal.principal || clusterSeal.node || clusterSeal.at}
      <dl class="grid grid-cols-[max-content_1fr] gap-x-4 gap-y-1 text-sm" data-testid="cluster-seal-record">
        {#if clusterSeal.principal}
          <dt class="text-lichen">Written by</dt>
          <dd class="font-mono text-bone" data-testid="cluster-seal-principal">
            {clusterSeal.principal}{clusterSeal.principalTenant ? ` (tenant ${clusterSeal.principalTenant})` : ""}
          </dd>
        {/if}
        {#if clusterSeal.node}
          <dt class="text-lichen">Through node</dt>
          <dd class="font-mono text-bone" data-testid="cluster-seal-node">{clusterSeal.node}</dd>
        {/if}
        {#if clusterSeal.at}
          <dt class="text-lichen">At</dt>
          <dd class="font-mono text-bone" data-testid="cluster-seal-at">{clusterSeal.at}</dd>
        {/if}
      </dl>
    {/if}
    {#if clusterSeal.sealed}
      <KeysNotice tone="info">
        The node barrier is sealed cluster-wide. Unseal each node with its own credential, then
        clear the seal once from any unsealed node.
      </KeysNotice>
      <div>
        <Button variant="primary" size="sm" {busy} disabled={busy} onclick={onclear} data-testid="cluster-unseal-btn">
          Clear cluster seal
        </Button>
      </div>
    {/if}
  </div>
{/if}

{#if clusterMigration}
  <div class="flex flex-col gap-2 border-t border-pewter pt-3" data-testid="cluster-migration-status">
    <h3 class="text-sm font-semibold text-bone">Cluster migration</h3>
    <p class="text-sm text-bone">
      Cluster migration{clusterMigration.target ? ` to ${clusterMigration.target}` : ""}:
      <span class="tabular-nums" data-testid="cluster-migration-progress">{clusterMigration.acked} of {clusterMigration.total}</span>
      owners confirmed.
    </p>
    <dl class="grid grid-cols-[max-content_1fr] gap-x-4 gap-y-1 text-sm tabular-nums">
      {#if clusterMigration.target}
        <dt class="text-lichen">Target</dt>
        <dd class="font-mono text-bone" data-testid="cluster-migration-target">{clusterMigration.target}</dd>
      {/if}
      {#if clusterMigration.generation !== undefined}
        <dt class="text-lichen">Generation</dt>
        <dd class="font-mono text-bone" data-testid="cluster-migration-generation">{clusterMigration.generation}</dd>
      {/if}
      <dt class="text-lichen">Confirmed</dt>
      <dd class="font-mono text-bone" data-testid="cluster-migration-acked">{clusterMigration.acked}</dd>
      <dt class="text-lichen">Owners</dt>
      <dd class="font-mono text-bone" data-testid="cluster-migration-total">{clusterMigration.total}</dd>
    </dl>
    {#if clusterMigration.unconfirmed}
      <KeysNotice tone="warn" data-testid="cluster-migration-unconfirmed">
        The migration record could not be read just now; the figures may be stale.
      </KeysNotice>
    {/if}
    {#if clusterMigration.nodes && clusterMigration.nodes.length > 0}
      <Table
        columns={nodeColumns}
        rows={clusterMigration.nodes}
        rowkey={(n) => n.nodeId}
        caption="Migration progress by node"
        data-testid="cluster-migration-nodes"
      />
    {/if}
  </div>
{/if}
