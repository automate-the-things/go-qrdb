<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  Topology (#/cluster/topology): this node and the shards it holds, with each
  replica's role and the shard's members. A row opens the shard in the sheet
  (?sheet=<shard id>).
-->
<script lang="ts">
  import type { Client, TopologyResponse } from "@qrdb/sdk";
  import { onMount } from "svelte";
  import { CircleAlert, RefreshCw } from "@lucide/svelte";
  import { Button, Sheet, Skeleton, StatusDot, Table } from "../../components/ui/index.ts";
  import type { Column } from "../../components/ui/index.ts";
  import { closeSheet, openSheet, routerStore } from "../../lib/router/index.ts";

  type Shard = TopologyResponse["shards"][number];

  let { client }: { client: Client } = $props();

  let topology = $state<TopologyResponse | null>(null);
  let loading = $state(true);
  let error = $state("");

  let shards = $derived(topology?.shards ?? []);
  let selected = $derived(shards.find((s) => String(s.shardId) === routerStore.sheet) ?? null);

  const columns: Column<Shard>[] = [
    { id: "shardId", label: "Shard", numeric: true, sortable: true },
    { id: "replicaId", label: "Replica", numeric: true, sortable: true },
    {
      id: "role",
      label: "Role",
      value: (s) => (s.isLeader ? "Leader" : "Follower"),
      sortable: true,
    },
    { id: "leaderId", label: "Leader", numeric: true },
    {
      id: "members",
      label: "Members",
      mono: true,
      value: (s) =>
        members(s)
          .map(([id, addr]) => `${id}: ${addr}`)
          .join(" "),
    },
  ];

  function members(s: Shard): [string, string][] {
    return Object.entries(s.nodes ?? {});
  }

  async function refresh(): Promise<void> {
    loading = true;
    try {
      topology = await client.admin.getTopology();
      error = "";
    } catch (err: unknown) {
      const msg = err instanceof Error ? err.message : String(err);
      error = `The node did not return its topology: ${msg}. Check the connection, then retry.`;
    } finally {
      loading = false;
    }
  }

  onMount(() => {
    void refresh();
  });
</script>

<div class="flex flex-col gap-6" data-testid="topology-page">
  <header class="flex items-start justify-between gap-4">
    <div>
      <h1 class="text-2xl font-semibold">Topology</h1>
      <p class="text-sm text-lichen">The shards this node holds and where their replicas live.</p>
    </div>
    <Button
      icon={RefreshCw}
      busy={loading}
      onclick={() => void refresh()}
      data-testid="topology-refresh">Refresh</Button
    >
  </header>

  {#if error !== ""}
    <div
      role="alert"
      class="flex items-start gap-3 rounded-lg border border-wax px-4 py-3 text-sm"
      data-testid="topology-error"
    >
      <CircleAlert class="h-5 w-5 shrink-0 text-wax" aria-hidden="true" />
      <p class="flex-1">{error}</p>
    </div>
  {/if}

  {#if topology === null}
    {#if error === ""}<Skeleton lines={4} label="Loading topology" />{/if}
  {:else}
    <section
      aria-labelledby="topology-node-title"
      class="rounded-lg border border-pewter bg-felt"
      data-testid="topology-node-summary"
    >
      <h2 id="topology-node-title" class="border-b border-pewter px-4 py-3 text-base font-medium">
        Node
      </h2>
      <dl class="grid grid-cols-1 gap-x-6 gap-y-3 px-4 py-4 text-sm sm:grid-cols-3">
        <div>
          <dt class="text-lichen">Node id</dt>
          <dd class="font-mono" data-testid="topology-node-id">{topology.nodeId}</dd>
        </div>
        <div>
          <dt class="text-lichen">Raft address</dt>
          <dd class="font-mono" data-testid="topology-raft-address">{topology.raftAddress}</dd>
        </div>
        <div>
          <dt class="text-lichen">Shards</dt>
          <dd class="tabular" data-testid="topology-shard-count">{topology.shardCount}</dd>
        </div>
      </dl>
    </section>

    <section
      aria-labelledby="topology-shards-title"
      class="flex flex-col gap-3"
      data-testid="topology-shards-table"
    >
      <h2 id="topology-shards-title" class="text-base font-medium">Shard placement</h2>
      <Table
        {columns}
        rows={shards}
        rowkey={(s) => String(s.shardId)}
        caption="Shard placement"
        filterable={shards.length > 10}
        onrowclick={(s) => openSheet(String(s.shardId))}
        data-testid="topology-shard"
      >
        {#snippet cell(s, col)}
          {#if col.id === "role"}
            <span data-testid="topology-shard-role">
              <StatusDot
                tone={s.isLeader ? "ok" : "neutral"}
                label={s.isLeader ? "Leader" : "Follower"}
              />
            </span>
          {:else if col.id === "members"}
            <span class="flex flex-col gap-0.5 text-xs">
              {#each members(s) as [id, addr] (id)}<span>{id}: {addr}</span>{/each}
            </span>
          {:else}
            {String((s as unknown as Record<string, unknown>)[col.id] ?? "")}
          {/if}
        {/snippet}
        {#snippet empty()}No shards on this node.{/snippet}
      </Table>
    </section>
  {/if}
</div>

<Sheet
  open={selected !== null}
  title={selected === null ? "" : `Shard ${selected.shardId}`}
  description={selected === null
    ? ""
    : selected.isLeader
      ? "This node leads it."
      : "This node follows."}
  onclose={closeSheet}
  data-testid="topology-sheet"
>
  {#if selected !== null}
    <dl class="flex flex-col gap-3 text-sm">
      <div>
        <dt class="text-lichen">Replica on this node</dt>
        <dd class="tabular">{selected.replicaId}</dd>
      </div>
      <div>
        <dt class="text-lichen">Leader replica</dt>
        <dd class="tabular">{selected.leaderId}</dd>
      </div>
      <div>
        <dt class="text-lichen">Members</dt>
        <dd>
          <ul class="flex flex-col gap-1 font-mono" data-testid="topology-sheet-members">
            {#each members(selected) as [id, addr] (id)}<li>{id}: {addr}</li>{/each}
          </ul>
        </dd>
      </div>
    </dl>
  {/if}
</Sheet>
