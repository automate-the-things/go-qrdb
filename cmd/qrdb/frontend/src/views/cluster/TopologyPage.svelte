<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  Topology (#/cluster/topology): this node and the shards it holds, with each
  replica's role and the shard's members. A row opens the shard in the sheet
  (?sheet=<shard id>) with its state hashes and Stop shard; Start shard opens
  ?sheet=start-shard.
-->
<script lang="ts">
  import type { Client, ReplicaStateHash, TopologyResponse } from "@qrdb/sdk";
  import { onMount } from "svelte";
  import { CircleAlert, Play, RefreshCw, Square } from "@lucide/svelte";
  import { showToast } from "$stores/toast.svelte.ts";
  import {
    Button,
    ConfirmDialog,
    Field,
    Sheet,
    Skeleton,
    StatusDot,
    Table,
    TextInput,
    Toggle,
  } from "../../components/ui/index.ts";
  import type { Column } from "../../components/ui/index.ts";
  import { closeSheet, openSheet, routerStore } from "../../lib/router/index.ts";
  import { errorText, parseId } from "./cluster-form.ts";

  type Shard = TopologyResponse["shards"][number];

  let { client }: { client: Client } = $props();

  let topology = $state<TopologyResponse | null>(null);
  let loading = $state(true);
  let error = $state("");

  let shards = $derived(topology?.shards ?? []);
  let selected = $derived(shards.find((s) => String(s.shardId) === routerStore.sheet) ?? null);

  let hashes = $state<ReplicaStateHash[]>([]);
  let hashesNote = $state("");
  let acting = $state(false);
  let confirmStop = $state(false);
  let startShardId = $state("");
  let startReplicaId = $state("");
  let startJoin = $state(false);
  let startMembers = $state("");
  let startError = $state("");

  // hashGen numbers the state-hash requests: only the answer to the newest
  // one may write the sheet, so a slow answer for shard A cannot land under
  // shard B's heading, nor after the sheet has closed.
  let hashGen = 0;

  $effect(() => {
    const id = selected?.shardId;
    if (id !== undefined) void loadHashes(id);
    else hashGen += 1;
  });

  async function loadHashes(shardId: number): Promise<void> {
    hashGen += 1;
    const gen = hashGen;
    hashes = [];
    hashesNote = "Loading state hashes.";
    try {
      const resp = await client.admin.stateHashes([shardId]);
      if (gen !== hashGen) return;
      hashes = resp.replicas.filter((h) => h.shardId === shardId);
      hashesNote = "";
    } catch (err: unknown) {
      if (gen !== hashGen) return;
      hashesNote = `The node did not return state hashes: ${errorText(err)}.`;
    }
  }

  function openStart(): void {
    startShardId = "";
    startReplicaId = "";
    startJoin = false;
    startMembers = "";
    startError = "";
    openSheet("start-shard");
  }

  function parseMembers(raw: string): Record<string, string> | null {
    const out: Record<string, string> = {};
    for (const part of raw
      .split(",")
      .map((p) => p.trim())
      .filter((p) => p !== "")) {
      const [id, addr] = part.split("=").map((s) => s.trim());
      if (id === undefined || parseId(id) === null || addr === undefined || addr === "")
        return null;
      out[id] = addr;
    }
    return out;
  }

  async function start(event: SubmitEvent): Promise<void> {
    event.preventDefault();
    const shardId = parseId(startShardId);
    const replicaId = parseId(startReplicaId);
    // A join forwards its anchors: a host with a Raft transport refuses a
    // join that names no existing member to take its identity from.
    const members = parseMembers(startMembers);
    if (shardId === null || replicaId === null || members === null) {
      startError = "Enter shard and replica ids of 1 or more, and members as replica=address.";
      return;
    }
    startError = "";
    acting = true;
    try {
      await client.admin.startShard({
        shardId,
        replicaId,
        join: startJoin,
        ...(Object.keys(members).length > 0 ? { members } : {}),
      });
      showToast("success", `Shard ${shardId} started`);
      closeSheet();
      await refresh();
    } catch (err: unknown) {
      showToast("error", `${errorText(err)}.`);
    } finally {
      acting = false;
    }
  }

  async function stop(): Promise<void> {
    const s = selected;
    if (s === null) return;
    acting = true;
    try {
      await client.admin.stopShard(s.shardId);
      showToast("success", `Shard ${s.shardId} stopped`);
      confirmStop = false;
      closeSheet();
      await refresh();
    } catch (err: unknown) {
      confirmStop = false;
      showToast("error", `${errorText(err)}.`);
    } finally {
      acting = false;
    }
  }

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
    <div class="flex gap-2">
      <Button variant="primary" icon={Play} onclick={openStart} data-testid="topology-start-shard"
        >Start shard</Button
      >
      <Button
        icon={RefreshCw}
        busy={loading}
        onclick={() => void refresh()}
        data-testid="topology-refresh">Refresh</Button
      >
    </div>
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
      <div>
        <dt class="text-lichen">State hashes</dt>
        <dd>
          {#if hashesNote !== ""}
            <span class="text-lichen" data-testid="topology-sheet-hashes-note">{hashesNote}</span>
          {:else if hashes.length === 0}
            <span class="text-lichen">No replica state reported.</span>
          {:else}
            <ul class="flex flex-col gap-1" data-testid="topology-sheet-hashes">
              {#each hashes as h (`${h.tenantId}-${h.replicaId}`)}
                <li>
                  <span class="font-mono">{h.tenantId || "node"}</span>
                  {#if h.error !== ""}
                    <span class="text-wax">{h.error}</span>
                  {:else}
                    <span class="tabular">index {h.appliedIndex}, {h.records} records,</span>
                    <span class="break-all font-mono">{h.hash}</span>
                  {/if}
                </li>
              {/each}
            </ul>
          {/if}
        </dd>
      </div>
    </dl>
  {/if}
  {#snippet footer()}
    <Button
      variant="danger"
      icon={Square}
      onclick={() => (confirmStop = true)}
      data-testid="topology-stop-shard">Stop shard</Button
    >
  {/snippet}
</Sheet>

<Sheet
  open={routerStore.sheet === "start-shard"}
  title="Start shard"
  description="Start a replica of a shard on this node."
  onclose={closeSheet}
  data-testid="topology-start-sheet"
>
  <form
    id="topology-start-form"
    class="flex flex-col gap-4"
    onsubmit={(e) => void start(e)}
    novalidate
  >
    <Field label="Shard id" required error={startError}>
      {#snippet control(c)}<TextInput
          {...c}
          type="number"
          bind:value={startShardId}
          data-testid="topology-start-shard"
        />{/snippet}
    </Field>
    <Field label="Replica id" required>
      {#snippet control(c)}<TextInput
          {...c}
          type="number"
          bind:value={startReplicaId}
          data-testid="topology-start-replica"
        />{/snippet}
    </Field>
    <Toggle
      bind:checked={startJoin}
      label="Join an existing shard"
      hint="Off starts a new shard with the members below; on joins through the anchor members below."
      data-testid="topology-start-join"
    />
    <Field
      label={startJoin ? "Anchor members" : "Initial members"}
      hint={startJoin
        ? "Existing members the new replica joins through, as replica=address, for example 1=node-1:7000. A node with a Raft transport needs at least one."
        : "Comma-separated replica=address, for example 1=node-1:7000, 2=node-2:7000."}
    >
      {#snippet control(c)}<TextInput
          {...c}
          mono
          bind:value={startMembers}
          data-testid="topology-start-members"
        />{/snippet}
    </Field>
  </form>
  {#snippet footer()}
    <Button
      variant="primary"
      type="submit"
      form="topology-start-form"
      busy={acting}
      data-testid="topology-start-submit">Start shard</Button
    >
  {/snippet}
</Sheet>

<ConfirmDialog
  bind:open={confirmStop}
  title="Stop shard"
  message={selected === null
    ? ""
    : `Stop shard ${selected.shardId} on this node. Its replica stops serving until the shard is started again.`}
  confirmLabel="Stop shard"
  busy={acting}
  onconfirm={stop}
  data-testid="topology-stop-confirm"
/>
