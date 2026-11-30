<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  Members section of the Cluster page: every shard's replicas as one table.
  A row opens the member sheet (?sheet=member-<shard>-<replica>) with promote,
  transfer leadership and remove. The add, observer and snapshot forms are
  sheets too (?sheet=add-member, ?sheet=add-observer, ?sheet=snapshot);
  drain and remove ask first.
-->
<script lang="ts">
  import type { Client, PeersResponse } from "@qrdb/sdk";
  import { onMount } from "svelte";
  import { Camera, Eye, LogOut, RefreshCw, UserPlus } from "@lucide/svelte";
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
  } from "../../components/ui/index.ts";
  import type { Column } from "../../components/ui/index.ts";
  import { closeSheet, openSheet, routerStore } from "../../lib/router/index.ts";
  import { errorText, parseId } from "./cluster-form.ts";

  interface Member {
    shardId: number;
    replicaId: number;
    address: string;
    isLeader: boolean;
  }

  type FormKind = "add-member" | "add-observer" | "snapshot";

  let { client }: { client: Client } = $props();

  let peers = $state<PeersResponse | null>(null);
  let loading = $state(true);
  let loadError = $state("");
  let busy = $state(false);

  let members = $derived<Member[]>(
    (peers?.shards ?? []).flatMap((s) =>
      s.peers.map((p) => ({
        shardId: s.shardId,
        replicaId: p.replicaId,
        address: p.address,
        isLeader: p.isLeader,
      })),
    ),
  );
  let selected = $derived(
    members.find((m) => `member-${m.shardId}-${m.replicaId}` === routerStore.sheet) ?? null,
  );
  let form = $derived<FormKind | null>(
    routerStore.sheet === "add-member" ||
      routerStore.sheet === "add-observer" ||
      routerStore.sheet === "snapshot"
      ? routerStore.sheet
      : null,
  );

  let shardInput = $state("");
  let replicaInput = $state("");
  let addressInput = $state("");
  let identityInput = $state("");
  let formError = $state("");

  let confirmRemove = $state(false);
  let confirmDrain = $state(false);

  const columns: Column<Member>[] = [
    { id: "shardId", label: "Shard", numeric: true, sortable: true },
    { id: "replicaId", label: "Replica", numeric: true, sortable: true },
    { id: "address", label: "Address", mono: true },
    { id: "role", label: "Role", value: (m) => (m.isLeader ? "Leader" : "Follower"), sortable: true },
  ];

  const formTitle: Record<FormKind, string> = {
    "add-member": "Add member",
    "add-observer": "Add observer",
    snapshot: "Request snapshot",
  };

  async function refresh(): Promise<void> {
    loading = true;
    try {
      peers = await client.admin.peers();
      loadError = "";
    } catch (err: unknown) {
      loadError = `The node did not return its members: ${errorText(err)}. Check the connection, then retry.`;
    } finally {
      loading = false;
    }
  }

  function openForm(kind: FormKind): void {
    shardInput = "";
    replicaInput = "";
    addressInput = "";
    identityInput = "";
    formError = "";
    openSheet(kind);
  }

  async function run(action: () => Promise<void>, done: string): Promise<boolean> {
    busy = true;
    try {
      await action();
      showToast("success", done);
      return true;
    } catch (err: unknown) {
      showToast("error", `${errorText(err)}.`);
      return false;
    } finally {
      busy = false;
    }
  }

  async function submitForm(event: SubmitEvent): Promise<void> {
    event.preventDefault();
    if (form === null) return;
    const shard = parseId(shardInput);
    if (shard === null) {
      formError = "Enter a shard id of 1 or more.";
      return;
    }
    if (form === "snapshot") {
      if (await run(() => client.admin.requestSnapshot(shard), `Snapshot requested for shard ${shard}`)) {
        closeSheet();
      }
      return;
    }
    const replica = parseId(replicaInput);
    const address = addressInput.trim();
    if (replica === null || address === "") {
      formError = "Enter a replica id of 1 or more and the node's raft address.";
      return;
    }
    formError = "";
    const ok =
      form === "add-member"
        ? await run(
            () => client.admin.addMember(shard, replica, address),
            `Member ${replica} added to shard ${shard}`,
          )
        : await run(
            () => client.admin.addObserver(shard, replica, address, identityInput.trim()),
            `Observer ${replica} added to shard ${shard}`,
          );
    if (ok) {
      closeSheet();
      await refresh();
    }
  }

  async function promote(m: Member): Promise<void> {
    if (
      await run(
        () => client.admin.promoteMember(m.shardId, m.replicaId),
        `Member ${m.replicaId} promoted in shard ${m.shardId}`,
      )
    ) {
      await refresh();
    }
  }

  async function transfer(m: Member): Promise<void> {
    if (
      await run(
        () => client.admin.transferLeadership(m.shardId, m.replicaId),
        `Leadership of shard ${m.shardId} transferred to member ${m.replicaId}`,
      )
    ) {
      await refresh();
    }
  }

  async function remove(): Promise<void> {
    const m = selected;
    if (m === null) return;
    const ok = await run(
      () => client.admin.removeMember(m.shardId, m.replicaId),
      `Member ${m.replicaId} removed from shard ${m.shardId}`,
    );
    confirmRemove = false;
    if (ok) {
      closeSheet();
      await refresh();
    }
  }

  async function drain(): Promise<void> {
    await run(() => client.admin.drain(), "Node drained");
    confirmDrain = false;
  }

  onMount(() => {
    void refresh();
  });
</script>

<section aria-labelledby="cluster-members-title" class="flex flex-col gap-3" data-testid="cluster-members">
  <div class="flex flex-wrap items-center justify-between gap-3">
    <h2 id="cluster-members-title" class="text-base font-medium">Members</h2>
    <div class="flex flex-wrap gap-2">
      <Button variant="primary" icon={UserPlus} onclick={() => openForm("add-member")} data-testid="cluster-add-member"
        >Add member</Button
      >
      <Button icon={Eye} onclick={() => openForm("add-observer")} data-testid="cluster-add-observer"
        >Add observer</Button
      >
      <Button icon={Camera} onclick={() => openForm("snapshot")} data-testid="cluster-snapshot"
        >Request snapshot</Button
      >
      <Button variant="danger" icon={LogOut} onclick={() => (confirmDrain = true)} data-testid="cluster-drain"
        >Drain node</Button
      >
      <Button icon={RefreshCw} busy={loading} onclick={() => void refresh()} data-testid="cluster-members-refresh"
        >Refresh</Button
      >
    </div>
  </div>

  {#if loadError !== ""}
    <p role="alert" class="rounded-lg border border-wax px-4 py-3 text-sm" data-testid="cluster-members-error">
      {loadError}
    </p>
  {/if}

  {#if peers === null}
    {#if loadError === ""}<Skeleton lines={3} label="Loading members" />{/if}
  {:else}
    <Table
      {columns}
      rows={members}
      rowkey={(m) => `${m.shardId}-${m.replicaId}`}
      caption="Members"
      filterable={members.length > 10}
      onrowclick={(m) => openSheet(`member-${m.shardId}-${m.replicaId}`)}
      data-testid="cluster-member"
    >
      {#snippet cell(m, col)}
        {#if col.id === "role"}
          <StatusDot tone={m.isLeader ? "ok" : "neutral"} label={m.isLeader ? "Leader" : "Follower"} />
        {:else}
          {String((m as unknown as Record<string, unknown>)[col.id] ?? "")}
        {/if}
      {/snippet}
      {#snippet empty()}No members yet. Add a member to grow a shard.{/snippet}
    </Table>
  {/if}
</section>

<Sheet
  open={selected !== null}
  title={selected === null ? "" : `Member ${selected.replicaId} of shard ${selected.shardId}`}
  description={selected === null ? "" : selected.isLeader ? "This member leads the shard." : "This member follows."}
  onclose={closeSheet}
  data-testid="cluster-member-sheet"
>
  {#if selected !== null}
    {@const m = selected}
    <dl class="flex flex-col gap-3 text-sm">
      <div>
        <dt class="text-lichen">Raft address</dt>
        <dd class="font-mono">{m.address}</dd>
      </div>
    </dl>
  {/if}
  {#snippet footer()}
    {#if selected !== null}
      {@const m = selected}
      <div class="flex flex-wrap gap-2">
        <Button {busy} onclick={() => void promote(m)} data-testid="cluster-member-promote">Promote</Button>
        {#if !m.isLeader}
          <Button {busy} onclick={() => void transfer(m)} data-testid="cluster-member-transfer"
            >Transfer leadership</Button
          >
        {/if}
        <Button variant="danger" onclick={() => (confirmRemove = true)} data-testid="cluster-member-remove"
          >Remove member</Button
        >
      </div>
    {/if}
  {/snippet}
</Sheet>

<Sheet
  open={form !== null}
  title={form === null ? "" : formTitle[form]}
  description={form === "snapshot"
    ? "The shard's leader writes a snapshot of its state."
    : form === "add-observer"
      ? "An observer receives the log but does not vote."
      : "The new member joins the shard as a voter."}
  onclose={closeSheet}
  data-testid="cluster-form-sheet"
>
  <form id="cluster-member-form" class="flex flex-col gap-4" onsubmit={(e) => void submitForm(e)} novalidate>
    <Field label="Shard id" required error={formError}>
      {#snippet control(c)}<TextInput {...c} type="number" bind:value={shardInput} data-testid="cluster-form-shard" />{/snippet}
    </Field>
    {#if form !== "snapshot"}
      <Field label="Replica id" required>
        {#snippet control(c)}<TextInput {...c} type="number" bind:value={replicaInput} data-testid="cluster-form-replica" />{/snippet}
      </Field>
      <Field label="Raft address" hint="Host and port, for example node-4:7000." required>
        {#snippet control(c)}<TextInput {...c} mono bind:value={addressInput} data-testid="cluster-form-address" />{/snippet}
      </Field>
    {/if}
    {#if form === "add-observer"}
      <Field label="Identity" hint="The observer's certificate identity, when the cluster checks it.">
        {#snippet control(c)}<TextInput {...c} mono bind:value={identityInput} data-testid="cluster-form-identity" />{/snippet}
      </Field>
    {/if}
  </form>
  {#snippet footer()}
    {#if form !== null}
      <Button variant="primary" type="submit" form="cluster-member-form" {busy} data-testid="cluster-form-submit"
        >{formTitle[form]}</Button
      >
    {/if}
  {/snippet}
</Sheet>

<ConfirmDialog
  bind:open={confirmRemove}
  title="Remove member"
  message={selected === null
    ? ""
    : `Remove member ${selected.replicaId} from shard ${selected.shardId}. It stops receiving the shard's log.`}
  confirmLabel="Remove member"
  {busy}
  onconfirm={remove}
  data-testid="cluster-remove-confirm"
/>

<ConfirmDialog
  bind:open={confirmDrain}
  title="Drain node"
  message="Drain this node: it hands off leadership of every shard it leads and stops taking new requests."
  confirmLabel="Drain node"
  {busy}
  onconfirm={drain}
  data-testid="cluster-drain-confirm"
/>
