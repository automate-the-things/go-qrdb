<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  Joins section of the Cluster page: mint a join token for a new node, review
  the join requests waiting for an operator (?sheet=join-<id> to approve or
  reject one), and retire a join identity (?sheet=retire-identity).
-->
<script lang="ts">
  import type { Client, MintJoinTokenResponse, PendingJoinRequest } from "@qrdb/sdk";
  import { NotImplementedError, isDesktop } from "@qrdb/sdk";
  import { onMount } from "svelte";
  import { Copy, KeyRound, RefreshCw, UserX } from "@lucide/svelte";
  import { showToast } from "$stores/toast.svelte.ts";
  import {
    Button,
    ConfirmDialog,
    Field,
    Sheet,
    Table,
    TextInput,
  } from "../../components/ui/index.ts";
  import type { Column } from "../../components/ui/index.ts";
  import { closeSheet, openSheet, routerStore } from "../../lib/router/index.ts";
  import { errorText, parseId } from "./cluster-form.ts";

  let { client }: { client: Client } = $props();

  let mintable = $state(!isDesktop());
  let nodeIdInput = $state("");
  let ttlInput = $state("");
  let mintError = $state("");
  let minted = $state<MintJoinTokenResponse | null>(null);

  let requests = $state<PendingJoinRequest[]>([]);
  let requestsNote = $state("");
  let busy = $state(false);

  let approveNodeId = $state("");
  let rejectReason = $state("");
  let confirmReject = $state(false);

  let retireNodeId = $state("");
  let retireReason = $state("");
  let retireError = $state("");
  let confirmRetire = $state(false);

  let selected = $derived(requests.find((r) => `join-${r.id}` === routerStore.sheet) ?? null);
  let retireOpen = $derived(routerStore.sheet === "retire-identity");

  const columns: Column<PendingJoinRequest>[] = [
    { id: "id", label: "Request", mono: true },
    { id: "nodeUri", label: "Node", mono: true, value: (r) => r.nodeUri ?? "" },
    { id: "replicaId", label: "Replica", numeric: true, value: (r) => r.replicaId ?? "" },
    { id: "submittedAt", label: "Submitted", sortable: true },
    { id: "expiresAt", label: "Expires", sortable: true },
  ];

  async function loadRequests(): Promise<void> {
    try {
      requests = await client.admin.listJoinRequests();
      requestsNote = "";
    } catch (err: unknown) {
      requests = [];
      requestsNote =
        err instanceof NotImplementedError
          ? "This connection cannot review join requests. Connect to the node over its REST endpoint to review them."
          : `The node did not return its join requests: ${errorText(err)}. Check the connection, then retry.`;
    }
  }

  async function mint(event: SubmitEvent): Promise<void> {
    event.preventDefault();
    const nodeId = nodeIdInput.trim();
    const ttlText = String(ttlInput ?? "").trim();
    const ttl = ttlText === "" ? undefined : parseId(ttlText);
    if (nodeId === "" || ttl === null) {
      mintError = "Enter the new node's id, and a TTL in whole seconds or none.";
      return;
    }
    mintError = "";
    busy = true;
    try {
      minted = await client.admin.mintJoinToken(nodeId, ttl);
      showToast("success", `Join token minted for ${nodeId}`);
    } catch (err: unknown) {
      showToast("error", `${errorText(err)}.`);
    } finally {
      busy = false;
    }
  }

  async function copyToken(): Promise<void> {
    if (minted === null) return;
    try {
      await navigator.clipboard.writeText(minted.token);
      showToast("success", "Join token copied");
    } catch {
      showToast(
        "error",
        "The browser blocked the clipboard. Select the token and copy it by hand.",
      );
    }
  }

  async function act(action: () => Promise<void>, done: string): Promise<boolean> {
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

  function openRequest(r: PendingJoinRequest): void {
    approveNodeId = "";
    rejectReason = "";
    openSheet(`join-${r.id}`);
  }

  async function approve(): Promise<void> {
    const r = selected;
    const nodeId = approveNodeId.trim();
    if (r === null || nodeId === "") return;
    if (await act(() => client.admin.approveJoinRequest(r.id, nodeId), "Join request approved")) {
      closeSheet();
      await loadRequests();
    }
  }

  async function reject(): Promise<void> {
    const r = selected;
    if (r === null) return;
    const ok = await act(
      () => client.admin.rejectJoinRequest(r.id, rejectReason.trim()),
      "Join request rejected",
    );
    confirmReject = false;
    if (ok) {
      closeSheet();
      await loadRequests();
    }
  }

  function askRetire(event: SubmitEvent): void {
    event.preventDefault();
    if (retireNodeId.trim() === "" || retireReason.trim() === "") {
      retireError = "Enter the node id and the reason for retiring it.";
      return;
    }
    retireError = "";
    confirmRetire = true;
  }

  async function retire(): Promise<void> {
    const nodeId = retireNodeId.trim();
    const ok = await act(
      () => client.admin.retireJoinIdentity(nodeId, retireReason.trim()),
      `Join identity ${nodeId} retired`,
    );
    confirmRetire = false;
    if (ok) closeSheet();
  }

  onMount(() => {
    void loadRequests();
    void client.admin
      .joinTokenMintable()
      .then((ok) => (mintable = ok))
      .catch(() => (mintable = false));
  });
</script>

<section
  aria-labelledby="cluster-joins-title"
  class="flex flex-col gap-4"
  data-testid="cluster-joins"
>
  <div class="flex flex-wrap items-center justify-between gap-3">
    <h2 id="cluster-joins-title" class="text-base font-medium">Joins</h2>
    <div class="flex flex-wrap gap-2">
      <Button
        icon={UserX}
        onclick={() => {
          retireNodeId = "";
          retireReason = "";
          retireError = "";
          openSheet("retire-identity");
        }}
        data-testid="cluster-retire-identity">Retire join identity</Button
      >
      <Button
        icon={RefreshCw}
        onclick={() => void loadRequests()}
        data-testid="cluster-joins-refresh">Refresh</Button
      >
    </div>
  </div>

  <div class="rounded-lg border border-pewter bg-felt px-4 py-4" data-testid="join-token-card">
    <h3 class="mb-3 text-sm font-medium">Mint join token</h3>
    {#if mintable}
      <form
        class="flex flex-col gap-4 sm:flex-row sm:items-end"
        onsubmit={(e) => void mint(e)}
        novalidate
      >
        <Field label="Join node ID" required error={mintError}>
          {#snippet control(c)}<TextInput
              {...c}
              mono
              bind:value={nodeIdInput}
              data-testid="join-node-id"
            />{/snippet}
        </Field>
        <Field label="Join token TTL seconds" hint="Empty uses the node's default.">
          {#snippet control(c)}<TextInput
              {...c}
              type="number"
              bind:value={ttlInput}
              data-testid="join-ttl"
            />{/snippet}
        </Field>
        <Button variant="primary" type="submit" icon={KeyRound} {busy} data-testid="join-token-mint"
          >Mint join token</Button
        >
      </form>
      {#if minted !== null}
        <div class="mt-4 flex items-center gap-2 text-sm" data-testid="join-token-result">
          <code class="flex-1 break-all font-mono" data-testid="join-token-value"
            >{minted.token}</code
          >
          <span class="text-lichen">Expires {minted.expiresAt}</span>
          <Button
            size="sm"
            icon={Copy}
            onclick={() => void copyToken()}
            aria-label="Copy join token">Copy</Button
          >
        </div>
      {/if}
    {:else}
      <p class="text-sm text-lichen" data-testid="join-token-desktop-note">
        Join tokens are minted over an authenticated remote connection. Connect to a cluster node,
        then mint one.
      </p>
    {/if}
  </div>

  {#if requestsNote !== ""}
    <p role="status" class="text-sm text-lichen" data-testid="cluster-joins-note">{requestsNote}</p>
  {:else}
    <Table
      {columns}
      rows={requests}
      rowkey={(r) => r.id}
      caption="Join requests"
      onrowclick={openRequest}
      data-testid="cluster-join-request"
    >
      {#snippet empty()}No join requests are waiting for review.{/snippet}
    </Table>
  {/if}
</section>

<Sheet
  open={selected !== null}
  title={selected === null ? "" : `Join request ${selected.id}`}
  description="Approve it to let the node join, or reject it with a reason."
  onclose={closeSheet}
  data-testid="cluster-join-sheet"
>
  {#if selected !== null}
    <dl class="mb-4 flex flex-col gap-3 text-sm">
      <div>
        <dt class="text-lichen">Node</dt>
        <dd class="font-mono">{selected.nodeUri ?? "Not given"}</dd>
      </div>
      <div>
        <dt class="text-lichen">Features</dt>
        <dd>{(selected.features ?? []).join(", ") || "None"}</dd>
      </div>
      <div>
        <dt class="text-lichen">Expires</dt>
        <dd>{selected.expiresAt}</dd>
      </div>
    </dl>
    <div class="flex flex-col gap-4">
      <Field
        label="Node id"
        hint="The id the node joins under. Required to approve: the request does not carry one."
      >
        {#snippet control(c)}<TextInput
            {...c}
            mono
            bind:value={approveNodeId}
            data-testid="cluster-join-node-id"
          />{/snippet}
      </Field>
      {#if approveNodeId.trim() === ""}
        <p class="text-xs text-lichen" role="status" data-testid="cluster-join-node-id-required">
          Enter the node id to approve this request.
        </p>
      {/if}
      <Field label="Reason for rejecting">
        {#snippet control(c)}<TextInput
            {...c}
            bind:value={rejectReason}
            data-testid="cluster-join-reason"
          />{/snippet}
      </Field>
    </div>
  {/if}
  {#snippet footer()}
    <div class="flex gap-2">
      <Button
        variant="primary"
        {busy}
        disabled={approveNodeId.trim() === ""}
        onclick={() => void approve()}
        data-testid="cluster-join-approve">Approve join request</Button
      >
      <Button
        variant="danger"
        onclick={() => (confirmReject = true)}
        data-testid="cluster-join-reject">Reject join request</Button
      >
    </div>
  {/snippet}
</Sheet>

<Sheet
  open={retireOpen}
  title="Retire join identity"
  description="A retired identity can never join the cluster again."
  onclose={closeSheet}
  data-testid="cluster-retire-sheet"
>
  <form id="cluster-retire-form" class="flex flex-col gap-4" onsubmit={askRetire} novalidate>
    <Field label="Node id" required error={retireError}>
      {#snippet control(c)}<TextInput
          {...c}
          mono
          bind:value={retireNodeId}
          data-testid="cluster-retire-node-id"
        />{/snippet}
    </Field>
    <Field label="Reason" required>
      {#snippet control(c)}<TextInput
          {...c}
          bind:value={retireReason}
          data-testid="cluster-retire-reason"
        />{/snippet}
    </Field>
  </form>
  {#snippet footer()}
    <Button
      variant="danger"
      type="submit"
      form="cluster-retire-form"
      data-testid="cluster-retire-submit">Retire join identity</Button
    >
  {/snippet}
</Sheet>

<ConfirmDialog
  bind:open={confirmReject}
  title="Reject join request"
  message={selected === null
    ? ""
    : `Reject join request ${selected.id}. The node must ask again to join.`}
  confirmLabel="Reject join request"
  {busy}
  onconfirm={reject}
  data-testid="cluster-reject-confirm"
/>

<ConfirmDialog
  bind:open={confirmRetire}
  title="Retire join identity"
  message={`Retire join identity ${retireNodeId.trim()}. It can never join the cluster again.`}
  confirmLabel="Retire join identity"
  {busy}
  onconfirm={retire}
  data-testid="cluster-retire-confirm"
/>
