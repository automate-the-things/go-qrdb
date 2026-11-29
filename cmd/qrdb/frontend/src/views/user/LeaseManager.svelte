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

  Leases: the active leases, a detail sheet per lease (?sheet=lease-<id>)
  and the grant sheet (?sheet=grant-lease).
-->
<script lang="ts">
  import type { Client, LeaseInfo } from "@qrdb/sdk";
  import { Plus, RefreshCw, Timer } from "@lucide/svelte";
  import { Button, EmptyState, Field, Sheet, Table, TextInput, Toggle } from "../../components/ui/index.ts";
  import type { Column } from "../../components/ui/index.ts";
  import { closeSheet, openSheet, routerStore } from "../../lib/router/index.ts";
  import { showToast } from "../../stores/toast.svelte.ts";

  let { client }: { client: Client } = $props();

  const GRANT_SHEET = "grant-lease";
  const LEASE_SHEET = "lease-";

  let grantTtl = $state("60");
  let grantError = $state("");
  let grantLoading = $state(false);
  let leases: LeaseInfo[] = $state([]);
  let selected: LeaseInfo | null = $state(null);
  let autoRefresh = $state(false);
  let loading = $state(false);

  const grantOpen = $derived(routerStore.sheet === GRANT_SHEET);
  const selectedId = $derived.by((): number | null => {
    const s = routerStore.sheet;
    if (!s.startsWith(LEASE_SHEET)) return null;
    const id = Number(s.slice(LEASE_SHEET.length));
    return Number.isSafeInteger(id) ? id : null;
  });

  const columns: Column<LeaseInfo>[] = [
    { id: "id", label: "Lease", sortable: true, mono: true, value: (r) => r.id },
    { id: "ttl", label: "Time to live", sortable: true, numeric: true, value: (r) => `${r.ttl}s` },
    { id: "grantedTtl", label: "Granted", sortable: true, numeric: true, value: (r) => `${r.grantedTtl}s` },
    { id: "remaining", label: "Remaining", sortable: true, numeric: true, value: (r) => `${Math.round(ttlPercentage(r))}%` },
  ];

  function ttlPercentage(lease: LeaseInfo): number {
    if (lease.grantedTtl <= 0) return 0;
    return Math.max(0, Math.min(100, (lease.ttl / lease.grantedTtl) * 100));
  }

  function message(err: unknown): string {
    return err instanceof Error ? err.message : String(err);
  }

  async function loadLeases(): Promise<void> {
    loading = true;
    try {
      leases = [...(await client.lease.list())];
    } catch (err: unknown) {
      showToast("error", message(err));
    } finally {
      loading = false;
    }
  }

  async function grant(): Promise<void> {
    const ttl = Number(grantTtl);
    if (!Number.isInteger(ttl) || ttl <= 0) {
      grantError = "Enter a whole number of seconds, 1 or more.";
      return;
    }
    grantError = "";
    grantLoading = true;
    try {
      const lease = await client.lease.grant(ttl);
      showToast("success", `Lease granted with ID ${lease.id}, TTL ${lease.ttl}s.`);
      closeSheet();
      grantTtl = "60";
      await loadLeases();
    } catch (err: unknown) {
      showToast("error", message(err));
    } finally {
      grantLoading = false;
    }
  }

  async function revoke(id: number): Promise<void> {
    try {
      await client.lease.revoke(id);
      showToast("success", `Lease ${id} revoked.`);
      closeSheet();
      await loadLeases();
    } catch (err: unknown) {
      showToast("error", message(err));
    }
  }

  async function keepAlive(id: number): Promise<void> {
    try {
      await client.lease.keepAlive(id);
      showToast("success", `Lease ${id} keep-alive sent.`);
      await loadLeases();
    } catch (err: unknown) {
      showToast("error", message(err));
    }
  }

  // The detail sheet follows the route: a deep link to ?sheet=lease-<id>
  // reads the lease's time to live.
  $effect(() => {
    const id = selectedId;
    selected = null;
    if (id === null) return;
    let live = true;
    client.lease.timeToLive(id).then(
      (info) => {
        if (live) selected = info;
      },
      (err: unknown) => {
        if (!live) return;
        showToast("error", message(err));
        closeSheet();
      },
    );
    return () => {
      live = false;
    };
  });

  $effect(() => {
    void loadLeases();
    if (!autoRefresh) return;
    const timer = setInterval(() => void loadLeases(), 3000);
    return () => clearInterval(timer);
  });
</script>

<div class="flex flex-col gap-6">
  <header class="flex flex-wrap items-start justify-between gap-4">
    <div>
      <h1 class="text-2xl font-semibold text-bone">Leases</h1>
      <p class="mt-1 text-sm text-lichen">Grant time-bound leases, keep them alive or revoke them.</p>
    </div>
    <div class="flex items-center gap-3">
      <Toggle label="Auto-refresh" bind:checked={autoRefresh} data-testid="lease-auto-refresh" />
      <Button icon={RefreshCw} busy={loading} onclick={() => void loadLeases()}>Refresh</Button>
      <Button variant="primary" icon={Plus} onclick={() => openSheet(GRANT_SHEET)}>Grant lease</Button>
    </div>
  </header>

  <Table
    caption="Active leases"
    {columns}
    rows={leases}
    rowkey={(r) => String(r.id)}
    pageSize={10}
    onrowclick={(r) => openSheet(`${LEASE_SHEET}${r.id}`)}
    data-testid="lease-table"
  >
    {#snippet empty()}
      <EmptyState
        icon={Timer}
        title="No active leases"
        description="Grant a lease to bind keys to a time to live."
        actionLabel="Grant lease"
        onaction={() => openSheet(GRANT_SHEET)}
      />
    {/snippet}
  </Table>
</div>

<Sheet
  open={grantOpen}
  title="Grant lease"
  description="Keys put with this lease are deleted when it expires."
  onclose={closeSheet}
  data-testid="grant-lease-sheet"
>
  <form
    id="grant-lease-form"
    onsubmit={(e) => {
      e.preventDefault();
      void grant();
    }}
  >
    <Field label="Time to live, in seconds" error={grantError} required>
      {#snippet control(a)}<TextInput {...a} type="number" min="1" bind:value={grantTtl} />{/snippet}
    </Field>
  </form>
  {#snippet footer()}
    <Button onclick={closeSheet}>Cancel</Button>
    <Button variant="primary" type="submit" form="grant-lease-form" busy={grantLoading}>Grant</Button>
  {/snippet}
</Sheet>

<Sheet
  open={selectedId !== null}
  title={selectedId !== null ? `Lease ${selectedId}` : "Lease"}
  onclose={closeSheet}
  data-testid="lease-sheet"
>
  {#if selected !== null}
    {@const pct = ttlPercentage(selected)}
    <dl class="grid grid-cols-[auto_1fr] gap-x-6 gap-y-2 text-sm tabular-nums">
      <dt class="text-lichen">Lease</dt>
      <dd class="font-mono text-bone">{selected.id}</dd>
      <dt class="text-lichen">Time to live</dt>
      <dd class="text-bone">{selected.ttl}s</dd>
      <dt class="text-lichen">Granted</dt>
      <dd class="text-bone">{selected.grantedTtl}s</dd>
    </dl>
    <div class="mt-6">
      <p class="text-sm font-medium text-bone">Time remaining</p>
      <div class="mt-2 flex items-center gap-3">
        <meter
          class="h-2 flex-1"
          min="0"
          max="100"
          low="30"
          high="60"
          optimum="100"
          value={pct}
          aria-label="Time remaining"
        ></meter>
        <span class="w-12 text-right text-sm tabular-nums" data-testid="lease-remaining-pct">{Math.round(pct)}%</span>
      </div>
      <p class="mt-1 text-sm text-lichen">{selected.ttl}s remaining of {selected.grantedTtl}s</p>
    </div>
  {:else}
    <p class="text-sm text-lichen">Reading the lease…</p>
  {/if}
  {#snippet footer()}
    {#if selected !== null}
      {@const id = selected.id}
      <Button onclick={() => void keepAlive(id)}>Keep alive</Button>
      <Button variant="danger" onclick={() => void revoke(id)}>Revoke</Button>
    {/if}
  {/snippet}
</Sheet>
