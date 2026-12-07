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

  Locks: the active locks, a detail sheet per lock (?sheet=lock-<key>) and
  the acquire and try-lock sheets (?sheet=acquire-lock, ?sheet=try-lock).
-->
<script lang="ts">
  import type { Client, LockInfo } from "@qrdb/sdk";
  import { Lock, Plus, RefreshCw } from "@lucide/svelte";
  import { Button, EmptyState, Field, Sheet, Table, TextInput, Toggle } from "../../components/ui/index.ts";
  import type { Column } from "../../components/ui/index.ts";
  import { closeSheet, openSheet, routerStore } from "../../lib/router/index.ts";
  import { showToast } from "../../stores/toast.svelte.ts";

  let { client }: { client: Client } = $props();

  const ACQUIRE_SHEET = "acquire-lock";
  const TRY_SHEET = "try-lock";
  const LOCK_SHEET = "lock-";

  let acquireKey = $state("");
  let acquireTtl = $state("60");
  let acquireHolderId = $state("");
  let acquireReentrant = $state(false);
  let keyError = $state("");
  let ttlError = $state("");
  let acquireLoading = $state(false);

  let locks: LockInfo[] = $state([]);
  let selected: LockInfo | null = $state(null);
  let filterPrefix = $state("");
  let autoRefresh = $state(false);
  let loading = $state(false);

  const formMode = $derived.by((): "acquire" | "try" | null => {
    if (routerStore.sheet === ACQUIRE_SHEET) return "acquire";
    if (routerStore.sheet === TRY_SHEET) return "try";
    return null;
  });
  const selectedKey = $derived.by((): string | null => {
    const s = routerStore.sheet;
    if (!s.startsWith(LOCK_SHEET) || s.length === LOCK_SHEET.length) return null;
    return s.slice(LOCK_SHEET.length);
  });

  const columns: Column<LockInfo>[] = [
    { id: "key", label: "Key", sortable: true, mono: true, value: (r) => r.key },
    { id: "holderId", label: "Holder", sortable: true, mono: true, value: (r) => r.holderId },
    { id: "fencingToken", label: "Fencing token", sortable: true, numeric: true, value: (r) => r.fencingToken },
    { id: "ttl", label: "Time to live", sortable: true, numeric: true, value: (r) => `${r.ttl}s` },
    { id: "reentrant", label: "Reentrant", value: (r) => (r.reentrant ? "Yes" : "No") },
    { id: "acquireCount", label: "Acquire count", sortable: true, numeric: true, value: (r) => r.acquireCount },
  ];

  function message(err: unknown): string {
    return err instanceof Error ? err.message : String(err);
  }

  async function loadLocks(): Promise<void> {
    loading = true;
    try {
      const result = await client.lock.list(filterPrefix.trim() || undefined);
      locks = [...result.locks];
    } catch (err: unknown) {
      showToast("error", message(err));
    } finally {
      loading = false;
    }
  }

  function openForm(sheet: string): void {
    acquireKey = "";
    acquireTtl = "60";
    acquireHolderId = "";
    acquireReentrant = false;
    keyError = "";
    ttlError = "";
    openSheet(sheet);
  }

  async function submitAcquire(): Promise<void> {
    const key = acquireKey.trim();
    const ttl = Number(acquireTtl);
    keyError = key === "" ? "Enter the key to lock." : "";
    ttlError = !Number.isInteger(ttl) || ttl <= 0 ? "Enter a whole number of seconds, 1 or more." : "";
    if (keyError !== "" || ttlError !== "") return;
    acquireLoading = true;
    try {
      const req = {
        key,
        ttl,
        reentrant: acquireReentrant,
        ...(acquireHolderId.trim() !== "" ? { holder_id: acquireHolderId.trim() } : {}),
      };
      const info = formMode === "try" ? await client.lock.tryLock(req) : await client.lock.acquire(req);
      showToast("success", `Lock "${info.key}" acquired (fencing token ${info.fencingToken}).`);
      closeSheet();
      await loadLocks();
    } catch (err: unknown) {
      showToast("error", message(err));
    } finally {
      acquireLoading = false;
    }
  }

  async function release(lock: LockInfo): Promise<void> {
    try {
      await client.lock.release({ key: lock.key, fencing_token: lock.fencingToken });
      showToast("success", `Lock "${lock.key}" released.`);
      closeSheet();
      await loadLocks();
    } catch (err: unknown) {
      showToast("error", message(err));
    }
  }

  async function extend(lock: LockInfo): Promise<void> {
    try {
      selected = await client.lock.extend({ key: lock.key, fencing_token: lock.fencingToken });
      showToast("success", `Lock "${lock.key}" extended.`);
      await loadLocks();
    } catch (err: unknown) {
      showToast("error", message(err));
    }
  }

  // The detail sheet follows the route: a deep link to ?sheet=lock-<key>
  // reads the lock's status.
  $effect(() => {
    const key = selectedKey;
    selected = null;
    if (key === null) return;
    let live = true;
    client.lock.status(key).then(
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
    void loadLocks();
    if (!autoRefresh) return;
    const timer = setInterval(() => void loadLocks(), 3000);
    return () => clearInterval(timer);
  });
</script>

<div class="flex flex-col gap-6">
  <header class="flex flex-wrap items-start justify-between gap-4">
    <div>
      <h1 class="text-2xl font-semibold text-bone">Locks</h1>
      <p class="mt-1 text-sm text-lichen">Hold distributed locks with fencing tokens, extend them or release them.</p>
    </div>
    <div class="flex items-center gap-3">
      <Toggle label="Auto-refresh" bind:checked={autoRefresh} data-testid="lock-auto-refresh" />
      <Button icon={RefreshCw} busy={loading} onclick={() => void loadLocks()}>Refresh</Button>
      <Button onclick={() => openForm(TRY_SHEET)}>Try lock</Button>
      <Button variant="primary" icon={Plus} onclick={() => openForm(ACQUIRE_SHEET)}>Acquire lock</Button>
    </div>
  </header>

  <form
    class="flex items-end gap-3"
    onsubmit={(e) => {
      e.preventDefault();
      void loadLocks();
    }}
  >
    <div class="w-full max-w-xs">
      <Field label="Filter by key prefix">
        {#snippet control(a)}<TextInput {...a} mono placeholder="e.g. jobs/" bind:value={filterPrefix} />{/snippet}
      </Field>
    </div>
    <Button type="submit">Filter</Button>
    <Button
      variant="ghost"
      onclick={() => {
        filterPrefix = "";
        void loadLocks();
      }}>Clear</Button
    >
  </form>

  <Table
    caption="Active locks"
    {columns}
    rows={locks}
    rowkey={(r) => r.key}
    pageSize={10}
    onrowclick={(r) => openSheet(`${LOCK_SHEET}${r.key}`)}
    data-testid="lock-table"
  >
    {#snippet empty()}
      <EmptyState
        icon={Lock}
        title="No active locks"
        description="Acquire a lock to guard a resource with a fencing token."
        actionLabel="Acquire lock"
        onaction={() => openForm(ACQUIRE_SHEET)}
      />
    {/snippet}
  </Table>
</div>

<Sheet
  open={formMode !== null}
  title={formMode === "try" ? "Try lock" : "Acquire lock"}
  description={formMode === "try"
    ? "Takes the lock only if it is free, without waiting."
    : "Waits until the lock is free, then takes it."}
  onclose={closeSheet}
  data-testid="acquire-lock-sheet"
>
  <form
    id="acquire-lock-form"
    class="flex flex-col gap-4"
    onsubmit={(e) => {
      e.preventDefault();
      void submitAcquire();
    }}
  >
    <Field label="Key" error={keyError} required>
      {#snippet control(a)}<TextInput {...a} mono placeholder="resource key" bind:value={acquireKey} />{/snippet}
    </Field>
    <Field label="Time to live, in seconds" error={ttlError} required>
      {#snippet control(a)}<TextInput {...a} type="number" min="1" bind:value={acquireTtl} />{/snippet}
    </Field>
    <Field label="Holder" hint="Leave empty to generate one.">
      {#snippet control(a)}<TextInput {...a} mono bind:value={acquireHolderId} />{/snippet}
    </Field>
    <Toggle label="Reentrant" hint="The same holder may acquire it again." bind:checked={acquireReentrant} />
  </form>
  {#snippet footer()}
    <Button onclick={closeSheet}>Cancel</Button>
    <Button variant="primary" type="submit" form="acquire-lock-form" busy={acquireLoading}>
      {formMode === "try" ? "Try lock" : "Acquire"}
    </Button>
  {/snippet}
</Sheet>

<Sheet
  open={selectedKey !== null}
  title={selectedKey !== null ? `Lock ${selectedKey}` : "Lock"}
  onclose={closeSheet}
  data-testid="lock-sheet"
>
  {#if selected !== null}
    <dl class="grid grid-cols-[auto_1fr] gap-x-6 gap-y-2 text-sm tabular-nums">
      <dt class="text-lichen">Key</dt>
      <dd class="break-all font-mono text-bone">{selected.key}</dd>
      <dt class="text-lichen">Holder</dt>
      <dd class="break-all font-mono text-bone">{selected.holderId}</dd>
      <dt class="text-lichen">Fencing token</dt>
      <dd class="font-mono text-bone">{selected.fencingToken}</dd>
      <dt class="text-lichen">Time to live</dt>
      <dd class="text-bone">{selected.ttl}s</dd>
      <dt class="text-lichen">Reentrant</dt>
      <dd class="text-bone">{selected.reentrant ? "Yes" : "No"}</dd>
      <dt class="text-lichen">Acquire count</dt>
      <dd class="text-bone">{selected.acquireCount}</dd>
    </dl>
  {:else}
    <p class="text-sm text-lichen">Reading the lock…</p>
  {/if}
  {#snippet footer()}
    {#if selected !== null}
      {@const lock = selected}
      <Button onclick={() => void extend(lock)}>Extend</Button>
      <Button variant="danger" onclick={() => void release(lock)}>Release</Button>
    {/if}
  {/snippet}
</Sheet>
