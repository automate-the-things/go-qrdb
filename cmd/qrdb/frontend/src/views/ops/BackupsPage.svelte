<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  Backups (#/ops/backups): the cluster's backups, creating one
  (?sheet=create-backup), a backup's detail with verify and delete
  (?sheet=backup-<id>), and restoring it (?sheet=restore-<id>).
-->
<script lang="ts">
  import type { BackupInfo, Client, VerifyResult } from "@qrdb/sdk";
  import { onMount } from "svelte";
  import { Archive, RefreshCw } from "@lucide/svelte";
  import { showToast } from "$stores/toast.svelte.ts";
  import { Button, ConfirmDialog, Field, Select, Sheet, Table, TextInput, Toggle } from "../../components/ui/index.ts";
  import type { Column } from "../../components/ui/index.ts";
  import { closeSheet, openSheet, routerStore } from "../../lib/router/index.ts";
  import { errorText } from "../cluster/cluster-form.ts";

  let { client }: { client: Client } = $props();

  let backups = $state<BackupInfo[]>([]);
  let listError = $state("");
  let listBusy = $state(false);
  let busy = $state(false);

  let detail = $state<BackupInfo | null>(null);
  let detailLoading = $state(false);
  let detailError = $state("");
  let verifyResult = $state<VerifyResult | null>(null);
  let confirmDelete = $state(false);
  // Identity of the latest detail lookup; a newer one or closing drops it.
  let detailRequest = 0;

  let destination = $state("");
  let compression = $state("zstd");
  // "aes256" is the canonical AES-256-GCM identifier across the stack and
  // the server's own default; "none" is sent explicitly for plaintext.
  let encryption = $state("aes256");
  // The NAME of a key file in the server's configured key directory, never
  // a path or key bytes.
  let keyRef = $state("");
  let createError = $state("");

  let validateFirst = $state(true);
  let allowPlaintext = $state(false);
  let targetShards = $state("");
  let decryptionKeyRef = $state("");
  let restoreError = $state("");
  let confirmRestore = $state(false);

  let sheet = $derived(routerStore.sheet ?? "");
  let createOpen = $derived(sheet === "create-backup");
  let detailId = $derived(sheet.startsWith("backup-") ? sheet.slice("backup-".length) : null);
  let restoreId = $derived(sheet.startsWith("restore-") ? sheet.slice("restore-".length) : null);

  const columns: Column<BackupInfo>[] = [
    { id: "id", label: "Backup", mono: true, sortable: true },
    { id: "timestamp", label: "Created", sortable: true },
    { id: "shardCount", label: "Shards", numeric: true, sortable: true },
    { id: "size", label: "Size", numeric: true, sortable: true, value: (r) => formatBytes(r.size) },
    { id: "status", label: "Status", sortable: true },
  ];

  const compressions = [
    { value: "none", label: "None" },
    { value: "gzip", label: "gzip" },
    { value: "zstd", label: "zstd" },
  ];
  const encryptions = [
    { value: "aes256", label: "AES-256-GCM" },
    { value: "none", label: "None (plaintext)" },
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

  /** The SDK's millisecond duration as the server writes it: 850ms, 1.5s, 2m3.4s. */
  function formatDurationMs(ms: number): string {
    if (!Number.isFinite(ms) || ms <= 0) return "0s";
    if (ms < 1000) return `${Math.round(ms)}ms`;
    const total = ms / 1000;
    if (total < 60) return `${Number(total.toFixed(3))}s`;
    const minutes = Math.floor(total / 60);
    const seconds = Number((total - minutes * 60).toFixed(3));
    if (minutes < 60) return `${minutes}m${seconds}s`;
    return `${Math.floor(minutes / 60)}h${minutes % 60}m${seconds}s`;
  }

  /** Comma-separated shard ids, blanks dropped; null when any entry is not an id. */
  function parseShards(text: string): number[] | null {
    const shards: number[] = [];
    for (const part of text.split(",")) {
      const entry = part.trim();
      if (entry === "") continue;
      if (!/^\d+$/.test(entry) || !Number.isSafeInteger(Number(entry))) return null;
      shards.push(Number(entry));
    }
    return shards;
  }

  async function loadBackups(): Promise<void> {
    listBusy = true;
    try {
      backups = [...(await client.backups.list()).backups];
      listError = "";
    } catch (err: unknown) {
      listError = `The node did not return its backups: ${errorText(err)}. Check the connection, then refresh.`;
      showToast("error", `${errorText(err)}.`);
    } finally {
      listBusy = false;
    }
  }

  async function loadDetail(id: string): Promise<void> {
    const request = ++detailRequest;
    detail = backups.find((b) => b.id === id) ?? null;
    detailError = "";
    detailLoading = true;
    try {
      const info = await client.backups.get(id);
      if (request === detailRequest) detail = info;
    } catch (err: unknown) {
      if (request === detailRequest) detailError = `The node did not return the backup: ${errorText(err)}.`;
    } finally {
      if (request === detailRequest) detailLoading = false;
    }
  }

  $effect(() => {
    const id = detailId;
    if (id === null) {
      detailRequest++;
      detailLoading = false;
      return;
    }
    verifyResult = null;
    void loadDetail(id);
  });

  function openCreate(): void {
    destination = "";
    compression = "zstd";
    encryption = "aes256";
    keyRef = "";
    createError = "";
    openSheet("create-backup");
  }

  async function create(event: SubmitEvent): Promise<void> {
    event.preventDefault();
    const dest = destination.trim();
    if (dest === "") {
      createError = "Enter where to write the backup: a path on the server or an s3:// URL.";
      return;
    }
    createError = "";
    busy = true;
    try {
      const info = await client.backups.create({
        destination: dest,
        ...(compression !== "none" ? { compression: compression as "gzip" | "zstd" } : {}),
        // Always explicit: the server defaults to aes256 when omitted.
        encryption: encryption as "aes256" | "none",
        ...(keyRef.trim() !== "" ? { keyRef: keyRef.trim() } : {}),
      });
      showToast("success", `Backup ${info.id} created (${info.status})`);
      if (encryption === "none") {
        showToast(
          "warning",
          `Backup ${info.id} was created in plaintext. If it covers the system shard, it carries the cluster CA and every tenant's login CA key material in the clear.`,
        );
      }
      closeSheet();
      await loadBackups();
    } catch (err: unknown) {
      showToast("error", `${errorText(err)}.`);
    } finally {
      busy = false;
    }
  }

  async function verify(id: string): Promise<void> {
    busy = true;
    try {
      verifyResult = await client.backups.verify(id);
      showToast(
        verifyResult.valid ? "success" : "error",
        verifyResult.valid ? `Backup ${id} verified` : `Backup ${id} failed verification`,
      );
    } catch (err: unknown) {
      showToast("error", `${errorText(err)}.`);
    } finally {
      busy = false;
    }
  }

  async function remove(): Promise<void> {
    const id = detailId;
    if (id === null) return;
    busy = true;
    try {
      await client.backups.delete(id);
      showToast("success", `Backup ${id} deleted`);
      confirmDelete = false;
      closeSheet();
      await loadBackups();
    } catch (err: unknown) {
      showToast("error", `${errorText(err)}.`);
    } finally {
      busy = false;
    }
  }

  function openRestore(id: string): void {
    validateFirst = true;
    allowPlaintext = false;
    targetShards = "";
    decryptionKeyRef = "";
    restoreError = "";
    openSheet(`restore-${id}`);
  }

  function askRestore(event: SubmitEvent): void {
    event.preventDefault();
    if (parseShards(targetShards) === null) {
      restoreError = "Enter shard ids separated by commas, or leave it empty to restore every shard.";
      return;
    }
    restoreError = "";
    confirmRestore = true;
  }

  async function restore(): Promise<void> {
    const id = restoreId;
    const shards = parseShards(targetShards);
    if (id === null || shards === null) return;
    busy = true;
    try {
      const result = await client.backups.restore({
        backupId: id,
        validateFirst,
        ...(decryptionKeyRef.trim() !== "" ? { decryptionKeyRef: decryptionKeyRef.trim() } : {}),
        ...(allowPlaintext ? { allowPlaintext: true } : {}),
        ...(shards.length > 0 ? { targetShards: shards } : {}),
      });
      const errors = result.errors ?? [];
      const detailText = errors.map((e) => `shard ${e.shardId}: ${e.message}`).join("; ");
      showToast(
        errors.length === 0 ? "success" : "warning",
        `Backup ${id} restored: ${result.shardsRestored} shard(s) in ${formatDurationMs(result.durationMs)}${errors.length > 0 ? `, ${errors.length} error(s): ${detailText}` : ""}`,
      );
      confirmRestore = false;
      closeSheet();
      void loadBackups();
    } catch (err: unknown) {
      // The restore sheet stays open so the operator can correct and retry.
      confirmRestore = false;
      showToast("error", `${errorText(err)}.`);
    } finally {
      busy = false;
    }
  }

  onMount(() => {
    void loadBackups();
  });
</script>

<div class="flex flex-col gap-8" data-testid="backups-page">
  <header class="flex flex-wrap items-start justify-between gap-3">
    <div>
      <h1 class="text-2xl font-semibold">Backups</h1>
      <p class="text-sm text-lichen">Create, verify, restore and delete the cluster's backups.</p>
    </div>
    <div class="flex flex-wrap gap-2">
      <Button icon={RefreshCw} busy={listBusy} onclick={() => void loadBackups()} data-testid="backups-refresh">Refresh</Button>
      <Button variant="primary" icon={Archive} onclick={openCreate} data-testid="backups-create">Create backup</Button>
    </div>
  </header>

  {#if listError !== "" && backups.length === 0}
    <p role="alert" class="text-sm" data-testid="backups-error">{listError}</p>
  {/if}
  <Table
    {columns}
    rows={backups}
    rowkey={(r) => r.id}
    caption="Backups"
    filterable
    onrowclick={(r) => openSheet(`backup-${r.id}`)}
    data-testid="backups-table"
  >
    {#snippet empty()}No backups yet. Create a backup to protect the cluster's data.{/snippet}
  </Table>
</div>

<Sheet
  open={createOpen}
  title="Create backup"
  description="Writes every shard to the destination, compressed and encrypted."
  onclose={closeSheet}
  data-testid="backup-create-sheet"
>
  <form id="backup-create-form" class="flex flex-col gap-4" onsubmit={(e) => void create(e)} novalidate>
    <Field label="Destination" hint="A path on the server, or an s3:// URL." required error={createError}>
      {#snippet control(c)}<TextInput {...c} mono bind:value={destination} placeholder="/var/backups/qrdb/backup-001" data-testid="backup-destination" />{/snippet}
    </Field>
    <Field label="Compression">
      {#snippet control(c)}<Select {...c} options={compressions} bind:value={compression} data-testid="backup-compression" />{/snippet}
    </Field>
    <Field label="Encryption">
      {#snippet control(c)}<Select {...c} options={encryptions} bind:value={encryption} data-testid="backup-encryption" />{/snippet}
    </Field>
    {#if encryption !== "none"}
      <Field
        label="Key file name"
        hint="The name of a key file in the server's key directory. Not a path, and not a secret."
      >
        {#snippet control(c)}<TextInput {...c} mono bind:value={keyRef} placeholder="backup.key" data-testid="backup-key-ref" />{/snippet}
      </Field>
    {:else}
      <p role="status" class="text-sm" data-testid="backup-plaintext-warning">
        This backup is written in plaintext. If it covers the system shard, it carries the cluster CA and every
        tenant's login CA key material in the clear.
      </p>
    {/if}
  </form>
  {#snippet footer()}
    <Button variant="primary" type="submit" form="backup-create-form" {busy} data-testid="backup-create-submit"
      >Create backup</Button
    >
  {/snippet}
</Sheet>

<Sheet
  open={detailId !== null}
  title={detailId === null ? "" : `Backup ${detailId}`}
  description="What the server holds for this backup now."
  onclose={closeSheet}
  data-testid="backup-detail-sheet"
>
  {#if detailLoading}
    <p class="text-sm text-lichen" data-testid="backup-detail-loading">Loading the backup…</p>
  {/if}
  {#if detailError !== ""}
    <p role="alert" class="text-sm" data-testid="backup-detail-error">{detailError}</p>
  {/if}
  {#if detail !== null}
    <dl class="flex flex-col gap-3 text-sm" data-testid="backup-detail">
      <div><dt class="text-lichen">Backup</dt><dd class="break-all font-mono">{detail.id}</dd></div>
      <div><dt class="text-lichen">Created</dt><dd>{detail.timestamp}</dd></div>
      <div><dt class="text-lichen">Shards</dt><dd class="font-mono">{detail.shardCount}</dd></div>
      <div><dt class="text-lichen">Size</dt><dd class="font-mono">{formatBytes(detail.size)}</dd></div>
      <div><dt class="text-lichen">Status</dt><dd>{detail.status}</dd></div>
      <div><dt class="text-lichen">Checksum</dt><dd class="break-all font-mono">{detail.checksum}</dd></div>
      <div><dt class="text-lichen">Destination</dt><dd class="break-all font-mono">{detail.destination}</dd></div>
      <div><dt class="text-lichen">Compression</dt><dd>{detail.compression}</dd></div>
      <div><dt class="text-lichen">Encryption</dt><dd>{detail.encryption}</dd></div>
      <div><dt class="text-lichen">Key provider</dt><dd class="break-all font-mono">{detail.keyProviderId ?? ""}</dd></div>
      <div><dt class="text-lichen">Duration</dt><dd class="font-mono">{formatDurationMs(detail.durationMs)}</dd></div>
      <div><dt class="text-lichen">Error</dt><dd class="break-all">{detail.errorMessage}</dd></div>
      <div>
        <dt class="text-lichen">Metadata</dt>
        <dd class="break-all font-mono">
          {#each Object.entries(detail.metadata ?? {}) as [k, v] (k)}<div>{k}={v}</div>{/each}
        </dd>
      </div>
    </dl>
    {#if verifyResult !== null}
      <p role="status" class="mt-4 text-sm" data-testid="backup-verify-result">
        {verifyResult.valid ? "Checksum verified." : "Checksum mismatch."}
        {(verifyResult.errors ?? []).join("; ")}
      </p>
    {/if}
  {/if}
  {#snippet footer()}
    {#if detailId !== null}
      {@const id = detailId}
      <div class="flex flex-wrap gap-2">
        <Button {busy} onclick={() => void verify(id)} data-testid="backup-verify">Verify backup</Button>
        <Button onclick={() => openRestore(id)} data-testid="backup-restore">Restore backup</Button>
        <Button variant="danger" onclick={() => (confirmDelete = true)} data-testid="backup-delete">Delete backup</Button>
      </div>
    {/if}
  {/snippet}
</Sheet>

<Sheet
  open={restoreId !== null}
  title={restoreId === null ? "" : `Restore backup ${restoreId}`}
  description="Restoring overwrites the shards' current data."
  onclose={closeSheet}
  data-testid="backup-restore-sheet"
>
  <form id="backup-restore-form" class="flex flex-col gap-4" onsubmit={askRestore} novalidate>
    <Toggle bind:checked={validateFirst} label="Validate the backup before restoring" data-testid="restore-validate" />
    <Toggle bind:checked={allowPlaintext} label="Allow a plaintext backup" data-testid="restore-allow-plaintext" />
    <Field label="Target shards" hint="Shard ids separated by commas; empty restores every shard." error={restoreError}>
      {#snippet control(c)}<TextInput {...c} mono bind:value={targetShards} data-testid="restore-target-shards" />{/snippet}
    </Field>
    <Field label="Key file name override" hint="Empty uses the key the backup recorded.">
      {#snippet control(c)}<TextInput {...c} mono bind:value={decryptionKeyRef} data-testid="restore-key-ref" />{/snippet}
    </Field>
  </form>
  {#snippet footer()}
    <Button variant="danger" type="submit" form="backup-restore-form" data-testid="backup-restore-submit"
      >Restore backup</Button
    >
  {/snippet}
</Sheet>

<ConfirmDialog
  bind:open={confirmDelete}
  title="Delete backup"
  message={detailId === null ? "" : `Delete backup ${detailId}. It cannot be recovered.`}
  confirmLabel="Delete backup"
  {busy}
  onconfirm={remove}
  data-testid="backup-delete-confirm"
/>

<ConfirmDialog
  bind:open={confirmRestore}
  title="Restore backup"
  message={restoreId === null ? "" : `Restore backup ${restoreId}. The shards' current data is overwritten.`}
  confirmLabel="Restore backup"
  {busy}
  onconfirm={restore}
  data-testid="backup-restore-confirm"
/>
