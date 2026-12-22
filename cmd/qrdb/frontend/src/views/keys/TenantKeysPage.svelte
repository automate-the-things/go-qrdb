<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  Tenant keys (#/keys/tenant): the caller tenant's data encryption keyring
  (/v1/dek/*). Shows each version's state, rotates in a new current version,
  retires an old one after confirmation, and rewraps a ciphertext under the
  current version without revealing its plaintext. Never shows key material.
-->
<script lang="ts">
  import type { Client, TenantDEKRewrapResult, TenantDEKStatus, TenantDEKVersion } from "@qrdb/sdk";
  import { onMount } from "svelte";
  import { RefreshCw, RotateCw, Repeat, Trash2 } from "@lucide/svelte";
  import { showToast } from "$stores/toast.svelte.ts";
  import {
    Button,
    ConfirmDialog,
    EmptyState,
    Field,
    Skeleton,
    StatusDot,
    Table,
    TextInput,
  } from "../../components/ui/index.ts";
  import type { Column } from "../../components/ui/index.ts";
  import { refusalText, retirable, versionState } from "./tenant-keys.ts";

  let { client }: { client: Client } = $props();

  let status = $state<TenantDEKStatus | null>(null);
  let loadError = $state("");
  let loading = $state(false);

  let rotateBusy = $state(false);
  let actionError = $state("");

  let retireTarget = $state<number | null>(null);
  let confirmRetire = $state(false);
  let retireBusy = $state(false);

  let ciphertext = $state("");
  let aad = $state("");
  let rewrapError = $state("");
  let rewrapBusy = $state(false);
  let rewrapped = $state<TenantDEKRewrapResult | null>(null);

  let tenantId = $derived(status?.tenantId ?? "");

  const columns: Column<TenantDEKVersion>[] = [
    { id: "version", label: "Version", numeric: true, sortable: true },
    { id: "state", label: "State", value: (r) => (status === null ? "" : versionState(status, r)) },
    { id: "createdAt", label: "Created", mono: true },
    { id: "retiredAt", label: "Retired", mono: true, value: (r) => r.retiredAt ?? "" },
    { id: "providerId", label: "Provider", mono: true, value: (r) => r.providerId ?? "" },
    { id: "keyRef", label: "Key ref", mono: true, value: (r) => r.keyRef ?? "" },
    { id: "actions", label: "Actions" },
  ];

  async function load(): Promise<void> {
    loading = true;
    try {
      status = await client.dek.status();
      loadError = "";
    } catch (err: unknown) {
      loadError = `The keyring was not read. ${refusalText("status", err, tenantId)}`;
      // A failed refresh must not leave the last read on screen as if current:
      // drop it, so the page shows the error and offers no action on stale state.
      status = null;
    } finally {
      loading = false;
    }
  }

  async function rotate(): Promise<void> {
    rotateBusy = true;
    actionError = "";
    try {
      status = await client.dek.rotate();
      showToast("success", `Rotated: version ${status.currentVersion} is now current. Earlier versions still decrypt.`);
    } catch (err: unknown) {
      actionError = `The key was not rotated. ${refusalText("rotate", err, tenantId)}`;
      showToast("error", actionError);
    } finally {
      rotateBusy = false;
    }
  }

  function askRetire(version: number): void {
    retireTarget = version;
    confirmRetire = true;
  }

  async function retire(): Promise<void> {
    if (retireTarget === null) return;
    const version = retireTarget;
    retireBusy = true;
    actionError = "";
    try {
      status = await client.dek.retire(version);
      showToast("success", `Retired: version ${version}'s key is destroyed. Ciphertexts under it can no longer be read.`);
    } catch (err: unknown) {
      actionError = refusalText("retire", err, tenantId, version);
      showToast("error", actionError);
    } finally {
      retireBusy = false;
      confirmRetire = false;
      retireTarget = null;
    }
  }

  async function rewrap(event: SubmitEvent): Promise<void> {
    event.preventDefault();
    const ct = ciphertext.trim();
    if (ct === "") {
      rewrapError = "Paste the base64 ciphertext to rewrap.";
      return;
    }
    rewrapError = "";
    rewrapBusy = true;
    try {
      const a = aad.trim();
      rewrapped = await client.dek.rewrap(a === "" ? { ciphertext: ct } : { ciphertext: ct, aad: a });
      showToast(
        "success",
        rewrapped.fromVersion === rewrapped.toVersion
          ? `Rewrapped: already under current version ${rewrapped.toVersion}, returned unchanged.`
          : `Rewrapped: from version ${rewrapped.fromVersion} to version ${rewrapped.toVersion}. Store the new ciphertext.`,
      );
    } catch (err: unknown) {
      rewrapped = null;
      rewrapError = refusalText("rewrap", err, tenantId);
      showToast("error", rewrapError);
    } finally {
      rewrapBusy = false;
    }
  }

  onMount(() => {
    void load();
  });
</script>

<div class="flex flex-col gap-8" data-testid="tenant-keys-page">
  <header class="flex flex-wrap items-start justify-between gap-3">
    <div>
      <h1 class="text-2xl font-semibold">Tenant keys</h1>
      <p class="text-sm text-lichen">
        Your tenant's data encryption keyring: rotate to a new key, rewrap old ciphertexts, retire old keys. Key material is never shown.
      </p>
    </div>
    <div class="flex gap-2">
      <Button icon={RefreshCw} busy={loading} onclick={() => void load()} data-testid="tenant-keys-refresh">Refresh</Button>
      <Button
        variant="primary"
        icon={RotateCw}
        busy={rotateBusy}
        disabled={status === null}
        onclick={() => void rotate()}
        data-testid="tenant-keys-rotate">Rotate key</Button
      >
    </div>
  </header>

  {#if actionError !== ""}
    <p role="alert" class="text-sm" data-testid="tenant-keys-action-error">{actionError}</p>
  {/if}

  <section aria-labelledby="tenant-keys-versions-title" class="flex flex-col gap-4" data-testid="tenant-keys-status">
    <h2 id="tenant-keys-versions-title" class="text-base font-medium">Versions</h2>
    {#if loadError !== ""}
      <p role="alert" class="text-sm" data-testid="tenant-keys-error">{loadError}</p>
    {:else if status === null}
      <Skeleton lines={3} label="Loading the keyring" />
    {:else}
      <dl class="grid grid-cols-1 gap-4 sm:grid-cols-3">
        <div class="rounded-lg border border-pewter bg-felt px-4 py-3">
          <dt class="text-sm text-lichen">Tenant</dt>
          <dd class="font-mono text-xl" data-testid="tenant-keys-tenant">{status.tenantId}</dd>
        </div>
        <div class="rounded-lg border border-pewter bg-felt px-4 py-3">
          <dt class="text-sm text-lichen">Algorithm</dt>
          <dd class="font-mono text-xl" data-testid="tenant-keys-algorithm">{status.algorithm}</dd>
        </div>
        <div class="rounded-lg border border-pewter bg-felt px-4 py-3">
          <dt class="text-sm text-lichen">Current version</dt>
          <dd class="font-mono text-xl" data-testid="tenant-keys-current">
            {status.currentVersion === 0 ? "none" : status.currentVersion}
          </dd>
        </div>
      </dl>
      {#if status.versions.length === 0}
        <EmptyState
          title="No keyring yet"
          description="This tenant has no key version. Rotate key creates version 1."
          data-testid="tenant-keys-empty"
        />
      {:else}
        <Table {columns} rows={status.versions} rowkey={(r) => String(r.version)} caption="Key versions" data-testid="tenant-keys-version">
          {#snippet cell(row, col)}
            {#if col.id === "version"}
              <span data-testid="tenant-keys-version-{row.version}">{row.version}</span>
            {:else if col.id === "state"}
              {@const state = status === null ? "active" : versionState(status, row)}
              <span class="inline-flex items-center gap-2" data-testid="tenant-keys-state-{row.version}">
                <StatusDot tone={state === "current" ? "ok" : state === "active" ? "info" : "neutral"} label={state} />
              </span>
            {:else if col.id === "createdAt"}
              {row.createdAt}
            {:else if col.id === "retiredAt"}
              {row.retiredAt ?? ""}
            {:else if col.id === "providerId"}
              {row.providerId ?? ""}
            {:else if col.id === "keyRef"}
              {row.keyRef ?? ""}
            {:else if col.id === "actions" && status !== null && retirable(status, row)}
              <Button
                size="sm"
                icon={Trash2}
                onclick={() => askRetire(row.version)}
                data-testid="tenant-keys-retire-{row.version}">Retire</Button
              >
            {/if}
          {/snippet}
        </Table>
      {/if}
    {/if}
  </section>

  <section aria-labelledby="tenant-keys-rewrap-title" class="flex flex-col gap-4" data-testid="tenant-keys-rewrap">
    <h2 id="tenant-keys-rewrap-title" class="text-base font-medium">Rewrap a ciphertext</h2>
    <p class="text-sm text-lichen">
      Re-encrypts a ciphertext under the current version without revealing its plaintext. Rewrap every ciphertext under a version before
      you retire it.
    </p>
    <form class="flex flex-col gap-4" onsubmit={(e) => void rewrap(e)} novalidate>
      <Field label="Ciphertext" hint="Base64, as stored." required error={rewrapError}>
        {#snippet control(c)}<TextInput {...c} bind:value={ciphertext} data-testid="tenant-keys-rewrap-ciphertext" />{/snippet}
      </Field>
      <Field label="Associated data (AAD)" hint="Base64; the same value given at encryption. Leave empty if none.">
        {#snippet control(c)}<TextInput {...c} bind:value={aad} data-testid="tenant-keys-rewrap-aad" />{/snippet}
      </Field>
      <div>
        <Button variant="primary" type="submit" icon={Repeat} busy={rewrapBusy} data-testid="tenant-keys-rewrap-submit">Rewrap</Button>
      </div>
    </form>
    {#if rewrapped !== null}
      <dl class="flex flex-col gap-3 text-sm" data-testid="tenant-keys-rewrap-result">
        <div>
          <dt class="text-lichen">Versions</dt>
          <dd class="font-mono" data-testid="tenant-keys-rewrap-versions">{rewrapped.fromVersion} → {rewrapped.toVersion}</dd>
        </div>
        <div>
          <dt class="text-lichen">New ciphertext</dt>
          <dd class="font-mono break-all" data-testid="tenant-keys-rewrap-output">{rewrapped.ciphertext}</dd>
        </div>
      </dl>
    {/if}
  </section>
</div>

<ConfirmDialog
  bind:open={confirmRetire}
  title="Retire version {retireTarget ?? ''}"
  message={retireTarget === null
    ? ""
    : `Destroy version ${retireTarget}'s key. Ciphertexts still under version ${retireTarget} can never be read again. Rewrap them first. This cannot be undone.`}
  confirmLabel="Retire version {retireTarget ?? ''}"
  busy={retireBusy}
  onconfirm={retire}
  oncancel={() => (retireTarget = null)}
  data-testid="tenant-keys-retire-confirm"
/>
