<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  Tenant keys: a tenant's data-encryption keyring (/v1/dek). Shows the
  algorithm, the current version and each version's state; rotates in a new
  current version, retires an old one, and rewraps a ciphertext to the
  current version in a sheet (#/keys/seal?sheet=rewrap). No key material
  ever reaches this page.
-->
<script lang="ts">
  import type { Client, TenantDEKStatus, TenantDEKVersion } from "@qrdb/sdk";
  import { KeyRound, RefreshCw, RotateCw, Trash2 } from "@lucide/svelte";
  import { onMount } from "svelte";
  import { Button, EmptyState, Field, IconButton, Skeleton, StatusDot, Table, TextInput } from "../../../components/ui/index.ts";
  import type { Column } from "../../../components/ui/types.ts";
  import { closeSheet, openSheet, routerStore } from "../../../lib/router/router.svelte.ts";
  import { showToast } from "$stores/toast.svelte.ts";
  import KeysNotice from "./KeysNotice.svelte";
  import KeysSection from "./KeysSection.svelte";
  import RewrapSheet from "./RewrapSheet.svelte";

  let { client }: { client: Client } = $props();

  /** The sheet name in the URL (#/keys/seal?sheet=rewrap). */
  const SHEET = "rewrap";

  let tenant = $state("");
  let shownTenant = $state("");
  let status = $state<TenantDEKStatus | null>(null);
  let loading = $state(false);
  let loadError = $state("");
  let unavailable = $state(false);
  let rotating = $state(false);
  let retiring = $state<number | null>(null);
  let confirmRetire = $state<number | null>(null);

  const columns: Column<TenantDEKVersion>[] = [
    { id: "version", label: "Version", numeric: true, sortable: true },
    { id: "state", label: "State" },
    { id: "createdAt", label: "Created", value: (v) => when(v.createdAt) },
    { id: "providerId", label: "Wrapped by", mono: true, value: (v) => v.providerId || "—" },
    { id: "keyRef", label: "Key reference", mono: true, value: (v) => v.keyRef || "—" },
    { id: "actions", label: "Actions" },
  ];

  function when(iso: string | undefined): string {
    return iso ? new Date(iso).toLocaleString() : "—";
  }

  function stateOf(v: TenantDEKVersion): { tone: "ok" | "neutral" | "warn"; label: string } {
    if (v.retiredAt) return { tone: "neutral", label: `Retired ${when(v.retiredAt)}` };
    if (status !== null && v.version === status.currentVersion) return { tone: "ok", label: "Current" };
    return { tone: "warn", label: "Readable, not current" };
  }

  /** A desktop client without the binding, or a server without the service. */
  function isUnavailable(err: unknown): boolean {
    if (!(err instanceof Error)) return false;
    return err.name === "NotImplementedError" || (err as { statusCode?: number }).statusCode === 501;
  }

  function fail(err: unknown, fallback: string): void {
    showToast("error", err instanceof Error ? err.message : fallback);
  }

  async function load(): Promise<void> {
    loading = true;
    loadError = "";
    const id = tenant.trim();
    try {
      status = await client.tenants.dekStatus(id === "" ? undefined : id);
      shownTenant = id;
    } catch (err: unknown) {
      status = null;
      if (isUnavailable(err)) unavailable = true;
      else loadError = err instanceof Error ? err.message : "The tenant keyring could not be read";
    } finally {
      loading = false;
    }
  }

  async function rotate(): Promise<void> {
    rotating = true;
    try {
      status = await client.tenants.dekRotate(shownTenant === "" ? undefined : shownTenant);
      showToast("success", `Rotated to version ${status.currentVersion}`);
    } catch (err: unknown) {
      fail(err, "The keyring could not be rotated");
    } finally {
      rotating = false;
    }
  }

  async function retire(version: number): Promise<void> {
    retiring = version;
    try {
      status = await client.tenants.dekRetire(version, shownTenant === "" ? undefined : shownTenant);
      confirmRetire = null;
      showToast("success", `Version ${version} retired`);
    } catch (err: unknown) {
      fail(err, `Version ${version} could not be retired`);
    } finally {
      retiring = null;
    }
  }

  onMount(() => {
    void load();
  });
</script>

<KeysSection
  title="Tenant keys"
  description="Each tenant's data-encryption keyring. Rotate adds a new current version; retire destroys an old one, so rewrap its data first."
  data-testid="tenant-keys-card"
>
  {#if unavailable}
    <KeysNotice tone="info">
      This client cannot manage tenant keyrings. Use the web console or <code class="font-mono">qrdb dek</code>.
    </KeysNotice>
  {:else}
    <form
      class="flex flex-wrap items-end gap-2"
      onsubmit={(e) => {
        e.preventDefault();
        void load();
      }}
    >
      <Field label="Tenant" hint="Leave empty for your own tenant.">
        {#snippet control(c)}
          <TextInput {...c} autocomplete="off" placeholder="acme" bind:value={tenant} data-testid="tenant-keys-tenant" />
        {/snippet}
      </Field>
      <Button type="submit" variant="ghost" size="sm" icon={RefreshCw} disabled={loading} data-testid="tenant-keys-load">
        Load
      </Button>
    </form>

    {#if loading && status === null}
      <Skeleton lines={3} label="Reading the tenant keyring" />
    {:else if loadError !== ""}
      <KeysNotice tone="danger">{loadError}. Check the tenant name and load again.</KeysNotice>
    {:else if status !== null}
      <dl class="grid grid-cols-[max-content_1fr] gap-x-4 gap-y-1 text-sm" data-testid="tenant-keys-summary">
        <dt class="text-lichen">Tenant</dt>
        <dd class="font-mono text-bone">{status.tenantId}</dd>
        <dt class="text-lichen">Algorithm</dt>
        <dd class="text-bone">{status.algorithm}</dd>
        <dt class="text-lichen">Current version</dt>
        <dd class="text-bone tabular-nums">{status.currentVersion === 0 ? "None yet" : status.currentVersion}</dd>
      </dl>

      <div class="flex flex-wrap gap-2">
        <Button variant="primary" size="sm" icon={RotateCw} busy={rotating} disabled={rotating} onclick={() => void rotate()} data-testid="tenant-keys-rotate">
          Rotate
        </Button>
        <Button variant="secondary" size="sm" disabled={status.currentVersion === 0} onclick={() => openSheet(SHEET)} data-testid="tenant-keys-rewrap-open">
          Rewrap a ciphertext
        </Button>
      </div>

      {#if confirmRetire !== null}
        <KeysNotice tone="warn">
          Retire version {confirmRetire}? Its key is destroyed: data still sealed under it can never be read again.
        </KeysNotice>
        <div class="flex gap-2">
          <Button variant="danger" size="sm" busy={retiring !== null} disabled={retiring !== null} onclick={() => void retire(confirmRetire ?? 0)} data-testid="tenant-keys-retire-confirm">
            Retire version {confirmRetire}
          </Button>
          <Button variant="ghost" size="sm" onclick={() => (confirmRetire = null)}>Cancel</Button>
        </div>
      {/if}

      {#if status.versions.length === 0}
        <EmptyState
          icon={KeyRound}
          title="No key versions yet"
          description="The first encrypt or rotate creates version 1."
          actionLabel="Rotate"
          onaction={() => void rotate()}
        />
      {:else}
        <Table {columns} rows={status.versions} rowkey={(v) => String(v.version)} caption="Key versions" data-testid="tenant-keys-versions">
          {#snippet cell(v, col)}
            {#if col.id === "state"}
              {@const s = stateOf(v)}
              <StatusDot tone={s.tone} label={s.label} />
            {:else if col.id === "actions"}
              {#if !v.retiredAt && v.version !== status?.currentVersion}
                <IconButton icon={Trash2} label="Retire version {v.version}" variant="danger" size="sm" onclick={() => (confirmRetire = v.version)} data-testid="tenant-keys-retire-{v.version}" />
              {/if}
            {:else if col.value}
              {col.value(v)}
            {:else}
              {String((v as unknown as Record<string, unknown>)[col.id] ?? "")}
            {/if}
          {/snippet}
        </Table>
      {/if}
    {/if}
  {/if}
</KeysSection>

<RewrapSheet {client} tenant={shownTenant} open={routerStore.sheet === SHEET} onclose={closeSheet} />
