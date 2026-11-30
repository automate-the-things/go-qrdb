<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  TenantSheet: one tenant, in tabs: details, quotas, entitlements, trust
  anchors, its encryption barrier, the barrier's share holders and its
  delegation policies.
  Deep link: #/access/tenants?sheet=tenant-<tenant id>.
-->
<script lang="ts">
  import type { Client, TenantInfo } from "@qrdb/sdk";
  import { onMount } from "svelte";
  import { Button, ConfirmDialog, Sheet, Skeleton, Tabs, type Option } from "../../../../components/ui";
  import { showToast } from "$stores/toast.svelte.ts";
  import { errorText } from "../../tenantDefault.ts";
  import TenantDetails from "./TenantDetails.svelte";
  import TenantQuotas from "./TenantQuotas.svelte";
  import TenantEntitlements from "./TenantEntitlements.svelte";
  import TenantTrustAnchors from "./TenantTrustAnchors.svelte";
  import TenantBarrier from "./TenantBarrier.svelte";
  import TenantHolders from "./TenantHolders.svelte";
  import TenantDelegation from "./TenantDelegation.svelte";

  let {
    client,
    tenantId,
    onclose,
    onsaved,
  }: { client: Client; tenantId: string; onclose: () => void; onsaved: () => void } = $props();

  const tabs: readonly Option[] = [
    { value: "details", label: "Details" },
    { value: "quotas", label: "Quotas" },
    { value: "entitlements", label: "Entitlements" },
    { value: "trust-anchors", label: "Trust anchors" },
    { value: "barrier", label: "Barrier" },
    { value: "holders", label: "Share holders" },
    { value: "delegation", label: "Delegation" },
  ];

  let open = $state(true);
  let tab = $state("details");
  let tenant: TenantInfo | null = $state(null);
  let loading = $state(true);
  let confirmDelete = $state(false);
  let deleting = $state(false);

  async function load(): Promise<void> {
    loading = true;
    try {
      tenant = (await client.tenants.get(tenantId)).tenant;
    } catch (err: unknown) {
      showToast("error", errorText(err, "The tenant did not load. Check the connection and refresh."));
    } finally {
      loading = false;
    }
  }

  function saved(t: TenantInfo): void {
    tenant = t;
    onsaved();
  }

  async function remove(): Promise<void> {
    deleting = true;
    try {
      await client.tenants.delete(tenantId);
      showToast("success", `Deleted tenant ${tenantId}`);
      confirmDelete = false;
      onsaved();
      close();
    } catch (err: unknown) {
      confirmDelete = false;
      showToast("error", errorText(err, "The tenant was not deleted. Try again."));
    } finally {
      deleting = false;
    }
  }

  function close(): void {
    open = false;
    onclose();
  }

  onMount(() => void load());
</script>

<Sheet bind:open title={tenant?.name || tenantId} description={tenantId} onclose={close} data-testid="tenant-sheet">
  {#if loading}
    <Skeleton lines={6} />
  {:else if tenant}
    {@const t = tenant}
    <Tabs bind:value={tab} {tabs} label="Tenant sections">
      {#snippet panel(id)}
        <div class="pt-4">
          {#if id === "details"}
            {#key t.updatedAt}<TenantDetails {client} tenant={t} onsaved={saved} />{/key}
          {:else if id === "quotas"}
            <TenantQuotas {client} tenant={t} onsaved={saved} />
          {:else if id === "entitlements"}
            <TenantEntitlements {client} tenant={t} onsaved={saved} />
          {:else if id === "trust-anchors"}
            <TenantTrustAnchors {client} tenantId={t.id} />
          {:else if id === "barrier"}
            <TenantBarrier {client} tenantId={t.id} />
          {:else if id === "delegation"}
            <TenantDelegation {client} tenantId={t.id} />
          {:else}
            <TenantHolders {client} tenantId={t.id} />
          {/if}
        </div>
      {/snippet}
    </Tabs>
  {:else}
    <p class="text-sm text-lichen" data-testid="tenant-sheet-missing">This tenant was not found. It may have been deleted.</p>
  {/if}

  {#snippet footer()}
    <div class="flex w-full items-center gap-2">
      {#if tenant}
        <Button variant="danger" disabled={deleting} onclick={() => (confirmDelete = true)} data-testid="tenant-delete">
          Delete tenant
        </Button>
      {/if}
      <span class="flex-1"></span>
      <Button variant="ghost" onclick={close} data-testid="tenant-sheet-done">Close</Button>
    </div>
  {/snippet}
</Sheet>

<ConfirmDialog
  bind:open={confirmDelete}
  title="Delete tenant {tenantId}"
  message="Delete tenant {tenantId} and every database in it. This cannot be undone. Type the tenant ID to confirm."
  confirmLabel="Delete tenant"
  confirmText={tenantId}
  danger
  busy={deleting}
  onconfirm={remove}
  data-testid="tenant-delete-confirm"
/>
