<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  TenantSheet: one tenant, in tabs: details, quotas, entitlements and trust
  anchors. Deep link: #/access/tenants?sheet=<tenant id>.
-->
<script lang="ts">
  import type { Client, TenantInfo } from "@qrdb/sdk";
  import { onMount } from "svelte";
  import { Sheet, Skeleton, Tabs, type Option } from "../../../../components/ui";
  import { showToast } from "$stores/toast.svelte.ts";
  import { errorText } from "../../tenantDefault.ts";
  import TenantDetails from "./TenantDetails.svelte";
  import TenantQuotas from "./TenantQuotas.svelte";
  import TenantEntitlements from "./TenantEntitlements.svelte";
  import TenantTrustAnchors from "./TenantTrustAnchors.svelte";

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
  ];

  let open = $state(true);
  let tab = $state("details");
  let tenant: TenantInfo | null = $state(null);
  let loading = $state(true);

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
          {:else}
            <TenantTrustAnchors {client} tenantId={t.id} />
          {/if}
        </div>
      {/snippet}
    </Tabs>
  {:else}
    <p class="text-sm text-lichen" data-testid="tenant-sheet-missing">This tenant was not found. It may have been deleted.</p>
  {/if}
</Sheet>
