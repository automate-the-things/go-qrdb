<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  TenantsPage: the tenants, on the ui Table. Select one to open its sheet.
  Deep links: #/access/tenants?sheet=<tenant id>, ?sheet=new.
-->
<script lang="ts">
  import type { Client, TenantInfo } from "@qrdb/sdk";
  import { TransportError } from "@qrdb/sdk";
  import { onMount, type Snippet } from "svelte";
  import { Building2, Plus } from "@lucide/svelte";
  import { Button, EmptyState, Table, type Column } from "../../../../components/ui";
  import { showToast } from "$stores/toast.svelte.ts";
  import { closeSheet, openSheet, routerStore } from "../../../../lib/router/router.svelte.ts";
  import { errorText } from "../../tenantDefault.ts";
  import PageHead from "../PageHead.svelte";
  import TenantSheet from "./TenantSheet.svelte";
  import TenantCreateSheet from "./TenantCreateSheet.svelte";

  let {
    client,
    onloaded,
    below,
  }: {
    client: Client;
    /** Called with the list each time it loads. */
    onloaded?: (tenants: TenantInfo[]) => void;
    /** Content under the table (the per-tenant barrier actions, for now). */
    below?: Snippet<[TenantInfo[]]>;
  } = $props();

  let tenants: TenantInfo[] = $state([]);
  let loading = $state(true);
  /** Why the server refused the list; shown instead of an empty state that would say there are none. */
  let listError = $state("");

  const columns: readonly Column<TenantInfo>[] = [
    { id: "id", label: "ID", sortable: true },
    { id: "name", label: "Name", sortable: true },
    { id: "isolationType", label: "Isolation", value: (t) => t.isolationType ?? "prefix", sortable: true },
    { id: "createdAt", label: "Created", sortable: true },
    { id: "updatedAt", label: "Updated", sortable: true },
    { id: "quotas", label: "Quotas", value: (t) => (t.quotas != null ? "Custom" : "Default") },
  ];

  const sheet = $derived(routerStore.sheet);

  async function load(): Promise<void> {
    loading = true;
    try {
      tenants = [...((await client.tenants.list()).tenants ?? [])];
      listError = "";
    } catch (err: unknown) {
      tenants = [];
      // A daemon without tenancy answers 404/501/503: an empty list, not an error.
      if (!(err instanceof TransportError && [404, 501, 503].includes(err.statusCode ?? 0))) {
        listError = errorText(err, "Failed to fetch tenants");
        showToast("error", listError);
      }
    } finally {
      loading = false;
      onloaded?.(tenants);
    }
  }

  onMount(() => void load());
</script>

<PageHead title="Tenants" description="Tenant isolation, quotas, entitlements and encryption barriers.">
  {#snippet actions()}
    <Button variant="primary" icon={Plus} onclick={() => openSheet("new")} data-testid="tenants-create">Create tenant</Button>
  {/snippet}
</PageHead>

<div class="flex flex-col gap-4">
  {#if listError !== ""}
    <p class="text-sm text-wax" role="alert" data-testid="tenants-error">{listError}</p>
  {:else if !loading && tenants.length === 0}
    <EmptyState
      icon={Building2}
      title="No tenants yet"
      description="Create a tenant to give a team its own isolated keyspace."
      actionLabel="Create tenant"
      onaction={() => openSheet("new")}
      data-testid="tenants-empty"
    />
  {:else}
    <Table
      {columns}
      rows={tenants}
      rowkey={(t) => t.id}
      caption="Tenants"
      filterable
      pageSize={25}
      onrowclick={(t) => openSheet(t.id)}
      data-testid="tenants-table"
    >
      {#snippet cell(t, col)}
        {#if col.id === "id"}
          <span class="font-mono">{t.id}</span>
        {:else if col.id === "name"}
          {t.name}
        {:else if col.id === "isolationType"}
          {t.isolationType ?? "prefix"}
        {:else if col.id === "createdAt"}
          <span class="tabular text-lichen">{t.createdAt}</span>
        {:else if col.id === "updatedAt"}
          <span class="tabular text-lichen">{t.updatedAt}</span>
        {:else}
          <span data-testid="tenant-quotas-cell">{t.quotas != null ? "Custom" : "Default"}</span>
        {/if}
      {/snippet}
      {#snippet empty()}No tenant matches. Clear the filter to see all tenants.{/snippet}
    </Table>
  {/if}

  {@render below?.(tenants)}
</div>

{#if sheet === "new"}
  <TenantCreateSheet {client} onclose={closeSheet} oncreated={() => void load()} />
{:else if sheet !== ""}
  {#key sheet}
    <TenantSheet {client} tenantId={sheet} onclose={closeSheet} onsaved={() => void load()} />
  {/key}
{/if}
