<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  RolesPage: the roles of a tenant (or of all tenants). Select one to open
  its sheet. Deep links: #/access/roles?sheet=<role id>, ?sheet=new.
-->
<script lang="ts">
  import type { Client, Role } from "@qrdb/sdk";
  import { onMount } from "svelte";
  import { Plus, ShieldCheck } from "@lucide/svelte";
  import { Button, EmptyState, Field, Select, Table, type Column, type Option } from "../../../../components/ui";
  import { showToast } from "$stores/toast.svelte.ts";
  import { identityStore } from "$stores/identity.svelte.ts";
  import { closeSheet, openSheet, routerStore } from "../../../../lib/router/router.svelte.ts";
  import { errorText } from "../../tenantDefault.ts";
  import { tenantFilterOptions } from "../tenantOptions.ts";
  import PageHead from "../PageHead.svelte";
  import RoleSheet from "./RoleSheet.svelte";

  let { client }: { client: Client } = $props();

  let tenantFilter = $state(identityStore.tenantId || "");
  let tenantOptions: Option[] = $state([{ value: "", label: "All tenants" }]);
  let roles: Role[] = $state([]);
  let loading = $state(true);

  const columns: readonly Column<Role>[] = [
    { id: "name", label: "Name", sortable: true },
    { id: "tenantId", label: "Tenant", sortable: true },
    { id: "permissions", label: "Permissions", value: (r) => r.permissions.length, numeric: true, sortable: true },
    { id: "type", label: "Type", value: (r) => (r.system ? "Built-in" : "Custom"), sortable: true },
  ];

  const sheet = $derived(routerStore.sheet);

  async function load(): Promise<void> {
    loading = true;
    try {
      const resp = await client.roles.list(tenantFilter ? { tenantId: tenantFilter } : {});
      roles = [...(resp.roles ?? [])];
    } catch (err: unknown) {
      showToast("error", errorText(err, "The roles did not load. Check the connection and refresh."));
    } finally {
      loading = false;
    }
  }

  onMount(() => {
    void tenantFilterOptions(client).then((o) => (tenantOptions = o));
    void load();
  });
</script>

<PageHead title="Roles" description="Named sets of permissions, held by users and groups.">
  {#snippet actions()}
    <Button variant="primary" icon={Plus} onclick={() => openSheet("new")} data-testid="roles-create">Create role</Button>
  {/snippet}
</PageHead>

<div class="flex flex-col gap-4">
  <div class="md:w-56">
    <Field label="Tenant">
      {#snippet control(a)}
        <Select {...a} bind:value={tenantFilter} options={tenantOptions} onchange={() => void load()} data-testid="roles-tenant" />
      {/snippet}
    </Field>
  </div>

  {#if !loading && roles.length === 0}
    <EmptyState
      icon={ShieldCheck}
      title="No roles yet"
      description="Create a role to grant a set of permissions to users and groups."
      actionLabel="Create role"
      onaction={() => openSheet("new")}
      data-testid="roles-empty"
    />
  {:else}
    <Table
      {columns}
      rows={roles}
      rowkey={(r) => r.id}
      caption="Roles"
      filterable
      pageSize={25}
      onrowclick={(r) => openSheet(r.id)}
      data-testid="roles-table"
    >
      {#snippet cell(r, col)}
        {#if col.id === "permissions"}
          {r.permissions.length}
        {:else if col.id === "type"}
          {r.system ? "Built-in" : "Custom"}
        {:else if col.id === "tenantId"}
          {r.tenantId}
        {:else}
          {r.name}
        {/if}
      {/snippet}
      {#snippet empty()}No role matches. Clear the filter to see all roles.{/snippet}
    </Table>
  {/if}
</div>

{#if sheet !== ""}
  {#key sheet}
    <RoleSheet {client} roleId={sheet === "new" ? null : sheet} onclose={closeSheet} onsaved={() => void load()} />
  {/key}
{/if}
