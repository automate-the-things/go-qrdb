<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  RolesPage: the roles of a tenant (or of all tenants). Select one to open
  its sheet. Deep links: #/access/roles?sheet=<role id>, ?sheet=new.
-->
<script lang="ts">
  import type { Client, ReconcileRolesReport, Role } from "@qrdb/sdk";
  import { NotImplementedError } from "@qrdb/sdk";
  import { onMount } from "svelte";
  import { Plus, RefreshCw, ShieldCheck } from "@lucide/svelte";
  import { Button, ConfirmDialog, EmptyState, Field, Select, Table, type Column, type Option } from "../../../../components/ui";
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

  let confirmReconcile = $state(false);
  let reconciling = $state(false);
  let report: ReconcileRolesReport | null = $state(null);

  // Reconcile the built-in roles of the tenant in the filter (empty = the
  // caller's own tenant). REST only: the desktop client throws
  // NotImplementedError, which the toast reports.
  async function reconcile(): Promise<void> {
    reconciling = true;
    try {
      report = await client.roles.reconcile(tenantFilter || undefined);
      const changed = report.roles.filter((r) => r.created || r.added.length > 0 || r.removed.length > 0).length;
      showToast("success", `Reconciled the built-in roles of ${report.tenantId}: ${changed} changed.`);
      confirmReconcile = false;
      await load();
    } catch (err: unknown) {
      if (err instanceof NotImplementedError) {
        showToast("error", "Reconcile runs over the REST API only. Use the qrdb CLI or the web client.");
        confirmReconcile = false;
      } else {
        showToast("error", errorText(err, "The reconcile did not run. Check the connection and try again."));
      }
    } finally {
      reconciling = false;
    }
  }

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
    <Button icon={RefreshCw} onclick={() => (confirmReconcile = true)} data-testid="roles-reconcile">Reconcile built-in roles</Button>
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

  {#if report !== null}
    <div class="flex flex-col gap-1 text-sm text-bone" data-testid="roles-reconcile-report">
      <p>Built-in roles of <span class="font-mono">{report.tenantId}</span>:</p>
      {#each report.roles as r (r.roleId || r.name)}
        <p>
          <span class="font-mono">{r.name}</span>:
          {#if r.created}created{:else if r.added.length === 0 && r.removed.length === 0}unchanged{:else}{r.added.length} added, {r.removed.length} removed{/if}
        </p>
      {/each}
    </div>
  {/if}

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

<ConfirmDialog
  bind:open={confirmReconcile}
  title="Reconcile built-in roles"
  message="Create any missing built-in role and set each built-in role's permissions to what this version defines. Custom roles are not touched."
  confirmLabel="Reconcile"
  busy={reconciling}
  onconfirm={reconcile}
  data-testid="roles-reconcile-confirm"
/>

{#if sheet !== ""}
  {#key sheet}
    <RoleSheet {client} roleId={sheet === "new" ? null : sheet} onclose={closeSheet} onsaved={() => void load()} />
  {/key}
{/if}
