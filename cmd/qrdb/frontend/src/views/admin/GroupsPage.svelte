<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  Groups (#/access/groups): a tenant's groups, sets of users of that tenant
  that share roles. Create one (?sheet=create-group); a group's detail
  (?sheet=group-<id>) edits its name, description and roles, adds and
  removes members, and deletes it after a confirmation that names it.
-->
<script lang="ts">
  import type { Client, Group } from "@qrdb/sdk";
  import { onMount } from "svelte";
  import { Plus, RefreshCw, UsersRound } from "@lucide/svelte";
  import { showToast } from "$stores/toast.svelte.ts";
  import { identityStore } from "$stores/identity.svelte.ts";
  import {
    Button,
    EmptyState,
    Field,
    Select,
    Sheet,
    Skeleton,
    Table,
  } from "../../components/ui/index.ts";
  import type { Column, Option } from "../../components/ui/index.ts";
  import { closeSheet, openSheet, routerStore } from "../../lib/router/index.ts";
  import { errorText } from "../cluster/cluster-form.ts";
  import GroupSheet from "./GroupSheet.svelte";

  let { client }: { client: Client } = $props();

  /** Tenant whose groups are listed; empty means the caller's own tenant. */
  let tenantFilter = $state(identityStore.tenantId || "");
  let tenants = $state<Option[]>([]);
  let groups = $state<Group[]>([]);
  let listError = $state("");
  let loaded = $state(false);
  let listBusy = $state(false);
  // Identity of the latest list request; a newer one drops it.
  let listRequest = 0;

  let sheet = $derived(routerStore.sheet ?? "");
  let createOpen = $derived(sheet === "create-group");
  let detailId = $derived(sheet.startsWith("group-") ? sheet.slice("group-".length) : null);
  let detail = $derived(detailId === null ? null : (groups.find((g) => g.id === detailId) ?? null));
  let filterOptions = $derived<Option[]>([
    { value: "", label: "Your tenant" },
    ...tenants,
    ...(tenantFilter !== "" && !tenants.some((t) => t.value === tenantFilter)
      ? [{ value: tenantFilter, label: tenantFilter }]
      : []),
  ]);
  let createTenantId = $derived(
    tenantFilter || identityStore.tenantId || (tenants[0]?.value ?? ""),
  );

  const columns: Column<Group>[] = [
    { id: "name", label: "Name", sortable: true },
    { id: "description", label: "Description" },
    { id: "tenantId", label: "Tenant", sortable: true },
    { id: "roles", label: "Roles", sortable: true, numeric: true, value: (g) => g.roleIds.length },
    { id: "id", label: "Group", mono: true },
  ];

  async function loadTenants(): Promise<void> {
    try {
      const resp = await client.tenants.list();
      tenants = (resp.tenants ?? []).map((t) => ({
        value: t.id,
        label: t.name ? `${t.name} (${t.id})` : t.id,
      }));
    } catch {
      // A caller without the tenant list still lists its own tenant's groups.
      tenants = [];
    }
  }

  async function loadGroups(): Promise<void> {
    const tid = tenantFilter;
    const request = ++listRequest;
    listBusy = true;
    try {
      const resp = await client.groups.list(tid !== "" ? { tenantId: tid } : {});
      if (request !== listRequest) return;
      groups = [...(resp.groups ?? [])];
      listError = "";
    } catch (err: unknown) {
      if (request !== listRequest) return;
      groups = [];
      listError = `The node did not return the groups: ${errorText(err)}. Check the connection and your access, then refresh.`;
      showToast("error", `${errorText(err)}.`);
    } finally {
      if (request === listRequest) {
        listBusy = false;
        loaded = true;
      }
    }
  }

  function selectTenant(tid: string): void {
    if (tid === tenantFilter) return;
    tenantFilter = tid;
    groups = [];
    // A group of the previous tenant must not stay open under this one.
    if (detailId !== null) closeSheet();
    void loadGroups();
  }

  function created(g: Group): void {
    // Show the tenant the group was created in, so the new row is in view.
    tenantFilter = g.tenantId;
    closeSheet();
    void loadGroups();
  }

  async function refresh(): Promise<void> {
    await loadTenants();
    await loadGroups();
  }

  onMount(() => {
    void refresh();
  });
</script>

<div class="flex flex-col gap-8" data-testid="groups-page">
  <header class="flex flex-wrap items-start justify-between gap-3">
    <div>
      <h1 class="text-2xl font-semibold">Groups</h1>
      <p class="text-sm text-lichen">Sets of users of one tenant that share roles.</p>
    </div>
    <div class="flex flex-wrap gap-2">
      <Button
        icon={RefreshCw}
        busy={listBusy}
        onclick={() => void refresh()}
        data-testid="groups-refresh">Refresh</Button
      >
      <Button
        variant="primary"
        icon={Plus}
        onclick={() => openSheet("create-group")}
        data-testid="groups-create">Create group</Button
      >
    </div>
  </header>

  <div class="md:w-72">
    <Field label="Tenant" hint="The tenant whose groups are listed.">
      {#snippet control(c)}
        <Select
          {...c}
          options={filterOptions}
          value={tenantFilter}
          onchange={(e) => selectTenant((e.currentTarget as HTMLSelectElement).value)}
          data-testid="groups-tenant"
        />
      {/snippet}
    </Field>
  </div>

  {#if listError !== ""}
    <p role="alert" class="text-sm" data-testid="groups-error">{listError}</p>
  {/if}

  {#if !loaded}
    <Skeleton lines={4} />
  {:else if groups.length === 0 && listError === ""}
    <EmptyState
      icon={UsersRound}
      title="No groups yet"
      description="Create a group to grant the same roles to many users of a tenant."
      actionLabel="Create group"
      actionIcon={Plus}
      onaction={() => openSheet("create-group")}
      data-testid="groups-empty"
    />
  {:else}
    <Table
      {columns}
      rows={groups}
      rowkey={(g) => g.id}
      caption="Groups"
      filterable
      onrowclick={(g) => openSheet(`group-${g.id}`)}
      data-testid="groups-table"
    >
      {#snippet cell(g, col)}
        {#if col.id === "roles"}
          {g.roleIds.length}
        {:else if col.id === "description"}
          {g.description}
        {:else if col.id === "tenantId"}
          {g.tenantId}
        {:else if col.id === "id"}
          {g.id}
        {:else}
          {g.name}
        {/if}
      {/snippet}
      {#snippet empty()}No group matches the filter.{/snippet}
    </Table>
  {/if}
</div>

{#if createOpen}
  <GroupSheet
    {client}
    group={null}
    {tenants}
    defaultTenantId={createTenantId}
    onclose={closeSheet}
    oncreated={created}
    onchanged={() => void loadGroups()}
  />
{:else if detail !== null}
  {#key detail.id}
    <GroupSheet
      {client}
      group={detail}
      {tenants}
      defaultTenantId={detail.tenantId}
      onclose={closeSheet}
      oncreated={created}
      onchanged={() => void loadGroups()}
    />
  {/key}
{:else if detailId !== null}
  <Sheet open title="Group" onclose={closeSheet} data-testid="group-missing-sheet">
    {#if !loaded || listBusy}
      <Skeleton lines={4} />
    {:else}
      <p class="text-sm text-lichen" data-testid="group-detail-missing">
        This group is not among the listed groups. Choose its tenant above, or refresh the list.
      </p>
    {/if}
  </Sheet>
{/if}
