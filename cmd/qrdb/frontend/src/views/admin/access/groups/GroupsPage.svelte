<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  GroupsPage: the groups of a tenant (or of all tenants). Select one to open
  its sheet. Deep links: #/access/groups?sheet=<group id>, ?sheet=new.
-->
<script lang="ts">
  import type { Client, Group } from "@qrdb/sdk";
  import { onMount } from "svelte";
  import { Plus, UsersRound } from "@lucide/svelte";
  import { Button, EmptyState, Field, Select, Table, type Column, type Option } from "../../../../components/ui";
  import { showToast } from "$stores/toast.svelte.ts";
  import { identityStore } from "$stores/identity.svelte.ts";
  import { closeSheet, openSheet, routerStore } from "../../../../lib/router/router.svelte.ts";
  import { errorText } from "../../tenantDefault.ts";
  import { tenantFilterOptions } from "../tenantOptions.ts";
  import PageHead from "../PageHead.svelte";
  import GroupSheet from "./GroupSheet.svelte";

  let { client }: { client: Client } = $props();

  let tenantFilter = $state(identityStore.tenantId || "");
  let tenantOptions: Option[] = $state([{ value: "", label: "All tenants" }]);
  let groups: Group[] = $state([]);
  let loading = $state(true);

  const columns: readonly Column<Group>[] = [
    { id: "name", label: "Name", sortable: true },
    { id: "description", label: "Description" },
    { id: "tenantId", label: "Tenant", sortable: true },
    { id: "roles", label: "Roles", value: (g) => g.roleIds.length, numeric: true, sortable: true },
  ];

  const sheet = $derived(routerStore.sheet);

  async function load(): Promise<void> {
    loading = true;
    try {
      const resp = await client.groups.list(tenantFilter ? { tenantId: tenantFilter } : {});
      groups = [...(resp.groups ?? [])];
    } catch (err: unknown) {
      showToast("error", errorText(err, "The groups did not load. Check the connection and refresh."));
    } finally {
      loading = false;
    }
  }

  onMount(() => {
    void tenantFilterOptions(client).then((o) => (tenantOptions = o));
    void load();
  });
</script>

<PageHead title="Groups" description="Sets of users that share roles.">
  {#snippet actions()}
    <Button variant="primary" icon={Plus} onclick={() => openSheet("new")} data-testid="groups-create">Create group</Button>
  {/snippet}
</PageHead>

<div class="flex flex-col gap-4">
  <div class="md:w-56">
    <Field label="Tenant">
      {#snippet control(a)}
        <Select {...a} bind:value={tenantFilter} options={tenantOptions} onchange={() => void load()} data-testid="groups-tenant" />
      {/snippet}
    </Field>
  </div>

  {#if !loading && groups.length === 0}
    <EmptyState
      icon={UsersRound}
      title="No groups yet"
      description="Create a group to grant the same roles to many users."
      actionLabel="Create group"
      onaction={() => openSheet("new")}
      data-testid="groups-empty"
    />
  {:else}
    <Table
      {columns}
      rows={groups}
      rowkey={(g) => g.id}
      caption="Groups"
      filterable
      pageSize={25}
      onrowclick={(g) => openSheet(g.id)}
      data-testid="groups-table"
    >
      {#snippet cell(g, col)}
        {#if col.id === "roles"}
          {g.roleIds.length}
        {:else if col.id === "description"}
          <span class="text-lichen">{g.description}</span>
        {:else if col.id === "tenantId"}
          {g.tenantId}
        {:else}
          {g.name}
        {/if}
      {/snippet}
      {#snippet empty()}No group matches. Clear the filter to see all groups.{/snippet}
    </Table>
  {/if}
</div>

{#if sheet !== ""}
  {#key sheet}
    <GroupSheet {client} groupId={sheet === "new" ? null : sheet} onclose={closeSheet} onsaved={() => void load()} />
  {/key}
{/if}
