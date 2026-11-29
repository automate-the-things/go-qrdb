<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  GroupSheet: one group (or the create form when groupId is null): name,
  description, tenant, the roles its members inherit, and the members.
  Its URL is #/access/groups?sheet=<group id> (or ?sheet=new).
-->
<script lang="ts">
  import type { Client, Group, Role } from "@qrdb/sdk";
  import { onMount } from "svelte";
  import {
    Button,
    ConfirmDialog,
    Field,
    Select,
    Sheet,
    Skeleton,
    TextInput,
    Toggle,
    type Option,
  } from "../../../../components/ui";
  import { showToast } from "$stores/toast.svelte.ts";
  import { defaultTenantId, errorText } from "../../tenantDefault.ts";
  import { tenantOptions as listTenants, withTenant } from "../tenantOptions.ts";
  import Panel from "../Panel.svelte";
  import GroupMembers from "./GroupMembers.svelte";

  let {
    client,
    groupId,
    onclose,
    onsaved,
  }: {
    client: Client;
    groupId: string | null;
    onclose: () => void;
    /** Called after a change the list must show (create, save, delete). */
    onsaved: () => void;
  } = $props();

  let open = $state(true);
  let loading = $state(true);
  let saving = $state(false);
  let deleting = $state(false);
  let confirmDelete = $state(false);
  let nameError = $state("");

  let group: Group | null = $state(null);
  let name = $state("");
  let description = $state("");
  let tenantId = $state("");
  let tenantOptions: Option[] = $state([]);
  let roles: Role[] = $state([]);
  let roleIds: string[] = $state([]);

  const isCreate = $derived(groupId === null);

  async function loadRoles(): Promise<void> {
    try {
      roles = [...(await client.roles.list(tenantId ? { tenantId } : {})).roles];
    } catch {
      roles = [];
    }
  }

  async function load(): Promise<void> {
    try {
      const options = await listTenants(client);
      if (groupId === null) {
        tenantId = await defaultTenantId(client);
      } else {
        const g = await client.groups.get(groupId);
        group = g;
        name = g.name;
        description = g.description;
        tenantId = g.tenantId;
        roleIds = [...g.roleIds];
      }
      tenantOptions = withTenant(options, tenantId);
      await loadRoles();
    } catch (err: unknown) {
      showToast("error", errorText(err, "The group did not load. Check the connection and reopen it."));
    } finally {
      loading = false;
    }
  }

  function setRole(id: string, on: boolean): void {
    const rest = roleIds.filter((r) => r !== id);
    roleIds = on ? [...rest, id] : rest;
  }

  async function save(event: SubmitEvent): Promise<void> {
    event.preventDefault();
    if (name.trim() === "") {
      nameError = "Enter a group name.";
      return;
    }
    saving = true;
    try {
      if (isCreate) {
        await client.groups.create({ name: name.trim(), tenantId, description: description.trim(), roleIds });
        showToast("success", `Created group ${name.trim()}`);
      } else {
        await client.groups.update({ id: groupId!, name: name.trim(), description: description.trim(), roleIds });
        showToast("success", `Saved group ${name.trim()}`);
      }
      onsaved();
      close();
    } catch (err: unknown) {
      showToast("error", errorText(err, "The group was not saved. Check the fields and try again."));
    } finally {
      saving = false;
    }
  }

  async function remove(): Promise<void> {
    if (group === null) return;
    deleting = true;
    try {
      await client.groups.delete(group.id);
      showToast("success", `Deleted group ${group.name}`);
      confirmDelete = false;
      onsaved();
      close();
    } catch (err: unknown) {
      confirmDelete = false;
      showToast("error", errorText(err, "The group was not deleted. Try again."));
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

<Sheet
  bind:open
  title={isCreate ? "Create group" : (group?.name ?? "Group")}
  description={isCreate ? "A set of users that share roles." : (group?.id ?? "")}
  onclose={close}
  data-testid="group-sheet"
>
  {#if loading}
    <Skeleton lines={6} />
  {:else}
    <div class="flex flex-col gap-4">
      <form id="group-form" novalidate class="flex flex-col gap-3" onsubmit={(e) => void save(e)}>
        <Field label="Name" required error={nameError}>
          {#snippet control(a)}
            <TextInput {...a} bind:value={name} oninput={() => (nameError = "")} data-testid="group-name" />
          {/snippet}
        </Field>
        <Field label="Description">
          {#snippet control(a)}
            <TextInput {...a} bind:value={description} data-testid="group-description" />
          {/snippet}
        </Field>
        <Field label="Tenant">
          {#snippet control(a)}
            <Select
              {...a}
              bind:value={tenantId}
              options={tenantOptions}
              disabled={!isCreate}
              onchange={() => {
                roleIds = [];
                void loadRoles();
              }}
              data-testid="group-tenant"
            />
          {/snippet}
        </Field>
      </form>

      <Panel title="Roles" description="Every member inherits these roles." data-testid="group-roles">
        <div class="flex flex-col gap-2">
          {#each roles as role (role.id)}
            <Toggle
              checked={roleIds.includes(role.id)}
              label={role.name}
              data-testid="group-role-{role.name}"
              onchange={(on) => setRole(role.id, on)}
            />
          {:else}
            <p class="text-sm text-lichen">No roles in this tenant yet. Create one on the roles page.</p>
          {/each}
        </div>
      </Panel>

      {#if group}
        <GroupMembers {client} groupId={group.id} />
      {/if}
    </div>
  {/if}

  {#snippet footer()}
    <div class="flex w-full items-center gap-2">
      {#if group}
        <Button variant="danger" disabled={deleting} data-testid="group-delete" onclick={() => (confirmDelete = true)}>
          Delete group
        </Button>
      {/if}
      <span class="flex-1"></span>
      <Button variant="ghost" onclick={close} data-testid="group-cancel">Cancel</Button>
      <Button variant="primary" type="submit" form="group-form" busy={saving} data-testid="group-save">
        {isCreate ? "Create group" : "Save"}
      </Button>
    </div>
  {/snippet}
</Sheet>

{#if group}
  <ConfirmDialog
    bind:open={confirmDelete}
    title="Delete group {group.name}"
    message="Delete group {group.name}. Its members lose the roles it grants. This cannot be undone."
    confirmLabel="Delete group"
    danger
    busy={deleting}
    onconfirm={remove}
    data-testid="group-delete-confirm"
  />
{/if}
