<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  RoleSheet: one role (or the create form when roleId is null): its name,
  tenant and permissions. A built-in role is read-only. Its URL is
  #/access/roles?sheet=<role id> (or ?sheet=new).
-->
<script lang="ts">
  import type { Client, Role } from "@qrdb/sdk";
  import { onMount } from "svelte";
  import {
    Button,
    ConfirmDialog,
    Field,
    Select,
    Sheet,
    Skeleton,
    TextInput,
    type Option,
  } from "../../../../components/ui";
  import { showToast } from "$stores/toast.svelte.ts";
  import { defaultTenantId, errorText } from "../../tenantDefault.ts";
  import { tenantOptions as listTenants, withTenant } from "../tenantOptions.ts";
  import RolePermissions from "./RolePermissions.svelte";

  let {
    client,
    roleId,
    onclose,
    onsaved,
  }: {
    client: Client;
    roleId: string | null;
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

  let role = $state<Role | null>(null);
  let name = $state("");
  let tenantId = $state("");
  let tenantOptions: Option[] = $state([]);
  let permissions: string[] = $state([]);

  const isCreate = $derived(roleId === null);
  const readOnly = $derived(role?.system === true);

  async function load(): Promise<void> {
    try {
      const options = await listTenants(client);
      if (roleId === null) {
        tenantId = await defaultTenantId(client);
      } else {
        const r = await client.roles.get(roleId);
        role = r;
        name = r.name;
        tenantId = r.tenantId;
        permissions = [...r.permissions];
      }
      tenantOptions = withTenant(options, tenantId);
    } catch (err: unknown) {
      showToast("error", errorText(err, "The role did not load. Check the connection and reopen it."));
    } finally {
      loading = false;
    }
  }

  async function save(event: SubmitEvent): Promise<void> {
    event.preventDefault();
    if (name.trim() === "") {
      nameError = "Enter a role name.";
      return;
    }
    saving = true;
    try {
      if (isCreate) {
        await client.roles.create({ name: name.trim(), tenantId, permissions });
        showToast("success", `Created role ${name.trim()}`);
      } else {
        await client.roles.update({ id: roleId!, name: name.trim(), permissions });
        showToast("success", `Saved role ${name.trim()}`);
      }
      onsaved();
      close();
    } catch (err: unknown) {
      showToast("error", errorText(err, "The role was not saved. Check the fields and try again."));
    } finally {
      saving = false;
    }
  }

  async function remove(): Promise<void> {
    if (role === null) return;
    deleting = true;
    try {
      await client.roles.delete(role.id);
      showToast("success", `Deleted role ${role.name}`);
      confirmDelete = false;
      onsaved();
      close();
    } catch (err: unknown) {
      confirmDelete = false;
      showToast("error", errorText(err, "The role was not deleted. Try again."));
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
  title={isCreate ? "Create role" : (role?.name ?? "Role")}
  description={readOnly ? "A built-in role. It cannot be changed or deleted." : isCreate ? "A named set of permissions." : (role?.id ?? "")}
  onclose={close}
  data-testid="role-sheet"
>
  {#if loading}
    <Skeleton lines={6} />
  {:else}
    <div class="flex flex-col gap-4">
      <form id="role-form" novalidate class="flex flex-col gap-3" onsubmit={(e) => void save(e)}>
        <Field label="Name" required error={nameError}>
          {#snippet control(a)}
            <TextInput
              {...a}
              bind:value={name}
              readonly={readOnly}
              oninput={() => (nameError = "")}
              data-testid="role-name"
            />
          {/snippet}
        </Field>
        <Field label="Tenant">
          {#snippet control(a)}
            <Select {...a} bind:value={tenantId} options={tenantOptions} disabled={!isCreate} data-testid="role-tenant" />
          {/snippet}
        </Field>
      </form>
      <RolePermissions {client} bind:permissions disabled={readOnly} />
    </div>
  {/if}

  {#snippet footer()}
    <div class="flex w-full items-center gap-2">
      {#if role && !readOnly}
        <Button variant="danger" disabled={deleting} data-testid="role-delete" onclick={() => (confirmDelete = true)}>
          Delete role
        </Button>
      {/if}
      <span class="flex-1"></span>
      <Button variant="ghost" onclick={close} data-testid="role-cancel">{readOnly ? "Close" : "Cancel"}</Button>
      {#if !readOnly}
        <Button variant="primary" type="submit" form="role-form" busy={saving} data-testid="role-save">
          {isCreate ? "Create role" : "Save"}
        </Button>
      {/if}
    </div>
  {/snippet}
</Sheet>

{#if role}
  <ConfirmDialog
    bind:open={confirmDelete}
    title="Delete role {role.name}"
    message="Delete role {role.name}. Users and groups holding it lose its permissions. This cannot be undone."
    confirmLabel="Delete role"
    danger
    busy={deleting}
    onconfirm={remove}
    data-testid="role-delete-confirm"
  />
{/if}
