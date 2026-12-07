<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  Licensed under the Apache License, Version 2.0 (the "License");
  you may not use this file except in compliance with the License.
  You may obtain a copy of the License at

      http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing, software
  distributed under the License is distributed on an "AS IS" BASIS,
  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
  See the License for the specific language governing permissions and
  limitations under the License.

  Role detail: creates a role (roleId null) or edits one. A role is a name,
  the tenant it belongs to and its permissions. A system role is built in:
  its name is locked and it cannot be deleted. Deleting a custom role asks
  first, naming the role.
-->
<script lang="ts">
  import type { Client, Role } from "@qrdb/sdk";
  import { onMount } from "svelte";
  import { ChevronLeft } from "@lucide/svelte";
  import { showToast } from "$stores/toast.svelte.ts";
  import { Button, ConfirmDialog, Field, Skeleton, TextInput } from "../../components/ui/index.ts";
  import PermissionTreePicker from "../../components/admin/PermissionTreePicker.svelte";
  import TenantSelect from "../../components/admin/TenantSelect.svelte";
  import { defaultTenantId, errorText } from "./tenantDefault.ts";

  let {
    client,
    roleId,
    onBack,
  }: {
    client: Client;
    roleId: string | null;
    onBack: () => void;
  } = $props();

  let name = $state("");
  let tenantId = $state("");
  let selectedPermissions = $state<string[]>([]);
  let existingRole = $state<Role | null>(null);
  let loading = $state(true);
  let saving = $state(false);
  let deleting = $state(false);
  let confirmDelete = $state(false);
  let saveError = $state("");

  let isCreate = $derived(roleId === null);
  let isSystem = $derived(existingRole?.system === true);
  let pageTitle = $derived(isCreate ? "Create Role" : "Edit Role");

  /** Loads the role being edited, or the default tenant for a new one. */
  async function loadData(): Promise<void> {
    try {
      loading = true;
      if (roleId === null) {
        tenantId = await defaultTenantId(client);
      } else {
        const role = await client.roles.get(roleId);
        existingRole = role;
        name = role.name;
        // TenantSelect's bound value has a fallback that throws on undefined.
        tenantId = role.tenantId ?? "default";
        selectedPermissions = [...role.permissions];
      }
    } catch (err: unknown) {
      showToast("error", errorText(err, "Failed to load role data"));
    } finally {
      loading = false;
    }
  }

  /** Creates or saves the role from the form. */
  async function handleSave(event: SubmitEvent): Promise<void> {
    event.preventDefault();
    const trimmed = name.trim();
    if (trimmed === "") {
      saveError = "Enter a name for the role.";
      return;
    }
    saveError = "";
    try {
      saving = true;
      if (roleId === null) {
        await client.roles.create({
          name: trimmed,
          tenantId: tenantId.trim(),
          permissions: selectedPermissions,
        });
        showToast("success", `Role "${trimmed}" created`);
      } else {
        await client.roles.update({ id: roleId, name: trimmed, permissions: selectedPermissions });
        showToast("success", `Role "${trimmed}" saved`);
      }
      onBack();
    } catch (err: unknown) {
      showToast("error", errorText(err, "Failed to save role"));
    } finally {
      saving = false;
    }
  }

  /** Deletes the role once the dialog is confirmed. */
  async function handleDelete(): Promise<void> {
    if (roleId === null) return;
    const roleName = existingRole?.name ?? name;
    try {
      deleting = true;
      await client.roles.delete(roleId);
      confirmDelete = false;
      showToast("success", `Role "${roleName}" deleted`);
      onBack();
    } catch (err: unknown) {
      confirmDelete = false;
      showToast("error", errorText(err, "Failed to delete role"));
    } finally {
      deleting = false;
    }
  }

  onMount(() => {
    void loadData();
  });
</script>

<div class="flex flex-col gap-8" data-testid="role-detail">
  <header class="flex flex-wrap items-center gap-3">
    <Button variant="ghost" size="sm" icon={ChevronLeft} onclick={onBack}>Back</Button>
    <h2 class="text-lg font-semibold">{pageTitle}</h2>
    {#if isSystem}
      <span class="text-sm text-lichen" data-testid="role-system"
        >System role: built in, so its name is locked and it cannot be deleted.</span
      >
    {/if}
  </header>

  {#if loading}
    <Skeleton lines={4} label="Loading role" />
  {:else}
    <form
      id="role-detail-form"
      class="flex flex-col gap-8"
      onsubmit={(e) => void handleSave(e)}
      novalidate
    >
      <section class="flex max-w-md flex-col gap-4">
        <h3 class="text-base font-semibold">Details</h3>
        <Field label="Name" required error={saveError}>
          {#snippet control(c)}
            <TextInput
              {...c}
              bind:value={name}
              placeholder="Enter role name"
              disabled={isSystem}
              data-testid="role-name"
            />
          {/snippet}
        </Field>
        <Field label="Tenant" id="role-detail-tenant">
          {#snippet control(c)}
            <TenantSelect
              id={c.id}
              {client}
              bind:value={tenantId}
              allowEmpty={false}
              allowCreate={true}
              size="sm"
            />
          {/snippet}
        </Field>
        {#if existingRole !== null}
          <dl class="grid grid-cols-2 gap-3 text-sm" data-testid="role-metadata">
            <div>
              <dt class="text-lichen">Created</dt>
              <dd class="break-all font-mono">{existingRole.createdAt}</dd>
            </div>
            <div>
              <dt class="text-lichen">Updated</dt>
              <dd class="break-all font-mono">{existingRole.updatedAt}</dd>
            </div>
          </dl>
        {/if}
      </section>

      <section class="flex flex-col gap-2">
        <h3 class="text-base font-semibold">Permissions</h3>
        <p class="text-sm text-lichen">Select the permissions to assign to this role.</p>
        <PermissionTreePicker
          {client}
          {selectedPermissions}
          onchange={(p) => (selectedPermissions = p)}
        />
      </section>

      <div class="flex flex-wrap gap-2">
        <Button
          variant="primary"
          type="submit"
          busy={saving}
          disabled={name.trim() === ""}
          data-testid="role-save">{isCreate ? "Create" : "Save"}</Button
        >
        <Button variant="ghost" onclick={onBack}>Cancel</Button>
        {#if existingRole !== null && !isSystem}
          <Button
            variant="danger"
            class="ml-auto"
            onclick={() => (confirmDelete = true)}
            data-testid="role-delete">Delete</Button
          >
        {/if}
      </div>
    </form>
  {/if}
</div>

<ConfirmDialog
  bind:open={confirmDelete}
  title="Delete role"
  message={`Delete role ${existingRole?.name ?? name}. The server removes it for good; it cannot be restored.`}
  confirmLabel="Delete"
  busy={deleting}
  onconfirm={handleDelete}
  data-testid="role-delete-confirm"
/>
