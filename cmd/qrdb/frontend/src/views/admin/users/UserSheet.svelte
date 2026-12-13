<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  The user sheet (#/access/users?sheet=user-<id>, or ?sheet=create-user):
  creates a user, or edits one. Its sections move the account through its
  lifecycle, assign roles and bind certificates; a change there is applied
  at once and the list beside the sheet refreshes.
-->
<script lang="ts">
  import type { Client, DatabaseInfo, Role, User } from "@qrdb/sdk";
  import { onMount } from "svelte";
  import { showToast } from "$stores/toast.svelte.ts";
  import TenantSelect from "../../../components/admin/TenantSelect.svelte";
  import { Button, Field, Sheet, Skeleton, TextInput } from "../../../components/ui/index.ts";
  import { routerStore } from "../../../lib/router/index.ts";
  import { defaultTenantId, errorText } from "../tenantDefault.ts";
  import UserCertBindingsSection from "./UserCertBindingsSection.svelte";
  import UserLifecycleSection from "./UserLifecycleSection.svelte";
  import UserRolesSection from "./UserRolesSection.svelte";

  let {
    client,
    userId,
    onclose,
    onsaved,
    onchanged,
  }: {
    client: Client;
    /** The user to edit; null creates one. */
    userId: string | null;
    onclose: () => void;
    /**
     * The user was created, saved or deleted: the sheet's work is done.
     * `sheetId` is the sheet this instance was opened on, so a save that
     * answers after another sheet opened does not close that one.
     */
    onsaved: (sheetId: string) => void;
    /** The user changed and the sheet stays open (lifecycle, roles, bindings). */
    onchanged: () => void;
  } = $props();

  let username = $state("");
  let email = $state("");
  let displayName = $state("");
  let tenantId = $state("");
  let selectedRoleIds: string[] = $state([]);
  let existingUser = $state<User | null>(null);
  let availableRoles: Role[] = $state([]);
  let databases: DatabaseInfo[] = $state([]);
  let loading = $state(true);
  let saving = $state(false);
  let deleting = $state(false);
  let confirmDelete = $state(false);

  // The sheet this instance belongs to, read once: a later sheet replaces
  // the instance, and a save or delete it started still names this one.
  const openedOn = routerStore.sheet ?? "";

  let isCreate = $derived(userId === null);
  let locked = $derived(existingUser?.system === true);

  /** Loads the existing user (if editing), the roles and the databases. */
  async function loadData(): Promise<void> {
    try {
      loading = true;
      const rolesResponse = await client.roles.list({});
      availableRoles = [...rolesResponse.roles];
      databases = await client.database.list();
      if (userId === null) {
        tenantId = await defaultTenantId(client);
      } else {
        const user = await client.users.get(userId);
        existingUser = user;
        username = user.username;
        email = user.email ?? "";
        displayName = user.name ?? "";
        // Never let tenantId become undefined: TenantSelect's $bindable
        // has a fallback value which throws if bound to undefined.
        tenantId = user.tenantId ?? "default";
        selectedRoleIds = [...user.roleIds];
      }
    } catch (err: unknown) {
      showToast("error", errorText(err, "Failed to load user data"));
    } finally {
      loading = false;
    }
  }

  /** Creates or updates the user from the form. */
  async function handleSave(event: SubmitEvent): Promise<void> {
    event.preventDefault();
    if (username.trim() === "") {
      showToast("warning", "Username is required");
      return;
    }
    try {
      saving = true;
      const trimmedEmail = email.trim();
      const trimmedName = displayName.trim();
      if (userId === null) {
        await client.users.create({
          username: username.trim(),
          // The daemon requires an email login key unless the user is
          // explicitly created without one; a blank field means "none".
          ...(trimmedEmail !== "" ? { email: trimmedEmail } : { withoutEmailLoginKey: true }),
          ...(trimmedName !== "" ? { name: trimmedName } : {}),
          tenantId: tenantId.trim(),
          roleIds: selectedRoleIds,
        });
        showToast("success", `User "${username}" created`);
      } else {
        await client.users.update({
          id: userId,
          username: username.trim(),
          ...(trimmedEmail !== "" ? { email: trimmedEmail } : {}),
          ...(trimmedName !== "" ? { name: trimmedName } : {}),
          // No roleIds: an existing user's roles change only through
          // roles.assign / roles.unassign (UserRolesSection), so a Save
          // racing an in-flight toggle cannot resend the stale set.
        });
        showToast("success", `User "${username}" updated`);
      }
      onsaved(openedOn);
    } catch (err: unknown) {
      showToast("error", errorText(err, "Failed to save user"));
    } finally {
      saving = false;
    }
  }

  /** Deletes the existing user after a second confirming click. */
  async function handleDelete(): Promise<void> {
    if (userId === null) return;
    if (!confirmDelete) {
      confirmDelete = true;
      return;
    }
    try {
      deleting = true;
      await client.users.delete(userId);
      showToast("success", `User "${username}" deleted`);
      onsaved(openedOn);
    } catch (err: unknown) {
      showToast("error", errorText(err, "Failed to delete user"));
    } finally {
      deleting = false;
      confirmDelete = false;
    }
  }

  /** A section changed the user: show the server's record and refresh the list. */
  function updated(user: User): void {
    existingUser = user;
    onchanged();
  }

  onMount(() => {
    void loadData();
  });
</script>

<Sheet
  open
  title={isCreate ? "Create user" : "Edit user"}
  description={isCreate ? "A new account in the chosen tenant." : username}
  {onclose}
  data-testid="user-sheet"
>
  {#if loading}
    <Skeleton lines={6} label="Loading user" />
  {:else}
    <div class="flex flex-col gap-8">
      <form
        id="user-form"
        class="flex flex-col gap-4"
        onsubmit={(e) => void handleSave(e)}
        novalidate
      >
        <Field label="Username" required>
          {#snippet control(c)}
            <TextInput
              {...c}
              bind:value={username}
              placeholder="Enter username"
              disabled={locked}
              data-testid="user-username"
            />
          {/snippet}
        </Field>
        <Field label="Email">
          {#snippet control(c)}
            <TextInput
              {...c}
              type="email"
              bind:value={email}
              placeholder="user@example.com"
              disabled={locked}
              data-testid="user-email"
            />
          {/snippet}
        </Field>
        <Field label="Display name">
          {#snippet control(c)}
            <TextInput
              {...c}
              bind:value={displayName}
              placeholder="Optional display name"
              disabled={locked}
              data-testid="user-name"
            />
          {/snippet}
        </Field>
        <Field label="Tenant" id="user-detail-tenant">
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
      </form>

      {#if existingUser !== null}
        <dl class="grid grid-cols-2 gap-3 text-sm" data-testid="user-metadata">
          <div>
            <dt class="text-lichen">User ID</dt>
            <dd class="break-all font-mono text-xs">{existingUser.id}</dd>
          </div>
          <div>
            <dt class="text-lichen">Type</dt>
            <dd>{existingUser.system ? "System user" : "User"}</dd>
          </div>
          <div>
            <dt class="text-lichen">Created</dt>
            <dd class="font-mono text-xs">{existingUser.createdAt}</dd>
          </div>
          <div>
            <dt class="text-lichen">Updated</dt>
            <dd class="font-mono text-xs">{existingUser.updatedAt}</dd>
          </div>
        </dl>
        <UserLifecycleSection {client} user={existingUser} onupdated={updated} />
      {/if}

      <UserRolesSection
        {client}
        {userId}
        roles={availableRoles}
        {databases}
        bind:selectedRoleIds
        onchanged={() => onchanged()}
      />

      {#if existingUser !== null}
        <UserCertBindingsSection {client} user={existingUser} onupdated={updated} />
      {/if}
    </div>
  {/if}
  {#snippet footer()}
    <div class="flex w-full flex-wrap gap-2">
      <Button
        variant="primary"
        type="submit"
        form="user-form"
        busy={saving}
        disabled={loading || username.trim() === ""}
        data-testid="user-save">{isCreate ? "Create" : "Save"}</Button
      >
      <Button variant="ghost" onclick={onclose} data-testid="user-cancel">Cancel</Button>
      {#if existingUser !== null && !existingUser.system}
        <Button
          variant="danger"
          class="ml-auto"
          busy={deleting}
          onclick={() => void handleDelete()}
          data-testid="user-delete">{confirmDelete ? "Confirm delete" : "Delete user"}</Button
        >
      {/if}
    </div>
  {/snippet}
</Sheet>
