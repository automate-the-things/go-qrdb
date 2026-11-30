<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  UserSheet: the detail sheet of one user (or the create form when userId is
  null). Profile, lifecycle (activate, suspend, unsuspend), roles and
  certificate bindings. Its URL is #/access/users?sheet=<user id> (or
  ?sheet=new).
-->
<script lang="ts">
  import type { Client, Role, User } from "@qrdb/sdk";
  import { onMount } from "svelte";
  import {
    Button,
    ConfirmDialog,
    Field,
    Select,
    Sheet,
    Skeleton,
    StatusDot,
    TextInput,
    Toggle,
    type Option,
    type Tone,
  } from "../../../../components/ui";
  import { showToast } from "$stores/toast.svelte.ts";
  import { defaultTenantId, errorText } from "../../tenantDefault.ts";
  import Panel from "../Panel.svelte";
  import UserBindings from "./UserBindings.svelte";

  let {
    client,
    userId,
    onclose,
    onsaved,
  }: {
    client: Client;
    userId: string | null;
    onclose: () => void;
    /** Called after a change the list must show (create, save, delete). */
    onsaved: () => void;
  } = $props();

  let open = $state(true);
  let loading = $state(true);
  let saving = $state(false);
  let busy = $state(false);
  let confirmDelete = $state(false);
  let usernameError = $state("");

  let username = $state("");
  let email = $state("");
  let displayName = $state("");
  let tenantId = $state("");
  let tenantOptions: Option[] = $state([]);
  let roles: Role[] = $state([]);
  let selectedRoleIds: string[] = $state([]);
  let user: User | null = $state(null);
  /** Bumped when a refused role change must redraw the toggles. */
  let roleRedraw = $state(0);
  let rolePending = $state(false);

  const isCreate = $derived(userId === null);

  /**
   * The lifecycle states the server moves to active (EnableUser) and to
   * disabled (DisableUser), as in pkg/user/lifecycle.go. A suspended user
   * is reinstated by Unsuspend (users:suspend), not by Enable, and only an
   * active user is suspended (Suspend, users:suspend): suspend and disable
   * are distinct actions with distinct permissions and outcomes.
   */
  const ENABLEABLE = new Set(["pending", "locked", "disabled"]);
  const DISABLEABLE = new Set(["pending", "active", "suspended", "locked"]);

  const LIFECYCLE_TONE: Record<string, Tone> = {
    active: "ok",
    pending: "warn",
    suspended: "warn",
    locked: "danger",
    disabled: "neutral",
  };

  /** The enable action named by what it does to this state. */
  function enableLabel(lifecycle: string): string {
    if (lifecycle === "pending") return "Activate user";
    return "Enable user";
  }

  async function load(): Promise<void> {
    loading = true;
    try {
      const [roleList, tenantList] = await Promise.all([
        client.roles.list({}),
        client.tenants.list().catch(() => ({ tenants: [] })),
      ]);
      roles = [...roleList.roles];
      tenantOptions = (tenantList.tenants ?? []).map((t) => ({ value: t.id, label: t.name || t.id }));
      if (userId === null) {
        tenantId = await defaultTenantId(client);
        if (tenantId !== "" && !tenantOptions.some((o) => o.value === tenantId)) {
          tenantOptions = [{ value: tenantId, label: tenantId }, ...tenantOptions];
        }
      } else {
        const u = await client.users.get(userId);
        user = u;
        username = u.username;
        email = u.email ?? "";
        displayName = u.name ?? "";
        tenantId = u.tenantId ?? "";
        selectedRoleIds = [...u.roleIds];
      }
    } catch (err: unknown) {
      showToast("error", errorText(err, "The user did not load. Check the connection and reopen it."));
    } finally {
      loading = false;
    }
  }

  async function save(event: SubmitEvent): Promise<void> {
    event.preventDefault();
    if (username.trim() === "") {
      usernameError = "Enter a username.";
      return;
    }
    saving = true;
    const trimmedEmail = email.trim();
    const trimmedName = displayName.trim();
    try {
      if (isCreate) {
        await client.users.create({
          username: username.trim(),
          // A blank email means the user has no email login key.
          ...(trimmedEmail !== "" ? { email: trimmedEmail } : { withoutEmailLoginKey: true }),
          ...(trimmedName !== "" ? { name: trimmedName } : {}),
          tenantId: tenantId.trim(),
          roleIds: selectedRoleIds,
        });
        showToast("success", `Created user ${username.trim()}`);
      } else {
        // No roleIds: an existing user's roles change only through
        // assign/unassign, so a save cannot resend a stale role set.
        await client.users.update({
          id: userId!,
          username: username.trim(),
          ...(trimmedEmail !== "" ? { email: trimmedEmail } : {}),
          ...(trimmedName !== "" ? { name: trimmedName } : {}),
        });
        showToast("success", `Saved user ${username.trim()}`);
      }
      onsaved();
      close();
    } catch (err: unknown) {
      showToast("error", errorText(err, "The user was not saved. Check the fields and try again."));
    } finally {
      saving = false;
    }
  }

  /**
   * Assigns or unassigns one role. For an existing user the change is sent
   * at once, one at a time: the server replaces the whole role set on each
   * change, so two in flight could undo each other.
   */
  async function toggleRole(roleId: string, on: boolean): Promise<void> {
    if (rolePending) {
      roleRedraw++;
      return;
    }
    if (!isCreate) {
      rolePending = true;
      try {
        if (on) {
          await client.roles.assign(userId!, roleId);
          showToast("success", "Role assigned");
        } else {
          await client.roles.unassign(userId!, roleId);
          showToast("success", "Role unassigned");
        }
      } catch (err: unknown) {
        rolePending = false;
        roleRedraw++;
        showToast("error", errorText(err, "The role did not change. Try again."));
        return;
      }
      rolePending = false;
    }
    selectedRoleIds = on
      ? [...selectedRoleIds.filter((id) => id !== roleId), roleId]
      : selectedRoleIds.filter((id) => id !== roleId);
  }

  type LifecycleAction = "enable" | "disable" | "suspend" | "unsuspend";

  async function transition(action: LifecycleAction): Promise<void> {
    if (user === null) return;
    const before = user.lifecycle;
    busy = true;
    try {
      await client.users[action](user.id);
      user = await client.users.get(user.id);
      const verb =
        action === "enable"
          ? before === "pending"
            ? "Activated"
            : "Enabled"
          : action === "disable"
            ? "Disabled"
            : action === "suspend"
              ? "Suspended"
              : "Unsuspended";
      showToast("success", `${verb} user ${user.username}`);
      onsaved();
    } catch (err: unknown) {
      showToast("error", errorText(err, "The user's state did not change. Try again."));
    } finally {
      busy = false;
    }
  }

  async function remove(): Promise<void> {
    if (user === null) return;
    busy = true;
    try {
      await client.users.delete(user.id);
      showToast("success", `Deleted user ${user.username}`);
      confirmDelete = false;
      onsaved();
      close();
    } catch (err: unknown) {
      showToast("error", errorText(err, "The user was not deleted. Try again."));
    } finally {
      busy = false;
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
  title={isCreate ? "Create user" : user ? user.username : "User"}
  description={isCreate ? "A new account in a tenant." : (user?.id ?? "")}
  onclose={close}
  data-testid="user-sheet"
>
  {#if loading}
    <Skeleton lines={6} />
  {:else}
    <div class="flex flex-col gap-4">
      {#if user}
        <div class="flex flex-wrap items-center gap-3" data-testid="user-lifecycle">
          <span data-testid="user-lifecycle-badge">
            <StatusDot tone={LIFECYCLE_TONE[user.lifecycle] ?? "neutral"} label={user.lifecycle} />
          </span>
          {#if ENABLEABLE.has(user.lifecycle)}
            <Button size="sm" variant="primary" {busy} data-testid="user-enable" onclick={() => void transition("enable")}>
              {enableLabel(user.lifecycle)}
            </Button>
          {/if}
          {#if user.lifecycle === "suspended"}
            <Button size="sm" variant="primary" {busy} data-testid="user-unsuspend" onclick={() => void transition("unsuspend")}>
              Unsuspend user
            </Button>
          {/if}
          {#if user.lifecycle === "active"}
            <Button size="sm" {busy} data-testid="user-suspend" onclick={() => void transition("suspend")}>Suspend user</Button>
          {/if}
          {#if DISABLEABLE.has(user.lifecycle)}
            <Button size="sm" {busy} data-testid="user-disable" onclick={() => void transition("disable")}>Disable user</Button>
          {/if}
        </div>
      {/if}

      <form id="user-form" novalidate class="flex flex-col gap-3" onsubmit={(e) => void save(e)}>
        <Field label="Username" required error={usernameError}>
          {#snippet control(a)}
            <TextInput {...a} bind:value={username} oninput={() => (usernameError = "")} data-testid="user-username" />
          {/snippet}
        </Field>
        <Field label="Email" hint="The login key. Blank creates a user without one.">
          {#snippet control(a)}
            <TextInput {...a} type="email" bind:value={email} data-testid="user-email" />
          {/snippet}
        </Field>
        <Field label="Display name">
          {#snippet control(a)}
            <TextInput {...a} bind:value={displayName} data-testid="user-name" />
          {/snippet}
        </Field>
        <Field label="Tenant">
          {#snippet control(a)}
            <Select {...a} bind:value={tenantId} options={tenantOptions} disabled={!isCreate} data-testid="user-tenant" />
          {/snippet}
        </Field>
      </form>

      <Panel title="Roles" description="Roles grant this user permissions." data-testid="user-roles">
        {#key roleRedraw}
          <div class="flex flex-col gap-2">
            {#each roles as role (role.id)}
              <Toggle
                checked={selectedRoleIds.includes(role.id)}
                label={role.name}
                disabled={rolePending}
                data-testid="user-role-{role.name}"
                onchange={(on) => void toggleRole(role.id, on)}
              />
            {:else}
              <p class="text-sm text-lichen">No roles yet. Create one on the roles page.</p>
            {/each}
          </div>
        {/key}
      </Panel>

      {#if user}
        <UserBindings {client} {user} onchange={(u) => (user = u)} />
      {/if}
    </div>
  {/if}

  {#snippet footer()}
    <div class="flex w-full items-center gap-2">
      {#if user}
        <Button variant="danger" disabled={busy} data-testid="user-delete" onclick={() => (confirmDelete = true)}>
          Delete user
        </Button>
      {/if}
      <span class="flex-1"></span>
      <Button variant="ghost" onclick={close} data-testid="user-cancel">Cancel</Button>
      <Button variant="primary" type="submit" form="user-form" busy={saving} data-testid="user-save">
        {isCreate ? "Create user" : "Save"}
      </Button>
    </div>
  {/snippet}
</Sheet>

{#if user}
  <ConfirmDialog
    bind:open={confirmDelete}
    title="Delete user {user.username}"
    message="Delete user {user.username}, their role assignments and certificate bindings. This cannot be undone."
    confirmLabel="Delete user"
    {busy}
    onconfirm={remove}
    data-testid="user-delete-confirm"
  />
{/if}
