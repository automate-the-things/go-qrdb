<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  A user's roles in the user sheet, and the databases they reach through
  them. For an existing user a role toggle is applied at once; for a new
  one it is part of the create request.
-->
<script lang="ts">
  import type { Client, DatabaseInfo, Role } from "@qrdb/sdk";
  import { showToast } from "$stores/toast.svelte.ts";
  import { errorText } from "../tenantDefault.ts";

  let {
    client,
    userId,
    roles,
    databases,
    selectedRoleIds = $bindable([]),
    onchanged,
  }: {
    client: Client;
    /** The user whose roles change at once; null for a user being created. */
    userId: string | null;
    roles: readonly Role[];
    databases: readonly DatabaseInfo[];
    selectedRoleIds: string[];
    /** The server accepted a role change. */
    onchanged: () => void;
  } = $props();

  /** Set while any role assign / unassign request of this user is running. */
  let roleChangePending = $state(false);

  /** Databases the user has access to through the selected roles. */
  let accessibleDatabases = $derived.by(() => {
    if (databases.length === 0) return [];
    const perms = roles.filter((r) => selectedRoleIds.includes(r.id)).flatMap((r) => r.permissions);
    if (perms.some((p) => p === "*" || p === "database:*" || p.startsWith("admin:")))
      return [...databases];
    const names = new Set<string>();
    for (const perm of perms) {
      const [kind, name] = perm.split(":");
      if (kind === "database" && name !== undefined) names.add(name);
    }
    if (names.size === 0) return [...databases];
    return databases.filter((db) => names.has(db.name));
  });

  /**
   * Toggles a role ID in the selected roles set. For an existing user the
   * change is applied at once through roles.assign / roles.unassign. While
   * any role change is in flight every role toggle waits for it: all role
   * checkboxes are disabled and a toggle that still arrives is ignored and
   * its box put back. The server replaces the user's whole role set on each
   * change, so two concurrent changes (even to different roles) could undo
   * each other; one at a time keeps them ordered. selectedRoleIds stays the
   * authoritative state and changes only once the server accepts the
   * change. On a refusal the checkbox is put back to that state, undoing
   * the browser's own toggle.
   */
  async function toggleRole(roleId: string, box?: HTMLInputElement): Promise<void> {
    const revert = (): void => {
      if (box !== undefined) box.checked = selectedRoleIds.includes(roleId);
    };
    if (roleChangePending) {
      revert();
      return;
    }
    const assigned = selectedRoleIds.includes(roleId);
    if (userId !== null) {
      roleChangePending = true;
      try {
        if (assigned) {
          await client.roles.unassign(userId, roleId);
          showToast("success", "Role unassigned");
        } else {
          await client.roles.assign(userId, roleId);
          showToast("success", "Role assigned");
        }
      } catch (err: unknown) {
        roleChangePending = false;
        revert();
        showToast("error", errorText(err, "Failed to change role"));
        return;
      }
      roleChangePending = false;
    }
    selectedRoleIds = assigned
      ? selectedRoleIds.filter((id) => id !== roleId)
      : [...selectedRoleIds, roleId];
    if (userId !== null) onchanged();
  }
</script>

<section class="flex flex-col gap-3" aria-labelledby="user-roles-heading" data-testid="user-roles">
  <h3 id="user-roles-heading" class="text-sm font-semibold text-bone">Roles</h3>
  {#if roles.length === 0}
    <p class="text-sm text-lichen">No roles available.</p>
  {:else}
    <div class="flex max-h-80 flex-col gap-1 overflow-y-auto">
      {#each roles as role (role.id)}
        <label class="flex cursor-pointer items-start gap-3 rounded-sm px-2 py-1.5 hover:bg-bone/5">
          <input
            type="checkbox"
            class="mt-0.5 size-4 accent-verdigris"
            checked={selectedRoleIds.includes(role.id)}
            disabled={roleChangePending}
            data-testid="user-role-{role.name}"
            onchange={(e) => void toggleRole(role.id, e.currentTarget)}
          />
          <span class="flex flex-col">
            <span class="text-sm text-bone">{role.name}</span>
            <span class="text-xs text-lichen">
              {role.tenantId} &middot; {role.permissions.length} permission{role.permissions
                .length !== 1
                ? "s"
                : ""}
            </span>
          </span>
          {#if role.system}
            <span class="ml-auto text-xs text-lichen">System</span>
          {/if}
        </label>
      {/each}
    </div>
  {/if}

  {#if databases.length > 0}
    <h4 class="text-sm font-medium text-bone">Database access</h4>
    <p class="text-xs text-lichen">Databases accessible through assigned roles.</p>
    <ul class="flex flex-wrap gap-2" data-testid="user-database-access">
      {#each accessibleDatabases as db (db.name)}
        <li class="rounded-sm border border-pewter px-2 py-0.5 font-mono text-xs text-bone">
          {db.name}
        </li>
      {:else}
        <li class="text-sm text-lichen">No database access.</li>
      {/each}
    </ul>
  {/if}
</section>
