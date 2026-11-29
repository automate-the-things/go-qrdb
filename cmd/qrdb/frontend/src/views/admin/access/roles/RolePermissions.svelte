<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  RolePermissions: the permissions of a role. The server's permission
  catalogue is a switch per permission, grouped by category; a scoped
  permission the catalogue does not list (for example kv:read:db/orders) is
  added by name.
-->
<script lang="ts">
  import type { Client, PermissionCategory } from "@qrdb/sdk";
  import { onMount } from "svelte";
  import { Plus, X } from "@lucide/svelte";
  import { Button, Field, IconButton, Skeleton, TextInput, Toggle } from "../../../../components/ui";
  import Panel from "../Panel.svelte";

  let {
    client,
    permissions = $bindable(),
    disabled = false,
  }: {
    client: Client;
    permissions: string[];
    disabled?: boolean;
  } = $props();

  let categories: readonly PermissionCategory[] = $state([]);
  let loading = $state(true);
  let extra = $state("");
  let extraError = $state("");

  const known = $derived(new Set(categories.flatMap((c) => c.permissions)));
  const scoped = $derived(permissions.filter((p) => !known.has(p)));

  function set(permission: string, on: boolean): void {
    const rest = permissions.filter((p) => p !== permission);
    permissions = on ? [...rest, permission] : rest;
  }

  function addScoped(event: SubmitEvent): void {
    event.preventDefault();
    const p = extra.trim();
    if (p === "") return;
    if (!/^[^\s:]+(:[^\s:]+)+$/.test(p)) {
      extraError = "Write it as resource:action, with an optional scope, as in kv:read:db/orders.";
      return;
    }
    if (!permissions.includes(p)) permissions = [...permissions, p];
    extra = "";
  }

  async function load(): Promise<void> {
    try {
      categories = (await client.roles.listPermissions()).categories;
    } catch {
      categories = [];
    } finally {
      loading = false;
    }
  }

  onMount(() => void load());
</script>

<Panel
  title="Permissions"
  description="{permissions.length} granted. A user holding the role may do each of these."
  data-testid="role-permissions"
>
  {#if loading}
    <Skeleton lines={4} />
  {:else}
    <div class="flex flex-col gap-4">
      {#each categories as category (category.name)}
        <fieldset class="flex flex-col gap-2" data-testid="role-category-{category.group}">
          <legend class="mb-1 text-sm font-medium text-bone">{category.name}</legend>
          {#each category.permissions as permission (permission)}
            <Toggle
              checked={permissions.includes(permission)}
              label={permission}
              {disabled}
              data-testid="role-permission-{permission}"
              onchange={(on) => set(permission, on)}
            />
          {/each}
        </fieldset>
      {/each}

      {#if scoped.length > 0}
        <ul class="flex flex-wrap gap-2" aria-label="Scoped permissions" data-testid="role-scoped">
          {#each scoped as permission (permission)}
            <li class="flex items-center gap-1 rounded-sm border border-pewter px-2 py-0.5 font-mono text-sm">
              {permission}
              {#if !disabled}
                <IconButton icon={X} label="Remove {permission}" size="sm" variant="ghost" onclick={() => set(permission, false)} />
              {/if}
            </li>
          {/each}
        </ul>
      {/if}

      {#if !disabled}
        <form class="flex items-end gap-2" novalidate onsubmit={addScoped}>
          <div class="grow">
            <Field label="Add a scoped permission" error={extraError}>
              {#snippet control(a)}
                <TextInput
                  {...a}
                  mono
                  bind:value={extra}
                  oninput={() => (extraError = "")}
                  data-testid="role-permission-extra"
                />
              {/snippet}
            </Field>
          </div>
          <Button type="submit" icon={Plus} disabled={extra.trim() === ""} data-testid="role-permission-add">Add</Button>
        </form>
      {/if}
    </div>
  {/if}
</Panel>
