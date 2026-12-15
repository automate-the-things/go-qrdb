<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  GroupSheet: the create form (?sheet=create-group, group null) or one
  group's detail (?sheet=group-<id>): name, description, tenant and the roles
  every member inherits; the detail adds the members and Delete group. A
  group carries only its own tenant's roles, so switching the tenant of a
  new group drops the selection and loads that tenant's roles.
-->
<script lang="ts">
  import type { Client, Group, Role } from "@qrdb/sdk";
  import { onMount } from "svelte";
  import { showToast } from "$stores/toast.svelte.ts";
  import {
    Button,
    ConfirmDialog,
    Field,
    Select,
    Sheet,
    TextInput,
    Toggle,
  } from "../../components/ui/index.ts";
  import type { Option } from "../../components/ui/index.ts";
  import { errorText } from "../cluster/cluster-form.ts";
  import GroupMembers from "./GroupMembers.svelte";

  let {
    client,
    group,
    tenants,
    defaultTenantId,
    onclose,
    oncreated,
    onchanged,
  }: {
    client: Client;
    /** The group shown; null for the create form. */
    group: Group | null;
    /** The tenants a new group may belong to; empty when the list is unavailable. */
    tenants: readonly Option[];
    /** The tenant a new group starts in. */
    defaultTenantId: string;
    onclose: () => void;
    /** A group was created. */
    oncreated: (g: Group) => void;
    /** The group was saved or deleted: the list must reload. */
    onchanged: () => void;
  } = $props();

  let name = $state("");
  let description = $state("");
  let tenantId = $state("");
  let roleIds = $state<string[]>([]);
  let roles = $state<Role[]>([]);
  let rolesError = $state("");
  let nameError = $state("");
  let tenantError = $state("");
  // A server refusal is about the whole form (a role refused by the
  // Security Officer guard, say), not the Name field.
  let saveError = $state("");
  let busy = $state(false);
  let confirmDelete = $state(false);

  let isCreate = $derived(group === null);
  // A tenant the list does not hold (the group's own, or one typed by hand)
  // stays selectable.
  let tenantOptions = $derived(
    tenantId === "" || tenants.some((t) => t.value === tenantId)
      ? tenants
      : [...tenants, { value: tenantId, label: tenantId }],
  );

  /** Identity of the latest roles request; an older reply is dropped. */
  let rolesRequest = 0;

  /**
   * Loads the roles of tenant tid. A reply is applied only while it answers
   * the latest request and tid is still the selected tenant, so a slow reply
   * for a tenant switched away from never replaces the current tenant's roles.
   */
  async function loadRoles(tid: string): Promise<void> {
    const request = ++rolesRequest;
    if (tid === "") {
      roles = [];
      return;
    }
    try {
      const page = await client.roles.list({ tenantId: tid });
      if (request !== rolesRequest || tid !== tenantId) return;
      roles = [...(page.roles ?? [])];
      rolesError = "";
    } catch (err: unknown) {
      if (request !== rolesRequest) return;
      roles = [];
      rolesError = `The roles of tenant ${tid} did not load: ${errorText(err)}.`;
    }
  }

  function selectTenant(tid: string): void {
    if (tid === tenantId) return;
    tenantId = tid;
    tenantError = "";
    roleIds = [];
    roles = [];
    void loadRoles(tid);
  }

  function setRole(id: string, on: boolean): void {
    const rest = roleIds.filter((r) => r !== id);
    roleIds = on ? [...rest, id] : rest;
  }

  async function save(event: SubmitEvent): Promise<void> {
    event.preventDefault();
    const n = name.trim();
    nameError = n === "" ? "Enter a group name, unique within its tenant." : "";
    tenantError = isCreate && tenantId === "" ? "Choose the tenant the group belongs to." : "";
    saveError = "";
    if (nameError !== "" || tenantError !== "") return;
    busy = true;
    try {
      if (group === null) {
        const created = await client.groups.create({
          name: n,
          tenantId,
          description: description.trim(),
          roleIds,
        });
        showToast("success", `Group "${created.name}" created`);
        oncreated(created);
      } else {
        const updated = await client.groups.update({
          id: group.id,
          name: n,
          description: description.trim(),
          roleIds,
        });
        showToast("success", `Group "${updated.name}" saved`);
        onchanged();
      }
    } catch (err: unknown) {
      saveError = `The group was not ${isCreate ? "created" : "saved"}: ${errorText(err)}.`;
      showToast("error", `${errorText(err)}.`);
    } finally {
      busy = false;
    }
  }

  async function remove(): Promise<void> {
    if (group === null) return;
    const g = group;
    busy = true;
    try {
      await client.groups.delete(g.id);
      showToast("success", `Group "${g.name}" deleted`);
      confirmDelete = false;
      onchanged();
      onclose();
    } catch (err: unknown) {
      confirmDelete = false;
      showToast("error", `${errorText(err)}.`);
    } finally {
      busy = false;
    }
  }

  onMount(() => {
    if (group === null) {
      tenantId = defaultTenantId;
    } else {
      name = group.name;
      description = group.description;
      tenantId = group.tenantId;
      roleIds = [...group.roleIds];
    }
    void loadRoles(tenantId);
  });
</script>

<Sheet
  open
  title={group === null ? "Create group" : `Group ${group.name}`}
  description={group === null
    ? "A set of users of one tenant that share roles."
    : "Members inherit the group's roles."}
  {onclose}
  data-testid={group === null ? "group-create-sheet" : "group-detail-sheet"}
>
  <div class="flex flex-col gap-6">
    <form id="group-form" class="flex flex-col gap-4" onsubmit={(e) => void save(e)} novalidate>
      {#if saveError !== ""}
        <p role="alert" class="text-sm" data-testid="group-save-error">{saveError}</p>
      {/if}
      <Field label="Name" required error={nameError}>
        {#snippet control(c)}<TextInput
            {...c}
            bind:value={name}
            data-testid="group-name"
          />{/snippet}
      </Field>
      <Field label="Description">
        {#snippet control(c)}<TextInput
            {...c}
            bind:value={description}
            data-testid="group-description"
          />{/snippet}
      </Field>
      {#if group === null && tenants.length === 0}
        <Field
          label="Tenant"
          hint="The tenant list is not available to you; enter the tenant ID."
          required
          error={tenantError}
        >
          {#snippet control(c)}
            <TextInput
              {...c}
              mono
              value={tenantId}
              onchange={(e) => selectTenant((e.currentTarget as HTMLInputElement).value.trim())}
              data-testid="group-tenant"
            />
          {/snippet}
        </Field>
      {:else}
        <Field
          label="Tenant"
          hint={group === null
            ? "Members and roles come from this tenant."
            : "A group stays in its tenant."}
          required
          error={tenantError}
        >
          {#snippet control(c)}
            <Select
              {...c}
              options={tenantOptions}
              value={tenantId}
              placeholder="Choose a tenant"
              disabled={group !== null}
              onchange={(e) => selectTenant((e.currentTarget as HTMLSelectElement).value)}
              data-testid="group-tenant"
            />
          {/snippet}
        </Field>
      {/if}
      <fieldset class="flex flex-col gap-2" data-testid="group-roles">
        <legend class="mb-2 text-sm font-medium">Roles</legend>
        {#each roles as role (role.id)}
          <Toggle
            checked={roleIds.includes(role.id)}
            label={role.name}
            onchange={(on) => setRole(role.id, on)}
            data-testid={`group-role-${role.name}`}
          />
        {:else}
          <p class="text-sm text-lichen">
            {rolesError !== ""
              ? rolesError
              : tenantId === ""
                ? "Choose a tenant to see its roles."
                : `Tenant ${tenantId} has no roles yet.`}
          </p>
        {/each}
      </fieldset>
    </form>

    {#if group !== null}
      <GroupMembers {client} {group} />
    {/if}
  </div>

  {#snippet footer()}
    <div class="flex w-full items-center gap-2">
      {#if group !== null}
        <Button
          variant="danger"
          disabled={busy}
          onclick={() => (confirmDelete = true)}
          data-testid="group-delete">Delete group</Button
        >
      {/if}
      <span class="flex-1"></span>
      <Button variant="primary" type="submit" form="group-form" {busy} data-testid="group-save"
        >{group === null ? "Create group" : "Save"}</Button
      >
    </div>
  {/snippet}
</Sheet>

{#if group !== null}
  <ConfirmDialog
    bind:open={confirmDelete}
    title="Delete group"
    message={`Delete group "${group.name}". Its members lose the roles it grants; the users themselves stay.`}
    confirmLabel="Delete group"
    danger
    {busy}
    onconfirm={remove}
    data-testid="group-delete-confirm"
  />
{/if}
