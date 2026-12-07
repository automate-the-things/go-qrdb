<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  GroupMembers: the members of one group, with Remove, and Add member over
  the users of the group's tenant (a member must be in the group's tenant).
  User IDs are Snowflakes above 2^53, so they stay strings throughout. A
  caller without the user directory names the user by ID instead.
-->
<script lang="ts">
  import type { Client, Group, GroupMember, User } from "@qrdb/sdk";
  import { onMount } from "svelte";
  import { UserPlus } from "@lucide/svelte";
  import { showToast } from "$stores/toast.svelte.ts";
  import { Button, Field, Select, Table, TextInput } from "../../components/ui/index.ts";
  import type { Column } from "../../components/ui/index.ts";
  import { errorText } from "../cluster/cluster-form.ts";
  import { listAllUsers } from "../home/homeData.ts";

  let { client, group }: { client: Client; group: Group } = $props();

  let members = $state<GroupMember[]>([]);
  let membersError = $state("");
  let users = $state<User[]>([]);
  let usersError = $state("");
  let userId = $state("");
  let addError = $state("");
  let busy = $state(false);

  const columns: Column<GroupMember>[] = [
    { id: "username", label: "Username", sortable: true },
    { id: "userId", label: "User", mono: true },
    { id: "actions", label: "Actions", width: "w-24" },
  ];

  let directoryUnavailable = $derived(usersError !== "" && users.length === 0);
  // Only the group's tenant's users who are not members yet can be added.
  let candidates = $derived(
    users.filter((u) => tenantOf(u) === group.tenantId && !members.some((m) => m.userId === u.id)),
  );

  /**
   * The tenant of a listed user. users.list hands back the node's record
   * as sent, and pkg/user.User names the field tenantID, not the tenantId
   * the SDK type declares.
   */
  function tenantOf(u: User): string {
    return (u as User & { tenantID?: string }).tenantID ?? u.tenantId ?? "";
  }

  async function loadMembers(): Promise<void> {
    try {
      members = [...(await client.groups.members(group.id))];
      membersError = "";
    } catch (err: unknown) {
      membersError = `The members did not load: ${errorText(err)}. Close the group and open it again.`;
    }
  }

  async function loadUsers(): Promise<void> {
    try {
      users = await listAllUsers(client);
      usersError = "";
    } catch (err: unknown) {
      usersError = `The user list did not load: ${errorText(err)}.`;
    }
  }

  function memberName(id: string): string {
    return (
      users.find((u) => u.id === id)?.username ??
      members.find((m) => m.userId === id)?.username ??
      id
    );
  }

  async function add(event: SubmitEvent): Promise<void> {
    event.preventDefault();
    const id = userId.trim();
    if (!/^[1-9][0-9]*$/.test(id)) {
      addError = directoryUnavailable
        ? "Enter the user ID, a whole number such as 42."
        : "Choose the user to add.";
      return;
    }
    addError = "";
    busy = true;
    try {
      await client.groups.addMember(group.id, id);
      showToast("success", `${memberName(id)} added to group "${group.name}"`);
      userId = "";
      await loadMembers();
    } catch (err: unknown) {
      addError = `The member was not added: ${errorText(err)}. A member must belong to tenant ${group.tenantId}.`;
      showToast("error", `${errorText(err)}.`);
    } finally {
      busy = false;
    }
  }

  async function remove(m: GroupMember): Promise<void> {
    busy = true;
    try {
      await client.groups.removeMember(group.id, m.userId);
      showToast("success", `${m.username || m.userId} removed from group "${group.name}"`);
      await loadMembers();
    } catch (err: unknown) {
      showToast("error", `${errorText(err)}.`);
    } finally {
      busy = false;
    }
  }

  onMount(() => {
    void loadMembers();
    void loadUsers();
  });
</script>

<section class="flex flex-col gap-4" data-testid="group-members">
  <h3 class="text-sm font-medium">Members</h3>
  {#if membersError !== ""}
    <p role="alert" class="text-sm" data-testid="group-members-error">{membersError}</p>
  {/if}
  <Table {columns} rows={members} rowkey={(m) => m.userId} caption={`Members of ${group.name}`}>
    {#snippet cell(m, col)}
      {#if col.id === "actions"}
        <Button
          size="sm"
          variant="ghost"
          disabled={busy}
          onclick={() => void remove(m)}
          aria-label={`Remove ${m.username || m.userId}`}
          data-testid="group-member-remove">Remove</Button
        >
      {:else if col.id === "userId"}
        {m.userId}
      {:else}
        {m.username}
      {/if}
    {/snippet}
    {#snippet empty()}
      <span data-testid="group-members-empty"
        >No members yet. Add a user of tenant {group.tenantId} below.</span
      >
    {/snippet}
  </Table>

  <form
    class="flex flex-wrap items-end gap-2"
    onsubmit={(e) => void add(e)}
    novalidate
    data-testid="group-member-form"
  >
    <div class="grow">
      {#if directoryUnavailable}
        <Field
          label="User ID"
          hint="The user directory is not available to you; name the user by ID."
          error={addError}
        >
          {#snippet control(c)}<TextInput
              {...c}
              mono
              bind:value={userId}
              data-testid="group-member-id"
            />{/snippet}
        </Field>
      {:else}
        <Field
          label="User"
          hint={`Users of tenant ${group.tenantId} who are not members yet.`}
          error={addError}
        >
          {#snippet control(c)}
            <Select
              {...c}
              options={candidates.map((u) => ({ value: u.id, label: u.username }))}
              bind:value={userId}
              placeholder={candidates.length === 0 ? "No user to add" : "Choose a user"}
              data-testid="group-member-user"
            />
          {/snippet}
        </Field>
      {/if}
    </div>
    <Button type="submit" icon={UserPlus} {busy} data-testid="group-member-add">Add member</Button>
  </form>
</section>
