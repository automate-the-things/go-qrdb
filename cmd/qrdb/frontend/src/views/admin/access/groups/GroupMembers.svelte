<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  GroupMembers: the members of one group. Members inherit the group's roles.
-->
<script lang="ts">
  import type { Client, GroupMember } from "@qrdb/sdk";
  import { onMount } from "svelte";
  import { Trash2, UserPlus } from "@lucide/svelte";
  import { Button, Field, IconButton, Table, TextInput, type Column } from "../../../../components/ui";
  import { showToast } from "$stores/toast.svelte.ts";
  import { errorText } from "../../tenantDefault.ts";
  import Panel from "../Panel.svelte";

  let { client, groupId }: { client: Client; groupId: string } = $props();

  let members: GroupMember[] = $state([]);
  let userId = $state("");
  let busy = $state(false);

  const columns: readonly Column<GroupMember>[] = [
    { id: "username", label: "Username", sortable: true },
    { id: "userId", label: "User ID", mono: true },
    { id: "actions", label: "Actions", width: "w-16" },
  ];

  async function load(): Promise<void> {
    try {
      members = [...(await client.groups.members(groupId))];
    } catch (err: unknown) {
      showToast("error", errorText(err, "The members did not load. Reopen the group."));
    }
  }

  async function add(event: SubmitEvent): Promise<void> {
    event.preventDefault();
    const id = userId.trim();
    if (id === "") return;
    busy = true;
    try {
      await client.groups.addMember(groupId, id);
      userId = "";
      showToast("success", `Added user ${id}`);
      await load();
    } catch (err: unknown) {
      showToast("error", errorText(err, "The member was not added. Check the user ID and try again."));
    } finally {
      busy = false;
    }
  }

  async function remove(m: GroupMember): Promise<void> {
    busy = true;
    try {
      await client.groups.removeMember(groupId, m.userId);
      showToast("success", `Removed ${m.username || m.userId}`);
      await load();
    } catch (err: unknown) {
      showToast("error", errorText(err, "The member was not removed. Try again."));
    } finally {
      busy = false;
    }
  }

  onMount(() => void load());
</script>

<Panel title="Members" description="Members inherit the group's roles." data-testid="group-members">
  <Table {columns} rows={members} rowkey={(m) => m.userId} caption="Members" data-testid="group-member">
    {#snippet cell(m, col)}
      {#if col.id === "actions"}
        <IconButton
          icon={Trash2}
          label="Remove {m.username || m.userId}"
          variant="danger"
          size="sm"
          disabled={busy}
          data-testid="group-member-remove"
          onclick={() => void remove(m)}
        />
      {:else if col.id === "userId"}
        {m.userId}
      {:else}
        {m.username}
      {/if}
    {/snippet}
    {#snippet empty()}
      <span data-testid="group-members-empty">No members yet. Add a user below.</span>
    {/snippet}
  </Table>

  <form class="mt-4 flex items-end gap-2" novalidate onsubmit={(e) => void add(e)}>
    <div class="grow">
      <Field label="User ID">
        {#snippet control(a)}
          <TextInput {...a} mono bind:value={userId} data-testid="group-member-id" />
        {/snippet}
      </Field>
    </div>
    <Button type="submit" icon={UserPlus} {busy} disabled={userId.trim() === ""} data-testid="group-member-add">
      Add member
    </Button>
  </form>
</Panel>
