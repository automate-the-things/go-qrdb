<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  UsersPage: the users of a tenant (or of all tenants). Look a user up by
  name, email or certificate thumbprint; select one to open its sheet.
  Deep links: #/access/users?sheet=<user id>, ?sheet=new, ?sheet=invite.
-->
<script lang="ts">
  import type { Client, User } from "@qrdb/sdk";
  import { TransportError } from "@qrdb/sdk";
  import { onMount } from "svelte";
  import { Search, UserPlus, Users } from "@lucide/svelte";
  import {
    Button,
    EmptyState,
    Field,
    Menu,
    Select,
    StatusDot,
    Table,
    TextInput,
    type Column,
    type Option,
    type Tone,
  } from "../../../../components/ui";
  import { showToast } from "$stores/toast.svelte.ts";
  import { identityStore } from "$stores/identity.svelte.ts";
  import { closeSheet, openSheet, routerStore } from "../../../../lib/router/router.svelte.ts";
  import PageHead from "../PageHead.svelte";
  import UserSheet from "./UserSheet.svelte";
  import InviteSheet from "./InviteSheet.svelte";

  let { client }: { client: Client } = $props();

  let tenantFilter = $state(identityStore.tenantId || "");
  let tenantOptions: Option[] = $state([]);
  let users: User[] = $state([]);
  let loading = $state(true);
  let query = $state("");
  let thumbprint = $state("");
  let searching = $state(false);
  let notFound = $state(false);

  const LIFECYCLE_TONE: Record<string, Tone> = {
    active: "ok",
    pending: "warn",
    suspended: "warn",
    locked: "danger",
    disabled: "neutral",
  };

  const columns: readonly Column<User>[] = [
    { id: "username", label: "Username", sortable: true },
    { id: "email", label: "Email", value: (u) => u.email ?? "", sortable: true },
    { id: "tenantId", label: "Tenant", sortable: true },
    { id: "lifecycle", label: "State", sortable: true },
    { id: "type", label: "Type", value: (u) => (u.system ? "System" : "User"), sortable: true },
  ];

  /** Lookup by name or email: a case-insensitive match on the loaded list. */
  const shown = $derived.by(() => {
    const q = query.trim().toLowerCase();
    if (q === "") return users;
    return users.filter(
      (u) =>
        u.username.toLowerCase().includes(q) ||
        (u.email ?? "").toLowerCase().includes(q) ||
        (u.name ?? "").toLowerCase().includes(q),
    );
  });

  const sheet = $derived(routerStore.sheet);

  // The store pages users (100 a page at most): the lookup filters the
  // loaded list, so every page is fetched, or a match past the first page
  // would never show.
  const USER_PAGE_SIZE = 100;

  // Each load is numbered: a reply for a load that is no longer the latest
  // (the tenant filter changed mid-load) is dropped, so the list never mixes
  // one filter's pages with another's.
  let loadSeq = 0;

  async function load(): Promise<void> {
    const seq = ++loadSeq;
    const filter = tenantFilter;
    loading = true;
    try {
      const all: User[] = [];
      for (let page = 1; ; page++) {
        const resp = await client.users.list({ ...(filter ? { tenantId: filter } : {}), page, pageSize: USER_PAGE_SIZE });
        if (seq !== loadSeq) return;
        const batch = resp.users ?? [];
        all.push(...batch);
        if (!resp.hasMore || batch.length === 0) break;
      }
      users = all;
    } catch (err: unknown) {
      if (seq !== loadSeq) return;
      if (err instanceof TransportError && [404, 501, 503].includes(err.statusCode ?? 0)) {
        users = [];
      } else {
        showToast("error", err instanceof Error ? err.message : "The users did not load. Check the connection and refresh.");
      }
    } finally {
      if (seq === loadSeq) loading = false;
    }
  }

  async function loadTenants(): Promise<void> {
    try {
      const resp = await client.tenants.list();
      tenantOptions = [
        { value: "", label: "All tenants" },
        ...(resp.tenants ?? []).map((t) => ({ value: t.id, label: t.name || t.id })),
      ];
    } catch {
      tenantOptions = [{ value: "", label: "All tenants" }];
    }
  }

  /** Finds the user bound to a certificate thumbprint and opens it. */
  async function findByThumbprint(event: SubmitEvent): Promise<void> {
    event.preventDefault();
    const tp = thumbprint.trim();
    if (tp === "") return;
    searching = true;
    notFound = false;
    try {
      const u = await client.users.getUserByCertThumbprint(tp);
      thumbprint = "";
      openSheet(u.id);
    } catch (err: unknown) {
      // HTTP answers 404; the Wails runtime rejects with the Go error string.
      if (
        (err instanceof TransportError && err.statusCode === 404) ||
        (err instanceof Error && /\bnot found\b/i.test(err.message))
      ) {
        notFound = true;
      } else {
        showToast("error", err instanceof Error ? err.message : "The lookup failed. Try again.");
      }
    } finally {
      searching = false;
    }
  }

  onMount(() => {
    void loadTenants();
    void load();
  });
</script>

<PageHead title="Users" description="Accounts, their state, roles and certificate bindings.">
  {#snippet actions()}
    <Menu
      items={[{ id: "invite", label: "Invite user", icon: UserPlus, onselect: () => openSheet("invite") }]}
      data-testid="users-more"
    />
    <Button variant="primary" icon={UserPlus} onclick={() => openSheet("new")} data-testid="users-create">
      Create user
    </Button>
  {/snippet}
</PageHead>

<div class="flex flex-col gap-4">
  <div class="grid gap-3 md:grid-cols-[14rem_1fr_1fr] md:items-end">
    <Field label="Tenant">
      {#snippet control(a)}
        <Select
          {...a}
          bind:value={tenantFilter}
          options={tenantOptions}
          onchange={() => void load()}
          data-testid="users-tenant"
        />
      {/snippet}
    </Field>
    <Field label="Find by name or email">
      {#snippet control(a)}
        <TextInput {...a} type="search" bind:value={query} data-testid="users-search" />
      {/snippet}
    </Field>
    <form class="flex items-end gap-2" data-testid="user-thumbprint-search" onsubmit={(e) => void findByThumbprint(e)}>
      <div class="grow">
        <Field label="Find by certificate thumbprint">
          {#snippet control(a)}
            <TextInput
              {...a}
              mono
              bind:value={thumbprint}
              oninput={() => (notFound = false)}
              data-testid="user-thumbprint-input"
            />
          {/snippet}
        </Field>
      </div>
      <Button
        type="submit"
        icon={Search}
        busy={searching}
        disabled={thumbprint.trim() === ""}
        data-testid="user-thumbprint-submit"
      >
        Find
      </Button>
    </form>
  </div>
  {#if notFound}
    <p class="text-sm text-brass-fg" role="status" data-testid="user-thumbprint-not-found">No user holds this certificate binding.</p>
  {/if}

  {#if !loading && users.length === 0}
    <EmptyState
      icon={Users}
      title="No users yet"
      description="Create a user, or invite one to activate their own account."
      actionLabel="Create user"
      onaction={() => openSheet("new")}
      data-testid="users-empty"
    />
  {:else}
    <Table
      {columns}
      rows={shown}
      rowkey={(u) => u.id}
      caption="Users"
      pageSize={25}
      onrowclick={(u) => openSheet(u.id)}
      data-testid="users-table"
    >
      {#snippet cell(u, col)}
        {#if col.id === "lifecycle"}
          <StatusDot tone={LIFECYCLE_TONE[u.lifecycle] ?? "neutral"} label={u.lifecycle} />
        {:else if col.id === "type"}
          {u.system ? "System" : "User"}
        {:else if col.id === "email"}
          {u.email ?? ""}
        {:else if col.id === "tenantId"}
          {u.tenantId}
        {:else}
          {u.username}
        {/if}
      {/snippet}
      {#snippet empty()}No user matches. Clear the search to see all users.{/snippet}
    </Table>
  {/if}
</div>

{#if sheet === "invite"}
  <InviteSheet {client} onclose={closeSheet} oninvited={() => void load()} />
{:else if sheet !== ""}
  {#key sheet}
    <UserSheet {client} userId={sheet === "new" ? null : sheet} onclose={closeSheet} onsaved={() => void load()} />
  {/key}
{/if}
