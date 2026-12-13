<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  Users (#/access/users): every account of the chosen tenant (all tenants
  by default), filtered by lifecycle (?filter=pending, ...). A pending row
  activates in place. A row opens the user sheet (?sheet=user-<id>);
  Create user opens it empty (?sheet=create-user). A user is also found by
  username, email or certificate thumbprint, which opens their sheet.
-->
<script lang="ts">
  import type { Client, User } from "@qrdb/sdk";
  import { TransportError } from "@qrdb/sdk";
  import { onMount } from "svelte";
  import { MailPlus, Plus, RefreshCw, UserRound } from "@lucide/svelte";
  import { showToast } from "$stores/toast.svelte.ts";
  import { identityStore } from "$stores/identity.svelte.ts";
  import TenantSelect from "../../components/admin/TenantSelect.svelte";
  import InviteUserModal from "../../components/admin/InviteUserModal.svelte";
  import {
    Button,
    EmptyState,
    Field,
    SegmentedControl,
    Select,
    Skeleton,
    StatusDot,
    Table,
    TextInput,
  } from "../../components/ui/index.ts";
  import type { Column } from "../../components/ui/index.ts";
  import {
    closeSheet,
    openSheet,
    routerFilter,
    routerStore,
    setFilter,
  } from "../../lib/router/index.ts";
  import { listAllUsers } from "../home/homeData.ts";
  import { errorText } from "./tenantDefault.ts";
  import { LIFECYCLES, lifecycleLabel, lifecycleTone } from "./users/lifecycle.ts";
  import UserSheet from "./users/UserSheet.svelte";

  let { client }: { client: Client } = $props();

  const CREATE_SHEET = "create-user";
  const USER_SHEET = "user-";

  /** Tenant filter: empty string means all tenants. */
  let filterTenantId = $state(identityStore.tenantId || "");
  let users: User[] = $state([]);
  let loading = $state(true);
  /** The user whose row Activate is running ("" when none). */
  let activating = $state("");
  let showInvite = $state(false);

  let searchThumbprint = $state("");
  let searching = $state(false);
  let thumbprintNotFound = $state(false);
  let lookupQuery = $state("");
  /** Which index the lookup searches. Chosen explicitly: a username may
   * itself contain an "@" and differ from the account's email. */
  let lookupBy = $state<"username" | "email">("username");
  let lookingUp = $state(false);
  /** The not-found message for the last username/email lookup, or "". */
  let lookupNotFound = $state("");

  /** The lifecycle filter, carried in the URL (?filter=<lifecycle>). */
  let lifecycle = $derived.by(() => {
    const value = routerFilter.view === "users" ? routerFilter.value : "";
    return (LIFECYCLES as readonly string[]).includes(value) ? value : "all";
  });
  let counts = $derived.by(() => {
    const out = new Map<string, number>();
    for (const u of users) out.set(u.lifecycle, (out.get(u.lifecycle) ?? 0) + 1);
    return out;
  });
  let lifecycleOptions = $derived([
    { value: "all", label: `All (${users.length})` },
    ...LIFECYCLES.map((l) => ({ value: l, label: `${lifecycleLabel(l)} (${counts.get(l) ?? 0})` })),
  ]);
  let shown = $derived(
    lifecycle === "all" ? users : users.filter((u) => u.lifecycle === lifecycle),
  );

  let sheet = $derived(routerStore.sheet ?? "");
  /** The sheet's user: an ID, null to create one, undefined when no user sheet is open. */
  let sheetUser = $derived<string | null | undefined>(
    sheet === CREATE_SHEET
      ? null
      : sheet.startsWith(USER_SHEET)
        ? sheet.slice(USER_SHEET.length)
        : undefined,
  );

  const columns: Column<User>[] = [
    { id: "username", label: "Username", sortable: true },
    { id: "tenantId", label: "Tenant", sortable: true },
    { id: "lifecycle", label: "Lifecycle", sortable: true },
    { id: "type", label: "Type", sortable: true, value: (r) => (r.system ? "System" : "User") },
    { id: "id", label: "ID", sortable: true, mono: true },
    { id: "actions", label: "Actions", value: () => "" },
  ];

  /** Fetches every page of the user list, within the tenant filter. */
  async function fetchUsers(): Promise<void> {
    try {
      loading = true;
      users = await listAllUsers(client, filterTenantId);
    } catch (err: unknown) {
      if (
        err instanceof TransportError &&
        (err.statusCode === 404 || err.statusCode === 501 || err.statusCode === 503)
      ) {
        users = [];
      } else {
        showToast("error", err instanceof Error ? err.message : "Failed to fetch users");
      }
    } finally {
      loading = false;
    }
  }

  function chooseLifecycle(value: string): void {
    setFilter("users", value === "all" ? "" : value);
  }

  function openUser(id: string): void {
    openSheet(`${USER_SHEET}${id}`);
  }

  /** Activates a pending account from its row: pending → active. */
  async function activateRow(u: User): Promise<void> {
    try {
      activating = u.id;
      const updated = await client.users.activatePending(u.id);
      users = users.map((x) => (x.id === updated.id ? updated : x));
      showToast("success", `User "${u.username}" activated: the account is active and can sign in`);
    } catch (err: unknown) {
      showToast(
        "error",
        `Could not activate "${u.username}": ${errorText(err, "the server refused the request")}. Only a pending account can be activated; reload the user to see its current state.`,
      );
      await fetchUsers();
    } finally {
      activating = "";
    }
  }

  function isNotFound(err: unknown): boolean {
    // HTTP transports answer 404; the Wails runtime rejects with the Go
    // error's string, which the SDK normalizes to an Error, so a
    // "not found" message means the same there.
    return (
      (err instanceof TransportError && err.statusCode === 404) ||
      (err instanceof Error && /\bnot found\b/i.test(err.message))
    );
  }

  /** Looks up the user bound to a certificate thumbprint and opens their sheet. */
  async function handleThumbprintSearch(event: SubmitEvent): Promise<void> {
    event.preventDefault();
    const thumbprint = searchThumbprint.trim();
    if (thumbprint === "") return;
    try {
      searching = true;
      thumbprintNotFound = false;
      const user = await client.users.getUserByCertThumbprint(thumbprint);
      searchThumbprint = "";
      openUser(user.id);
    } catch (err: unknown) {
      if (isNotFound(err)) {
        thumbprintNotFound = true;
      } else {
        showToast("error", err instanceof Error ? err.message : "Failed to look up user");
      }
    } finally {
      searching = false;
    }
  }

  /** Looks a user up by username or by email, as "Find by" says, within the
   * tenant filter (empty = the server's default tenant), and opens their sheet. */
  async function handleUserLookup(event: SubmitEvent): Promise<void> {
    event.preventDefault();
    const query = lookupQuery.trim();
    if (query === "") return;
    const byEmail = lookupBy === "email";
    const tenant = filterTenantId || undefined;
    try {
      lookingUp = true;
      lookupNotFound = "";
      const user = byEmail
        ? await client.users.getUserByEmail(query, tenant)
        : await client.users.getUserByUsername(query, tenant);
      lookupQuery = "";
      openUser(user.id);
    } catch (err: unknown) {
      if (isNotFound(err)) {
        const scope = filterTenantId ? `tenant "${filterTenantId}"` : "the default tenant";
        lookupNotFound = `No user with ${byEmail ? "email" : "username"} "${query}" in ${scope}. Check the spelling, or pick the user's tenant in the Tenant filter.`;
      } else {
        const msg = err instanceof Error ? err.message : "the server refused the request";
        showToast("error", `Could not look up "${query}": ${msg}`);
      }
    } finally {
      lookingUp = false;
    }
  }

  /** The user sheet created, saved or deleted its user. */
  /**
   * A sheet's save or delete finished. It closes the sheet it started from
   * only while that sheet is still open: another user's sheet opened in the
   * meantime keeps its edits. The list refreshes either way.
   */
  function sheetDone(startedOn: string): void {
    if ((routerStore.sheet ?? "") === startedOn) closeSheet();
    void fetchUsers();
  }

  /** Closes the invite modal and refreshes the list: an invite creates a pending account. */
  function handleInviteClose(): void {
    showInvite = false;
    void fetchUsers();
  }

  onMount(() => {
    void fetchUsers();
  });
</script>

<div class="flex flex-col gap-8" data-testid="users-page">
  <header class="flex flex-wrap items-start justify-between gap-3">
    <div class="flex items-start gap-3">
      <UserRound class="mt-1 size-6 text-lichen" role="img" aria-label="Users" />
      <div>
        <h1 class="text-2xl font-semibold">Users</h1>
        <p class="text-sm text-lichen">
          Activate, suspend and edit accounts, assign their roles and bind their certificates.
        </p>
      </div>
    </div>
    <div class="flex flex-wrap gap-2">
      <Button
        icon={RefreshCw}
        busy={loading}
        onclick={() => void fetchUsers()}
        data-testid="users-refresh">Refresh</Button
      >
      <Button icon={MailPlus} onclick={() => (showInvite = true)} data-testid="users-invite"
        >Invite user</Button
      >
      <Button
        variant="primary"
        icon={Plus}
        onclick={() => openSheet(CREATE_SHEET)}
        data-testid="users-create">Create user</Button
      >
    </div>
  </header>

  <div class="flex flex-wrap items-end gap-6">
    <div class="w-64">
      <Field label="Tenant" id="user-filter-tenant">
        {#snippet control(c)}
          <TenantSelect
            id={c.id}
            {client}
            bind:value={filterTenantId}
            allowEmpty={true}
            size="sm"
            onchange={() => void fetchUsers()}
          />
        {/snippet}
      </Field>
    </div>
    <SegmentedControl
      label="Lifecycle"
      options={lifecycleOptions}
      value={lifecycle}
      onchange={chooseLifecycle}
      data-testid="users-lifecycle-filter"
    />
  </div>

  <div class="flex flex-col gap-4">
    <form
      class="flex flex-wrap items-end gap-2"
      data-testid="user-lookup"
      onsubmit={(e) => void handleUserLookup(e)}
    >
      <div class="w-40">
        <Field label="Find by">
          {#snippet control(c)}
            <Select
              {...c}
              options={[
                { value: "username", label: "Username" },
                { value: "email", label: "Email" },
              ]}
              bind:value={lookupBy}
              onchange={() => (lookupNotFound = "")}
              data-testid="user-lookup-by"
            />
          {/snippet}
        </Field>
      </div>
      <div class="min-w-64 grow">
        <Field label="Find user by username or email">
          {#snippet control(c)}
            <TextInput
              {...c}
              bind:value={lookupQuery}
              placeholder={lookupBy === "email" ? "Email address" : "Username"}
              oninput={() => (lookupNotFound = "")}
              data-testid="user-lookup-input"
            />
          {/snippet}
        </Field>
      </div>
      <Button
        type="submit"
        busy={lookingUp}
        disabled={lookupQuery.trim() === ""}
        data-testid="user-lookup-submit">Find</Button
      >
      {#if lookupNotFound !== ""}
        <p class="w-full text-sm text-brass-fg" role="status" data-testid="user-lookup-not-found">
          {lookupNotFound}
        </p>
      {/if}
    </form>

    <form
      class="flex flex-wrap items-end gap-2"
      data-testid="user-thumbprint-search"
      onsubmit={(e) => void handleThumbprintSearch(e)}
    >
      <div class="min-w-64 grow">
        <Field label="Find user by certificate thumbprint">
          {#snippet control(c)}
            <TextInput
              {...c}
              mono
              bind:value={searchThumbprint}
              placeholder="Certificate thumbprint"
              oninput={() => (thumbprintNotFound = false)}
              data-testid="user-thumbprint-input"
            />
          {/snippet}
        </Field>
      </div>
      <Button
        type="submit"
        busy={searching}
        disabled={searchThumbprint.trim() === ""}
        data-testid="user-thumbprint-submit">Find</Button
      >
      {#if thumbprintNotFound}
        <p
          class="w-full text-sm text-brass-fg"
          role="status"
          data-testid="user-thumbprint-not-found"
        >
          No user holds this certificate binding.
        </p>
      {/if}
    </form>
  </div>

  {#if loading && users.length === 0}
    <Skeleton lines={5} label="Loading users" />
  {:else}
    <Table
      {columns}
      rows={shown}
      rowkey={(r) => r.id}
      caption="Users"
      filterable
      filterLabel="Filter users"
      pageSize={25}
      onrowclick={(u) => openUser(u.id)}
      data-testid="users-table"
    >
      {#snippet cell(u, col)}
        {#if col.id === "lifecycle"}
          <StatusDot tone={lifecycleTone(u.lifecycle)} label={u.lifecycle} />
        {:else if col.id === "actions"}
          {#if u.lifecycle === "pending" && !u.system}
            <Button
              size="sm"
              busy={activating === u.id}
              disabled={activating !== ""}
              aria-label="Activate user {u.username}"
              onclick={() => void activateRow(u)}
              data-testid="users-row-activate">Activate user</Button
            >
          {/if}
        {:else if col.id === "type"}
          {u.system ? "System" : "User"}
        {:else}
          {String((u as unknown as Record<string, unknown>)[col.id] ?? "")}
        {/if}
      {/snippet}
      {#snippet empty()}
        {#if users.length === 0}
          <EmptyState
            icon={UserRound}
            title="No users found."
            description="Create a user, or invite one to sign up."
            actionLabel="Create user"
            actionIcon={Plus}
            onaction={() => openSheet(CREATE_SHEET)}
            data-testid="users-empty"
          />
        {:else}
          <span data-testid="users-filter-empty"
            >No {lifecycleLabel(lifecycle).toLowerCase()} users.</span
          >
        {/if}
      {/snippet}
    </Table>
  {/if}
</div>

{#if sheetUser !== undefined}
  {#key sheet}
    <UserSheet
      {client}
      userId={sheetUser}
      onclose={closeSheet}
      onsaved={sheetDone}
      onchanged={() => void fetchUsers()}
    />
  {/key}
{/if}

<InviteUserModal {client} open={showInvite} onClose={handleInviteClose} />
