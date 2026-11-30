<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  AuthFactorsPage: one user's sign-in factors (/v1/users/factors/*). Pick a
  user, then select a factor to open its sheet. Deep links:
  #/access/auth-factors?sheet=factor-<factor id>, ?sheet=new (for the picked user).
  PINs are not listed here: they are held by the node's PIN custody backend
  and set at barrier init, with no REST API, so the page says so.
  REST only: the desktop client has no factor binding.
-->
<script lang="ts">
  import type { Client, UserAuthFactor } from "@qrdb/sdk";
  import { NotImplementedError } from "@qrdb/sdk";
  import { onMount } from "svelte";
  import { KeyRound, Plus } from "@lucide/svelte";
  import { Button, EmptyState, Field, Select, StatusDot, Table, type Column, type Option } from "../../../../components/ui";
  import { showToast } from "$stores/toast.svelte.ts";
  import { closeSheet, openSheet, routerStore } from "../../../../lib/router/router.svelte.ts";
  import { errorText } from "../../tenantDefault.ts";
  import PageHead from "../PageHead.svelte";
  import Panel from "../Panel.svelte";
  import FactorSheet from "./FactorSheet.svelte";
  import { factorTime } from "./factorTypes.ts";

  let { client }: { client: Client } = $props();

  let userOptions: Option[] = $state([]);
  let userId = $state("");
  let factors: UserAuthFactor[] = $state([]);
  let factorSetVersion = $state(0);
  let loading = $state(false);
  let unsupported = $state(false);

  const columns: readonly Column<UserAuthFactor>[] = [
    { id: "type", label: "Type", sortable: true },
    { id: "label", label: "Label", value: (f) => f.label ?? "", sortable: true },
    { id: "status", label: "Status", value: (f) => (f.revokedAt ? "Revoked" : "Active"), sortable: true },
    { id: "registeredAt", label: "Registered", value: (f) => f.registeredAt, sortable: true },
    { id: "lastUsedAt", label: "Last used", value: (f) => f.lastUsedAt ?? "", sortable: true },
  ];

  const sheet = $derived(routerStore.sheet);
  // A record sheet carries the factor- prefix so it cannot collide with the
  // create sheet; any other value opens nothing.
  const FACTOR_SHEET = "factor-";
  const sheetFactorId = $derived(sheet.startsWith(FACTOR_SHEET) ? sheet.slice(FACTOR_SHEET.length) : null);

  // The store pages users (100 a page at most): fetch every page so a user
  // past the first one can be picked.
  const USER_PAGE_SIZE = 100;

  async function loadUsers(): Promise<void> {
    const options: Option[] = [];
    try {
      for (let page = 1; ; page++) {
        const resp = await client.users.list({ page, pageSize: USER_PAGE_SIZE });
        const users = resp.users ?? [];
        for (const u of users) options.push({ value: u.id, label: `${u.username} (${u.tenantId})` });
        userOptions = [...options];
        if (!resp.hasMore || users.length === 0) break;
      }
    } catch (err: unknown) {
      showToast("error", errorText(err, "The users did not load. Check the connection and refresh."));
    }
  }

  // Each load is numbered: a response (or error) for a load that is no
  // longer the latest, or for a user no longer picked, is dropped, so the
  // table never shows one user's factors under another user's name.
  let loadSeq = 0;

  async function load(): Promise<void> {
    const seq = ++loadSeq;
    const uid = userId;
    factors = [];
    factorSetVersion = 0;
    if (uid === "") {
      loading = false;
      return;
    }
    const current = (): boolean => seq === loadSeq && uid === userId;
    loading = true;
    try {
      const list = await client.userFactors.list(uid);
      if (!current()) return;
      factors = list.factors;
      factorSetVersion = list.factorSetVersion;
    } catch (err: unknown) {
      if (!current()) return;
      if (err instanceof NotImplementedError) {
        unsupported = true;
      } else {
        showToast("error", errorText(err, "The factors did not load. Check the connection and refresh."));
      }
    } finally {
      if (current()) loading = false;
    }
  }

  onMount(() => void loadUsers());
</script>

<PageHead title="Auth factors" description="The sign-in factors each user holds: certificates, security keys and smart cards.">
  {#snippet actions()}
    {#if !unsupported}
      <Button variant="primary" icon={Plus} disabled={userId === ""} onclick={() => openSheet("new")} data-testid="factors-add">
        Add factor
      </Button>
    {/if}
  {/snippet}
</PageHead>

{#if unsupported}
  <EmptyState
    icon={KeyRound}
    title="Auth factors run over the REST API only"
    description="Connect to a daemon over the web client, or use the qrdb CLI, to manage sign-in factors."
    data-testid="factors-unsupported"
  />
{:else}
  <div class="flex flex-col gap-4">
    <div class="md:w-72">
      <Field label="User">
        {#snippet control(a)}
          <Select
            {...a}
            bind:value={userId}
            options={[{ value: "", label: "Choose a user" }, ...userOptions]}
            onchange={() => void load()}
            data-testid="factors-user"
          />
        {/snippet}
      </Field>
    </div>

    {#if userId === ""}
      <EmptyState icon={KeyRound} title="Choose a user" description="Pick a user to see the factors they sign in with." data-testid="factors-pick" />
    {:else if !loading && factors.length === 0}
      <EmptyState
        icon={KeyRound}
        title="No factors yet"
        description="Add a factor so this user can sign in with it."
        actionLabel="Add factor"
        onaction={() => openSheet("new")}
        data-testid="factors-empty"
      />
    {:else}
      <Table
        {columns}
        rows={factors}
        rowkey={(f) => f.id}
        caption="Factors"
        filterable
        pageSize={25}
        onrowclick={(f) => openSheet(`${FACTOR_SHEET}${f.id}`)}
        data-testid="factors-table"
      >
        {#snippet cell(f, col)}
          {#if col.id === "label"}
            {f.label ?? ""}
          {:else if col.id === "status"}
            <StatusDot tone={f.revokedAt ? "neutral" : "ok"} label={f.revokedAt ? "Revoked" : "Active"} />
          {:else if col.id === "registeredAt"}
            {factorTime(f.registeredAt)}
          {:else if col.id === "lastUsedAt"}
            {factorTime(f.lastUsedAt)}
          {:else}
            <span class="font-mono">{f.type}</span>
          {/if}
        {/snippet}
        {#snippet empty()}No factor matches. Clear the filter to see all factors.{/snippet}
      </Table>
    {/if}

    <Panel title="PINs" description="PINs are held by the node's PIN custody backend, not stored as sign-in factors.">
      <p class="text-sm text-lichen" data-testid="factors-pin-note">
        Operator PINs are set in pairs when the barrier is initialised (qrdb barrier init) and have no REST API, so they
        cannot be set or changed here.
      </p>
    </Panel>
  </div>
{/if}

{#if (sheet === "new" || sheetFactorId !== null) && !unsupported}
  {#key sheet}
    <FactorSheet
      {client}
      factorId={sheetFactorId}
      userId={userId === "" ? null : userId}
      {factorSetVersion}
      onclose={closeSheet}
      onsaved={() => void load()}
    />
  {/key}
{/if}
